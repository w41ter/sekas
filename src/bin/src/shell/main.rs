// Copyright 2023-present The Sekas Authors.
// Copyright 2022 The Engula Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::io::{IsTerminal, Write};
use std::time::Duration;

use anyhow::{Context, Error};
use clap::{Parser, ValueEnum};
use log::error;
use rustyline::Editor;
use rustyline::error::ReadlineError;
use sekas_client::trace::{TraceFutureExt, rpc};
use sekas_client::{ClientOptions, Database, SekasClient};
use sekas_runtime::sync::OnceCell;
use sekas_server::admin::{BalanceConfig, CreateDatabase, CreateResult, CreateTable, path};

use super::admin::AdminClient;
use super::parser::*;
use super::{ColumnResult, ExecuteResult, Row, query};

type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Parser)]
#[clap(about = "Start sekas shell")]
pub struct Command {
    /// Sets the address of the target cluster to operate
    #[clap(long, default_value = "0.0.0.0:21805")]
    addrs: Vec<String>,

    /// Address used for node-local Raft inspection or snapshot creation.
    #[clap(long)]
    local_addr: Option<String>,

    /// Sets the connection timeout.
    #[clap(long, value_parser = parse_duration)]
    connection_timeout: Option<Duration>,

    /// Sets the Admin HTTP and KV request timeout.
    #[clap(long, value_parser = parse_duration)]
    rpc_timeout: Option<Duration>,

    /// Execute one statement and exit.
    #[clap(long)]
    execute: Option<String>,

    /// Format command output.
    #[clap(long, value_enum, default_value = "table")]
    format: OutputFormat,

    /// Sets the log level.
    #[clap(long)]
    log_level: Option<tracing::Level>,
}

#[derive(Clone, Copy, ValueEnum)]
enum OutputFormat {
    Table,
    Json,
}

fn parse_duration(arg: &str) -> Result<std::time::Duration, std::num::ParseIntError> {
    let seconds = arg.parse()?;
    Ok(std::time::Duration::from_secs(seconds))
}

impl Command {
    pub fn run(self) -> Result<()> {
        tracing_subscriber::fmt()
            .with_max_level(self.log_level.unwrap_or(tracing::Level::ERROR))
            .with_ansi(std::io::stderr().is_terminal())
            .init();
        rpc::init_reporter(None);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build runtime with current thread");
        runtime.block_on(editor_main(self))
    }
}

struct Session {
    admin: AdminClient,
    format: OutputFormat,
    kv_client: OnceCell<SekasClient>,
    options: ClientOptions,
    addrs: Vec<String>,
    trace_enabled: bool,
    database_cache: HashMap<String, Database>,
    table_cache: HashMap<(String, String), u64>,
}

impl Session {
    async fn parse_and_execute(&mut self, input: &str) -> Result<()> {
        let Some(statement) = super::parser::parse(input).context("parse into statement")? else {
            return Ok(());
        };
        let result = self.execute(statement).await?;
        self.show_result(result)
    }

    async fn execute(&mut self, statement: Statement) -> Result<ExecuteResult> {
        let result = match statement {
            Statement::Debug(debug) => debug.execute(),
            Statement::Help(help) => help.execute(),
            Statement::Set(setting) => self.set(setting)?,
            Statement::Echo(echo) => ExecuteResult::Msg(echo.message),
            Statement::CreateDb(create_db) => self.create_database(create_db).await?,
            Statement::CreateTable(create_table) => self.create_table(create_table).await?,
            Statement::Put(put) => {
                trace_request(self.trace_enabled, "shell.put", self.put_key_value(put)).await?
            }
            Statement::Delete(delete) => {
                trace_request(self.trace_enabled, "shell.delete", self.delete_key(delete)).await?
            }
            Statement::Get(get) => {
                trace_request(self.trace_enabled, "shell.get", self.get_key(get)).await?
            }
            Statement::Config(config) => self.configure_balance(config).await?,
            Statement::Admin(stmt) if stmt.object == "transaction" => {
                super::operations::inspect_transaction(
                    self.kv_client().await?,
                    self.options.timeout,
                    stmt,
                )
                .await?
            }
            Statement::Admin(stmt) => super::operations::execute(&self.admin, stmt).await?,
            Statement::Select(select) => {
                ExecuteResult::Data(query::select(&select, &self.admin).await?)
            }
            Statement::Describe(describe) => ExecuteResult::Data(query::describe(&describe.table)?),
        };
        Ok(result)
    }

    async fn configure_balance(&self, config: ConfigStatement) -> Result<ExecuteResult> {
        let setting = std::str::from_utf8(&config.key).context("CONFIG expects UTF-8 text")?;
        let value = std::str::from_utf8(&config.value).context("CONFIG expects UTF-8 text")?;
        let key = setting
            .strip_prefix("balancer.")
            .with_context(|| format!("unknown CONFIG setting {setting}"))?;
        self.admin
            .post::<()>(path::BALANCER, &BalanceConfig { key: key.into(), value: value.into() })
            .await?;
        Ok(ExecuteResult::Msg(format!("{setting} updated")))
    }

    fn set(&mut self, setting: SetStatement) -> Result<ExecuteResult> {
        if !setting.key.eq_ignore_ascii_case("trace") {
            anyhow::bail!("unknown shell setting '{}'", setting.key);
        }
        self.trace_enabled = match setting.value.to_ascii_lowercase().as_str() {
            "on" => true,
            "off" => false,
            _ => anyhow::bail!("SET TRACE expects ON or OFF"),
        };
        Ok(ExecuteResult::Msg(if self.trace_enabled { "Trace on" } else { "Trace off" }.into()))
    }

    async fn create_database(&self, stmt: CreateDbStatement) -> Result<ExecuteResult> {
        let request =
            CreateDatabase { name: stmt.db_name, if_not_exists: stmt.create_if_not_exists };
        let result = self.admin.post::<CreateResult>(path::DATABASES, &request).await?;
        let message = if result.created {
            "Ok".into()
        } else {
            format!("db {} already exists", request.name)
        };
        Ok(ExecuteResult::Msg(message))
    }

    async fn create_table(&self, stmt: CreateTableStatement) -> Result<ExecuteResult> {
        let request = CreateTable {
            database: stmt.db_name,
            name: stmt.table_name,
            if_not_exists: stmt.create_if_not_exists,
        };
        let result = self.admin.post::<CreateResult>(path::TABLES, &request).await?;
        let message = if result.created {
            "Ok".into()
        } else {
            format!("table {} already exists", request.name)
        };
        Ok(ExecuteResult::Msg(message))
    }

    /// Put key value into table.
    async fn put_key_value(&mut self, stmt: PutStatement) -> Result<ExecuteResult> {
        let db = self.open_database(&stmt.db_name).await?;
        let table_id = self.get_table(&stmt.db_name, &stmt.table_name).await?;
        db.put(table_id, stmt.key, stmt.value).await?;
        Ok(ExecuteResult::Msg("OK".to_owned()))
    }

    /// Get value from table.
    async fn get_key(&mut self, stmt: GetStatement) -> Result<ExecuteResult> {
        let db = self.open_database(&stmt.db_name).await?;
        let table_id = self.get_table(&stmt.db_name, &stmt.table_name).await?;
        let result = db.get_raw_value(table_id, stmt.key).await?;

        let columns = ["value", "version", "is_tombstone"]
            .into_iter()
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();
        let rows = if let Some(value) = result {
            let is_tombstone = value.content.is_none();
            vec![Row {
                values: vec![
                    if let Some(content) = value.content {
                        content.into()
                    } else {
                        serde_json::Value::Null
                    },
                    value.version.into(),
                    is_tombstone.into(),
                ],
            }]
        } else {
            vec![]
        };
        Ok(ExecuteResult::Data(ColumnResult { columns, rows }))
    }

    /// Delete key from table.
    async fn delete_key(&mut self, stmt: DeleteStatement) -> Result<ExecuteResult> {
        let db = self.open_database(&stmt.db_name).await?;
        let table_id = self.get_table(&stmt.db_name, &stmt.table_name).await?;
        db.delete(table_id, stmt.key).await?;
        Ok(ExecuteResult::Msg("OK".to_owned()))
    }

    async fn kv_client(&self) -> Result<&SekasClient> {
        Ok(self
            .kv_client
            .get_or_try_init(|| SekasClient::new(self.options.clone(), self.addrs.clone()))
            .await?)
    }

    /// Open the database.
    async fn open_database(&mut self, db_name: &str) -> Result<Database> {
        if let Some(db) = self.database_cache.get(db_name) {
            return Ok(db.clone());
        }

        let client = self.kv_client().await?;
        let db = client.open_database(db_name.to_owned()).in_trace("shell.open_database").await?;
        self.database_cache.insert(db_name.to_owned(), db.clone());
        Ok(db)
    }

    /// Get the table id of the database.
    async fn get_table(&mut self, db_name: &str, table_name: &str) -> Result<u64> {
        let key = (db_name.to_owned(), table_name.to_owned());
        if let Some(&table_id) = self.table_cache.get(&key) {
            return Ok(table_id);
        }

        let db = self.open_database(db_name).await?;
        let table_desc = db.open_table(table_name.to_owned()).in_trace("shell.open_table").await?;
        self.table_cache.insert(key, table_desc.id);
        Ok(table_desc.id)
    }

    /// Show the execute result.
    fn show_result(&self, result: ExecuteResult) -> Result<()> {
        use tabled::builder::Builder;
        use tabled::settings::Style;

        if matches!(self.format, OutputFormat::Json) {
            let value = match result {
                ExecuteResult::Data(data) => serde_json::Value::Array(
                    data.rows
                        .into_iter()
                        .map(|row| {
                            serde_json::Value::Object(
                                data.columns.iter().cloned().zip(row.values).collect(),
                            )
                        })
                        .collect(),
                ),
                ExecuteResult::Msg(message) => serde_json::json!({"message": message}),
            };
            let stdout = std::io::stdout();
            let mut stdout = stdout.lock();
            serde_json::to_writer(&mut stdout, &value)?;
            writeln!(stdout)?;
            return Ok(());
        }

        match result {
            ExecuteResult::Data(data) => {
                let total_columns = data.columns.len();
                let mut builder = Builder::new();
                builder.push_record(data.columns);
                for row in data.rows {
                    if row.values.len() != total_columns {
                        error!(
                            "the result row len {} is not equals to columns len {}",
                            row.values.len(),
                            total_columns
                        );
                    }
                    builder.push_record(row.values.iter().map(|v| match v {
                        serde_json::Value::String(str) => str.clone(),
                        serde_json::Value::Number(number) if number.is_f64() => {
                            format!("{:.2}", number.as_f64().unwrap())
                        }
                        _ => v.to_string(),
                    }));
                }

                let table = builder.build().with(Style::ascii_rounded()).to_string();
                println!("{}", table);
            }
            ExecuteResult::Msg(msg) => {
                println!("{}", msg);
            }
        }
        Ok(())
    }
}

async fn trace_request<F: Future>(enabled: bool, name: &'static str, request: F) -> F::Output {
    if !enabled {
        return request.await;
    }
    let (result, spans) = rpc::capture_request(name, request).await;
    crate::trace::print_traces(spans);
    result
}

async fn editor_main(mut cmd: Command) -> Result<()> {
    use rustyline::Config;
    use rustyline::history::MemHistory;

    let execute = cmd.execute.take();
    let mut session = new_session(cmd);
    if let Some(statement) = execute {
        return session.parse_and_execute(&statement).await;
    }
    let cfg = Config::builder().build();
    let history = MemHistory::new();
    let mut editor = Editor::with_history(cfg, history)?;
    editor.set_helper(Some(super::completion::ShellCompleter));
    loop {
        let readline = editor.readline(">> ");
        match readline {
            Ok(line) => {
                let _ = editor.add_history_entry(line.as_str());
                if let Err(err) = session.parse_and_execute(line.trim()).await {
                    std::io::stderr()
                        .write_fmt(format_args!("ERROR: {:?}\n", err))
                        .unwrap_or_default();
                }
            }
            Err(ReadlineError::Interrupted) => {
                std::io::stderr().write_all(b"CTRL-C\n").unwrap_or_default();
            }
            Err(ReadlineError::Eof) => {
                std::io::stderr().write_all(b"CTRL-D\n").unwrap_or_default();
                break;
            }
            Err(err) => {
                std::io::stderr().write_fmt(format_args!("{:?}\n", err)).unwrap_or_default();
                break;
            }
        }
    }
    Ok(())
}

fn new_session(cmd: Command) -> Session {
    let options =
        ClientOptions { connect_timeout: cmd.connection_timeout, timeout: cmd.rpc_timeout };
    Session {
        format: cmd.format,
        admin: AdminClient::new(
            cmd.addrs.clone(),
            cmd.local_addr,
            cmd.connection_timeout,
            cmd.rpc_timeout,
        ),
        kv_client: OnceCell::new(),
        options,
        addrs: cmd.addrs,
        trace_enabled: false,
        database_cache: HashMap::new(),
        table_cache: HashMap::new(),
    }
}
