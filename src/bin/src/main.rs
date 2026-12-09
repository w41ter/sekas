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

#![allow(clippy::result_large_err)]

mod bench;
mod checker;
mod perf_lab;
mod shell;
mod trace;

use std::io::IsTerminal;

use clap::{Parser, Subcommand};
use log::info;
use sekas_server::{Error, Result};
use tracing_subscriber::EnvFilter;

#[cfg(all(feature = "jemalloc", target_os = "linux", target_env = "gnu"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[clap(name = "sekas", version, author, about)]
struct Command {
    #[clap(subcommand)]
    subcmd: SubCommand,
}

#[derive(Subcommand)]
enum SubCommand {
    Start(StartCommand),
    Bench(bench::BenchCommand),
    Checker(checker::CheckerCommand),
    PerfLab(perf_lab::Command),
    Shell(shell::ShellCommand),
}

#[derive(Parser)]
#[clap(about = "Start sekas server")]
struct StartCommand {
    /// Try to bootstrap a cluster if it not initialized, otherwise join a
    /// cluster
    #[clap(long)]
    init: bool,

    /// Sets the address of the target cluster to which this node will join. It
    /// only takes effect when `--init` is not set
    #[clap(long, value_name = "ADDR")]
    join: Option<Vec<String>>,

    /// Sets a custom config file
    #[clap(long, value_name = "FILE")]
    conf: Option<String>,

    /// Sets the address to listen, default is '127.0.0.1:2180'
    #[clap(long)]
    addr: Option<String>,

    /// Sets the path to store data
    #[clap(long, value_name = "DIR")]
    db: Option<String>,

    /// Limit the number of cores is allowed to use, default is the number of
    /// machine cpus
    #[clap(long, value_name = "LIMIT")]
    cpu_nums: Option<u32>,

    /// Print timing trees for sampled requests to stderr.
    #[clap(long)]
    trace: bool,

    /// Dump config as toml file and exit
    #[clap(long, value_name = "FILE")]
    dump: Option<String>,
}

impl StartCommand {
    fn run(self) -> Result<()> {
        use sekas_runtime::{ExecutorOwner, ShutdownNotifier};

        let filter_layer =
            EnvFilter::try_from_default_env().or_else(|_| EnvFilter::try_new("info")).unwrap();
        tracing_subscriber::fmt()
            .with_env_filter(filter_layer)
            .with_ansi(std::io::stderr().is_terminal())
            .init();

        let mut config = match load_config(&self) {
            Ok(c) => c,
            Err(e) => {
                return Err(Error::InvalidArgument(format!("Config: {e}")));
            }
        };

        if let Some(filename) = self.dump {
            let contents = toml::to_string(&config).expect("Config is serializable");
            std::fs::write(filename, contents)?;
            return Ok(());
        }

        if config.cpu_nums == 0 {
            config.cpu_nums =
                std::thread::available_parallelism().map(usize::from).unwrap_or(1) as u32;
        }

        info!("{config:#?}");

        sekas_client::trace::rpc::init_reporter(self.trace.then(trace::tree_reporter));
        let notifier = ShutdownNotifier::new();
        let shutdown = notifier.subscribe();
        let owner = ExecutorOwner::with_config(config.cpu_nums as usize, config.executor.clone());
        let executor = owner.executor();
        let _handle = executor.spawn(async move {
            notifier.ctrl_c().await;
        });
        let result = sekas_server::run(config, executor, shutdown);
        if self.trace {
            sekas_client::trace::flush();
        }
        result
    }
}

fn main() -> Result<()> {
    let default_panic = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        tracing::error!("panic occurred: {}", info);
        default_panic(info);
        std::process::abort();
    }));

    match Command::parse().subcmd {
        SubCommand::Start(cmd) => cmd.run(),
        SubCommand::Bench(cmd) => cmd.run().map_err(|err| Error::InvalidData(format!("{err:#}"))),
        SubCommand::Checker(cmd) => cmd.run().map_err(|err| Error::InvalidData(err.to_string())),
        SubCommand::PerfLab(cmd) => cmd.run().map_err(|err| Error::InvalidData(format!("{err:#}"))),
        SubCommand::Shell(cmd) => cmd.run().map_err(|err| Error::InvalidData(format!("{err:#}"))),
    }
}

fn load_config(cmd: &StartCommand) -> Result<sekas_server::Config, config::ConfigError> {
    use config::{Config, Environment, File};

    let mut builder = Config::builder()
        .set_default("addr", "127.0.0.1:21805")?
        .set_default("init", false)?
        .set_default("enable_proxy_service", false)?
        .set_default("cpu_nums", 0u32)?
        .set_default("root_dir", "/tmp/sekas")?
        .set_default("join_list", Vec::<String>::default())?;

    if let Some(conf) = cmd.conf.as_ref() {
        builder = builder.add_source(File::with_name(conf));
    }

    let c = builder
        .add_source(Environment::with_prefix("sekas"))
        .set_override_option("addr", cmd.addr.clone())?
        .set_override_option("root_dir", cmd.db.clone())?
        .set_override_option("join_list", cmd.join.clone())?
        .set_override_option("cpu_nums", cmd.cpu_nums)?
        .set_override_option("init", if cmd.init { Some(true) } else { None })?
        .build()?;

    c.try_deserialize()
}
