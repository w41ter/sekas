// Copyright 2024-present The Sekas Authors.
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

use super::super::ExecuteResult;

#[derive(Debug)]
pub enum Statement {
    CreateDb(CreateDbStatement),
    CreateTable(CreateTableStatement),
    Config(ConfigStatement),
    Admin(AdminStatement),
    Set(SetStatement),
    Debug(DebugStatement),
    Echo(EchoStatement),
    Help(HelpStatement),
    Select(SelectStatement),
    Describe(DescribeStatement),
    Put(PutStatement),
    Delete(DeleteStatement),
    Get(GetStatement),
}

#[derive(Debug)]
pub struct AdminStatement {
    pub object: String,
    pub id: Option<String>,
    pub command: AdminCommand,
    pub preview: bool,
}

#[derive(Debug)]
pub enum AdminCommand {
    Alter(Vec<AdminAssignment>),
    Execute { action: String, arguments: Vec<AdminAssignment> },
}

#[derive(Debug)]
pub struct AdminAssignment {
    pub key: String,
    pub values: Vec<SqlValue>,
    pub list: bool,
}

#[derive(Debug)]
pub struct EchoStatement {
    pub message: String,
}

#[derive(Debug)]
pub struct CreateDbStatement {
    pub db_name: String,
    pub create_if_not_exists: bool,
}

#[derive(Debug)]
pub struct CreateTableStatement {
    pub db_name: String,
    pub table_name: String,
    pub create_if_not_exists: bool,
}

#[derive(Debug)]
pub struct ConfigStatement {
    pub key: Box<[u8]>,
    pub value: Box<[u8]>,
}

#[derive(Debug)]
pub struct SetStatement {
    pub key: String,
    pub value: String,
}

#[derive(Debug)]
pub struct DebugStatement {
    pub stmt: Box<Statement>,
}

#[derive(Debug)]
pub struct HelpStatement {
    pub topic: Option<String>,
}

#[derive(Debug)]
pub struct SelectStatement {
    pub table: String,
    pub columns: Option<Vec<String>>,
    pub filter: Option<Predicate>,
    pub order_by: Option<OrderBy>,
    pub limit: Option<usize>,
}

#[derive(Debug)]
pub struct Predicate {
    pub column: String,
    pub comparison: Comparison,
    pub value: SqlValue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Comparison {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug)]
pub struct OrderBy {
    pub column: String,
    pub descending: bool,
}

#[derive(Debug)]
pub struct DescribeStatement {
    pub table: String,
}

#[derive(Debug)]
pub struct SqlValue {
    pub text: String,
    pub quoted: bool,
}

#[derive(Debug)]
pub struct PutStatement {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub db_name: String,
    pub table_name: String,
}

#[derive(Debug)]
pub struct DeleteStatement {
    pub key: Vec<u8>,
    pub db_name: String,
    pub table_name: String,
}

#[derive(Debug)]
pub struct GetStatement {
    pub key: Vec<u8>,
    pub db_name: String,
    pub table_name: String,
}

impl DebugStatement {
    #[inline]
    pub fn execute(&self) -> ExecuteResult {
        ExecuteResult::Msg(format!("{:?}", self.stmt))
    }
}

impl HelpStatement {
    pub fn execute(&self) -> ExecuteResult {
        let msg = if let Some(topic) = self.topic.as_ref() {
            Self::display_topic(topic)
        } else {
            Self::display()
        };
        ExecuteResult::Msg(msg)
    }

    fn display_topic(topic: &str) -> String {
        match topic {
            "create" | "CREATE" => Self::display_create_topic(),
            "config" | "CONFIG" => Self::display_config_topic(),
            topic
                if ["ALTER", "EXECUTE", "EXPLAIN"]
                    .iter()
                    .any(|keyword| topic.eq_ignore_ascii_case(keyword)) =>
            {
                super::super::operations::HELP.to_owned()
            }
            "set" | "SET" => Self::display_set_topic(),
            "select" | "SELECT" => Self::display_select_topic(),
            "describe" | "DESCRIBE" => Self::display_describe_topic(),
            "put" | "PUT" => Self::display_put_topic(),
            "delete" | "DELETE" => Self::display_delete_topic(),
            "get" | "GET" => Self::display_get_topic(),
            _ => {
                format!("unknown command `{}`. Try `help`?", topic)
            }
        }
    }

    fn display_set_topic() -> String {
        r##"
SET TRACE ON|OFF
    Print request traces for GET, PUT, and DELETE in this shell session.
    Defaults to OFF.
"##
        .to_owned()
    }

    fn display_config_topic() -> String {
        r##"
CONFIG "balancer.priority" "read_units,write_units,disk";
    Set the placement order when root.enable_node_request_balance is false.
    With node request balancing enabled, node read_units and write_units
    share the first priority, followed by CPU, memory, disk, Group traffic,
    shard size, and counts.

CONFIG "balancer.deadline.disk" "85";
    Set a hard deadline for a policy. Resource deadlines use percentages.
    Shard size uses bytes, read_units and write_units cap Group request units
    per second, and count
    policies use counts. Use "unlimited" to clear a deadline.
    CPU, memory, and disk default to 90%. Other policies default to unlimited.

SELECT * FROM balancer;
    Display each policy's priority, deadline, and latest decision.

CONFIG "balancer.max_concurrent_tasks" "8";
    Set the combined limit for active Root placement and group creation jobs.
    The same limit bounds concurrent placement steps. The default is 8.
"##
        .to_owned()
    }

    fn display_create_topic() -> String {
        r##"
CREATE DATABASE [IF NOT EXISTS] <name:ident>
    Create a new database.

CREATE TABLE [IF NOT EXISTS] [<db:ident>.]<name:ident>
    Create a new table.

Note:
    The ident accepts characters [a-zA-Z0-9_-].
"##
        .to_owned()
    }

    fn display_select_topic() -> String {
        let tables = super::super::query::system_tables_help();
        format!(
            r#"
SELECT * | <column>[, <column> ...] FROM <system_table>
    [WHERE <column> <comparison> <value>]
    [ORDER BY <column> [ASC | DESC]] [LIMIT <count>]

Comparisons are =, ==, !=, <>, <, <=, >, and >=.
Use DESCRIBE to see a table's column names and types.

System tables
{tables}
Quote text and use unquoted numbers. Byte columns accept B, KiB, MiB, GiB,
TiB, PiB, and EiB suffixes. Byte rates also accept /s after the unit.
ORDER BY defaults to ascending order. Missing values sort last in either
direction. LIMIT applies after filtering and sorting.

SELECT * FROM databases WHERE name == 'db';
SELECT name FROM databases ORDER BY num_shards DESC LIMIT 10;
SELECT * FROM groups WHERE read_bytes_per_sec >= 10KiB;
SELECT * FROM shards WHERE group_id = 0 ORDER BY id;

Group health
    NORMAL       A leader is reported and all configured voter slots are filled and healthy.
    UNHEALTHY    A leader report is missing, voter slots are unfilled, or replicas have issues.
    HEALING      A leader is reported and replica repair is in progress with quorum available.
    BROKEN       The available voters cannot form a Raft quorum.
"#
        )
    }

    fn display_describe_topic() -> String {
        r#"
DESCRIBE <system_table>
    List the column names and types available to SELECT.

DESCRIBE databases;
"#
        .to_owned()
    }

    fn display_put_topic() -> String {
        r##"
PUT <key:literal> <value:literal> INTO <db_name:ident>.<table_name:ident>
    Put key value into a table.

Note:
    The ident accepts characters [a-zA-Z0-9_-].
"##
        .to_owned()
    }

    fn display_get_topic() -> String {
        r##"
GET <key:literal> FROM <db_name:ident>.<table_name:ident>
    Get value from a table

Note:
    The ident accepts characters [a-zA-Z0-9_-].
"##
        .to_owned()
    }

    fn display_delete_topic() -> String {
        r##"
DELETE <key:literal> FROM <db_name:ident>.<table_name:ident>
    Delete value from a table

Note:
    The ident accepts characters [a-zA-Z0-9_-].
"##
        .to_owned()
    }

    fn display() -> String {
        r##"
List of commands:

alter       change the desired state or settings of an object
execute     run an operation on an object
explain     preview an operation
create      create database, table ...
config      change placement priorities and deadlines
set         change a shell session setting
select      query system tables
describe    list a system table's columns and types
put         put value into a table
delete      delete key from a table
get         get the value of the key from a table
help        get help about a topic or command

For information on a specific command, type `help <command>'.
"##
        .to_owned()
    }
}
