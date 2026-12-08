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

use super::ast::*;
use super::token::{Token, TokenRule, Tokenizer};
use super::{ParseError, ParseResult};

#[derive(Debug)]
struct Parser<'a> {
    tokenizer: Tokenizer<'a>,
}

impl<'a> Parser<'a> {
    #[inline]
    fn next<T: TokenRule<'a>>(&mut self) -> ParseResult<T> {
        self.tokenizer.next::<T>()
    }

    #[inline]
    fn peek<T: TokenRule<'a>>(&mut self) -> bool {
        self.tokenizer.peek::<T>()
    }

    fn parse(&mut self) -> ParseResult<Option<Statement>> {
        if !self.tokenizer.has_more() {
            return Ok(None);
        }

        let stmt = if self.peek::<Token![echo]>() {
            parse_echo_statement(self)?
        } else if self.peek::<super::token::Alter>()
            || self.peek::<super::token::Execute>()
            || self.peek::<super::token::Explain>()
        {
            parse_admin_stmt(self)?
        } else if self.peek::<Token![config]>() {
            parse_config_stmt(self)?
        } else if self.peek::<Token![set]>() {
            parse_set_stmt(self)?
        } else if self.peek::<Token![create]>() {
            parse_create_stmt(self)?
        } else if self.peek::<Token![get]>() {
            parse_get_stmt(self)?
        } else if self.peek::<Token![put]>() {
            parse_put_stmt(self)?
        } else if self.peek::<Token![delete]>() {
            parse_delete_stmt(self)?
        } else if self.peek::<Token![select]>() {
            parse_select_stmt(self)?
        } else if self.peek::<Token![describe]>() {
            parse_describe_stmt(self)?
        } else if self.peek::<Token![help]>() {
            parse_help_stmt(self)?
        } else if self.peek::<Token![debug]>() {
            parse_debug_stmt(self)?
        } else {
            return Err(ParseError::Unexpected(self.tokenizer.coord()));
        };
        Ok(Some(stmt))
    }
}

pub fn parse(input: &str) -> ParseResult<Option<Statement>> {
    let tokenizer = Tokenizer::new(input);
    let mut input = Parser { tokenizer };
    input.parse()
}

fn parse_admin_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    use super::token::{Alter, CloseParen, Equals, Execute, Explain, OpenParen, With};

    let preview = parser.peek::<Explain>();
    if preview {
        parser.next::<Explain>()?;
    }
    let alter = parser.peek::<Alter>();
    if alter {
        parser.next::<Alter>()?;
    } else {
        parser.next::<Execute>()?;
    }
    let object = parser.next::<Token![ident]>()?.value().to_ascii_lowercase();
    let id = match object.as_str() {
        "cluster" | "scheduler" | "balancer" => None,
        "table" => {
            let database = parser.next::<Token![ident]>()?;
            parser.next::<Token![.]>()?;
            let table = parser.next::<Token![ident]>()?;
            Some(format!("{}.{}", database.value(), table.value()))
        }
        _ => Some(parser.next::<Token![ident]>()?.value().to_owned()),
    };
    let command = if alter {
        parser.next::<Token![set]>()?;
        AdminCommand::Alter(assignments(parser)?)
    } else {
        let action = parser.next::<Token![ident]>()?.value().to_ascii_lowercase();
        let arguments = if parser.peek::<With>() {
            parser.next::<With>()?;
            assignments(parser)?
        } else {
            Vec::new()
        };
        AdminCommand::Execute { action, arguments }
    };
    parser.next::<Token![;]>()?;
    if parser.tokenizer.has_more() {
        return Err(ParseError::Unexpected(parser.tokenizer.coord()));
    }
    return Ok(Statement::Admin(AdminStatement { object, id, command, preview }));

    fn assignments(parser: &mut Parser) -> ParseResult<Vec<AdminAssignment>> {
        let mut assignments = Vec::new();
        loop {
            let name = parser.next::<Token![ident]>()?;
            let mut key = name.value().to_ascii_lowercase();
            while parser.peek::<Token![.]>() {
                parser.next::<Token![.]>()?;
                key.push('.');
                key.push_str(&parser.next::<Token![ident]>()?.value().to_ascii_lowercase());
            }
            if assignments.iter().any(|assignment: &AdminAssignment| assignment.key == key) {
                return Err(ParseError::UnexpectedToken(
                    format!("duplicate setting {key}"),
                    name.coord(),
                ));
            }
            parser.next::<Equals>()?;
            let list = parser.peek::<OpenParen>();
            if list {
                parser.next::<OpenParen>()?;
            }
            let mut values = vec![parser.tokenizer.sql_value()?];
            if list {
                while parser.peek::<Token![,]>() {
                    parser.next::<Token![,]>()?;
                    values.push(parser.tokenizer.sql_value()?);
                }
                parser.next::<CloseParen>()?;
            }
            assignments.push(AdminAssignment { key, values, list });
            if !parser.peek::<Token![,]>() {
                return Ok(assignments);
            }
            parser.next::<Token![,]>()?;
        }
    }
}

// Syntax:
// ECHO <message:literal>
fn parse_echo_statement(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![echo]>()?;
    let msg = parser.next::<Token![literal]>()?;
    parser.next::<Token![;]>()?;
    Ok(Statement::Echo(EchoStatement { message: String::from_utf8_lossy(msg.value()).to_string() }))
}

// Syntax:
// CONFIG <name:literal> <value:literal>
fn parse_config_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![config]>()?;
    let key = parser.next::<Token![literal]>()?;
    let value = parser.next::<Token![literal]>()?;
    parser.next::<Token![;]>()?;
    Ok(Statement::Config(ConfigStatement {
        key: key.value().to_owned().into(),
        value: value.value().to_owned().into(),
    }))
}

// SET <key:ident> <value:ident>
fn parse_set_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    let command = parser.next::<Token![ident]>()?;
    if !command.value().eq_ignore_ascii_case("set") {
        return Err(ParseError::Unexpected(command.coord()));
    }
    let key = parser.next::<Token![ident]>()?.value().to_owned();
    let value = parser.next::<Token![ident]>()?.value().to_owned();
    parser.next::<Token![;]>()?;
    if parser.tokenizer.has_more() {
        return Err(ParseError::Unexpected(parser.tokenizer.coord()));
    }
    Ok(Statement::Set(SetStatement { key, value }))
}

// Syntax:
// CREATE DATABASE [IF NOT EXISTS] <db name:ident>
// CREATE TABLE [IF NOT EXISTS] <db name:ident> . <table name:ident>
fn parse_create_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![create]>()?;
    if parser.peek::<Token![database]>() {
        // create database
        parser.next::<Token![database]>()?;
        let create_if_not_exists = try_parse_if_not_exists(parser)?;
        let db_name = parser.next::<Token![ident]>()?;
        parser.next::<Token![;]>()?;
        Ok(Statement::CreateDb(CreateDbStatement {
            db_name: db_name.value().to_owned(),
            create_if_not_exists,
        }))
    } else if parser.peek::<Token![table]>() {
        // create table
        parser.next::<Token![table]>()?;
        let create_if_not_exists = try_parse_if_not_exists(parser)?;
        let db_name = parser.next::<Token![ident]>()?.value().to_owned();
        parser.next::<Token![.]>()?;
        let table_name = parser.next::<Token![ident]>()?.value().to_owned();
        parser.next::<Token![;]>()?;
        Ok(Statement::CreateTable(CreateTableStatement {
            db_name,
            table_name,
            create_if_not_exists,
        }))
    } else {
        Err(ParseError::UnexpectedToken("database or table".to_owned(), parser.tokenizer.coord()))
    }
}

// Syntax:
// GET <key:literal> FROM <db_name:ident>.<table_name:ident>
fn parse_get_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![get]>()?;
    let key = parser.next::<Token![literal]>()?.value().to_owned();
    parser.next::<Token![from]>()?;
    let db_name = parser.next::<Token![ident]>()?.value().to_owned();
    parser.next::<Token![.]>()?;
    let table_name = parser.next::<Token![ident]>()?.value().to_owned();
    Ok(Statement::Get(GetStatement { key, db_name, table_name }))
}

// Syntax:
// PUT <key:literal> <value:literal> INTO <db_name:ident>.<table_name:ident>
fn parse_put_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![put]>()?;
    let key = parser.next::<Token![literal]>()?.value().to_owned();
    let value = parser.next::<Token![literal]>()?.value().to_owned();
    parser.next::<Token![into]>()?;
    let db_name = parser.next::<Token![ident]>()?.value().to_owned();
    parser.next::<Token![.]>()?;
    let table_name = parser.next::<Token![ident]>()?.value().to_owned();
    Ok(Statement::Put(PutStatement { key, value, db_name, table_name }))
}

// Syntax:
// DELETE <key:literal> FROM <db_name:ident>.<table_name:ident>
fn parse_delete_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![delete]>()?;
    let key = parser.next::<Token![literal]>()?.value().to_owned();
    parser.next::<Token![from]>()?;
    let db_name = parser.next::<Token![ident]>()?.value().to_owned();
    parser.next::<Token![.]>()?;
    let table_name = parser.next::<Token![ident]>()?.value().to_owned();
    Ok(Statement::Delete(DeleteStatement { key, db_name, table_name }))
}

fn parse_select_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![select]>()?;
    let columns = if parser.peek::<Token![*]>() {
        parser.next::<Token![*]>()?;
        None
    } else {
        let mut columns = vec![parser.next::<Token![ident]>()?.value().to_owned()];
        while parser.peek::<Token![,]>() {
            parser.next::<Token![,]>()?;
            columns.push(parser.next::<Token![ident]>()?.value().to_owned());
        }
        Some(columns)
    };
    parser.next::<Token![from]>()?;
    let table = parser.next::<Token![ident]>()?.value().to_owned();
    let filter = if parser.peek::<Token![where]>() {
        parser.next::<Token![where]>()?;
        let column = parser.next::<Token![ident]>()?.value().to_owned();
        let comparison = parser.tokenizer.comparison()?;
        let value = parser.tokenizer.sql_value()?;
        Some(Predicate { column, comparison, value })
    } else {
        None
    };
    let order_by = if parser.peek::<Token![order]>() {
        parser.next::<Token![order]>()?;
        parser.next::<Token![by]>()?;
        let column = parser.next::<Token![ident]>()?.value().to_owned();
        let descending = if parser.peek::<Token![desc]>() {
            parser.next::<Token![desc]>()?;
            true
        } else {
            if parser.peek::<Token![asc]>() {
                parser.next::<Token![asc]>()?;
            }
            false
        };
        Some(OrderBy { column, descending })
    } else {
        None
    };
    let limit = if parser.peek::<Token![limit]>() {
        parser.next::<Token![limit]>()?;
        let limit = parser.next::<Token![ident]>()?;
        Some(limit.value().parse().map_err(|_| {
            ParseError::Expect("non-negative integer limit".to_owned(), limit.coord())
        })?)
    } else {
        None
    };
    parser.next::<Token![;]>()?;
    if parser.tokenizer.has_more() {
        return Err(ParseError::Unexpected(parser.tokenizer.coord()));
    }
    Ok(Statement::Select(SelectStatement { table, columns, filter, order_by, limit }))
}

fn parse_describe_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![describe]>()?;
    let table = parser.next::<Token![ident]>()?.value().to_owned();
    parser.next::<Token![;]>()?;
    if parser.tokenizer.has_more() {
        return Err(ParseError::Unexpected(parser.tokenizer.coord()));
    }
    Ok(Statement::Describe(DescribeStatement { table }))
}

// Syntax:
// HELP <topic:ident>
fn parse_help_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![help]>()?;
    let topic = if parser.peek::<Token![ident]>() {
        Some(parser.next::<Token![ident]>()?.value().to_owned())
    } else {
        None
    };
    parser.next::<Token![;]>()?;
    Ok(Statement::Help(HelpStatement { topic }))
}

// Syntax:
// DEBUG <statement>
fn parse_debug_stmt(parser: &mut Parser) -> ParseResult<Statement> {
    parser.next::<Token![debug]>()?;

    let Some(stmt) = parser.parse()? else {
        return Err(ParseError::UnexpectedEOS("statement".to_owned()));
    };
    Ok(Statement::Debug(DebugStatement { stmt: Box::new(stmt) }))
}

fn try_parse_if_not_exists(parser: &mut Parser) -> ParseResult<bool> {
    if parser.peek::<Token![if]>() {
        parser.next::<Token![if]>()?;
        parser.next::<Token![not]>()?;
        parser.next::<Token![exists]>()?;
        Ok(true)
    } else {
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_select_values_and_reject_trailing_tokens() {
        let input =
            "SELECT * FROM tables WHERE database == 'a''b' ORDER BY num_shards DeSc LIMIT 10;";
        let Some(Statement::Select(query)) = parse(input).unwrap() else {
            panic!("expected SELECT statement");
        };
        assert!(query.columns.is_none());
        let Predicate { column, comparison, value } = query.filter.unwrap();
        assert_eq!(column, "database");
        assert_eq!(comparison, Comparison::Eq);
        assert_eq!(value.text, "a'b");
        assert!(value.quoted);
        let order = query.order_by.unwrap();
        assert_eq!(order.column, "num_shards");
        assert!(order.descending);
        assert_eq!(query.limit, Some(10));

        for input in [
            "SELECT * FROM groups WHERE id =",
            "SELECT * FROM groups WHERE id === 1",
            "SELECT * FROM groups WHERE id => 1",
            "SELECT * FROM groups WHERE id >=",
            "SELECT * FROM groups WHERE status = 'NORMAL",
            "SELECT id, FROM groups",
            "SELECT * FROM groups ORDER id",
            "SELECT * FROM groups ORDER BY",
            "SELECT * FROM groups ORDER BY id descending",
            "SELECT * FROM groups LIMIT 1 ORDER BY id",
            "SELECT * FROM groups LIMIT -1",
            "SELECT * FROM groups; SELECT * FROM nodes",
            "SHOW nodes",
            "DESCRIBE",
            "DESCRIBE groups extra",
        ] {
            assert!(parse(input).is_err(), "{input}");
        }
    }

    #[test]
    fn parse_shell_settings() {
        for (input, key, value) in
            [("set trace on", "trace", "on"), (" SET TRACE OFF; ", "TRACE", "OFF")]
        {
            let Some(Statement::Set(setting)) = parse(input).unwrap() else {
                panic!("expected SET statement");
            };
            assert_eq!(setting.key, key);
            assert_eq!(setting.value, value);
        }
        for input in ["set trace", "settrace on", "set trace on extra", "set trace on; extra"] {
            assert!(parse(input).is_err(), "{input}");
        }
    }
}
