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

use std::cmp::Ordering;
use std::ops::AsyncFn;
use std::pin::Pin;

use anyhow::{Context, Result, bail};
use serde_json::Value;

use super::admin::AdminClient;
use super::parser::{Comparison, SelectStatement, SqlValue};
use super::{ColumnResult, Row};

mod tables;

pub(super) async fn select(stmt: &SelectStatement, client: &AdminClient) -> Result<ColumnResult> {
    find_table(&stmt.table)?.select(stmt, client).await
}

pub(super) fn describe(name: &str) -> Result<ColumnResult> {
    Ok(find_table(name)?.describe())
}

pub(super) fn system_tables_help() -> String {
    use std::fmt::Write;

    let mut help = String::new();
    for table in tables::SYSTEM_TABLES {
        let info = table.info();
        write!(help, "    {}", info.name).unwrap();
        if let Some(column) = info.required_filter {
            write!(help, " (requires WHERE {column} = <value>)").unwrap();
        }
        help.push('\n');
    }
    help
}

fn find_table(name: &str) -> Result<&'static dyn SystemTable> {
    tables::SYSTEM_TABLES
        .iter()
        .copied()
        .find(|table| {
            let info = table.info();
            info.name.eq_ignore_ascii_case(name)
                || info.aliases.iter().any(|alias| alias.eq_ignore_ascii_case(name))
        })
        .with_context(|| format!("unknown system table '{name}'"))
}

struct TableInfo {
    name: &'static str,
    aliases: &'static [&'static str],
    required_filter: Option<&'static str>,
}

type SelectFuture<'a> = Pin<Box<dyn Future<Output = Result<ColumnResult>> + 'a>>;

trait SystemTable: Sync {
    fn info(&self) -> TableInfo;
    fn describe(&self) -> ColumnResult;
    fn select<'a>(&'a self, stmt: &'a SelectStatement, client: &'a AdminClient)
    -> SelectFuture<'a>;
}

struct Table<R: 'static, F, P> {
    name: &'static str,
    aliases: &'static [&'static str],
    columns: &'static [Column<R>],
    scope: Scope<P>,
    fetch: F,
}

impl<R, F> Table<R, F, ()> {
    const fn new(name: &'static str, columns: &'static [Column<R>], fetch: F) -> Self {
        Self::scoped(name, columns, Scope::Unscoped(|| ()), fetch)
    }
}

impl<R, F, P> Table<R, F, P> {
    const fn scoped(
        name: &'static str,
        columns: &'static [Column<R>],
        scope: Scope<P>,
        fetch: F,
    ) -> Self {
        Self { name, aliases: &[], columns, scope, fetch }
    }

    const fn with_aliases(mut self, aliases: &'static [&'static str]) -> Self {
        self.aliases = aliases;
        self
    }

    fn column(&self, name: &str) -> Result<&Column<R>> {
        self.columns
            .iter()
            .find(|column| column.name.eq_ignore_ascii_case(name))
            .with_context(|| format!("unknown column '{name}'"))
    }

    async fn read<C>(&self, stmt: &SelectStatement, context: &C) -> Result<ColumnResult>
    where
        F: AsyncFn(&C, P) -> Result<Vec<R>>,
    {
        let selected = match &stmt.columns {
            Some(names) => {
                names.iter().map(|name| self.column(name)).collect::<Result<Vec<_>>>()?
            }
            None => self.columns.iter().collect(),
        };
        let filter = stmt
            .filter
            .as_ref()
            .map(|predicate| {
                let column = self.column(&predicate.column)?;
                let value = column.kind.parse(column.name, &predicate.value)?;
                Ok::<_, anyhow::Error>(Filter { column, comparison: predicate.comparison, value })
            })
            .transpose()?;
        let order_by = stmt
            .order_by
            .as_ref()
            .map(|order| Ok::<_, anyhow::Error>((self.column(&order.column)?, order.descending)))
            .transpose()?;
        let scope = self.scope.bind(&stmt.table, filter.as_ref())?;
        let limit = stmt.limit.unwrap_or(usize::MAX);
        let mut result = ColumnResult {
            columns: selected.iter().map(|column| column.name.to_owned()).collect(),
            rows: Vec::new(),
        };
        if limit == 0 {
            return Ok(result);
        }

        let rows = (self.fetch)(context, scope)
            .await?
            .into_iter()
            .filter(|row| filter.as_ref().is_none_or(|filter| filter.matches(row)));
        let project = |row| Row {
            values: selected.iter().map(|column| column.kind.display((column.get)(&row))).collect(),
        };
        result.rows = if let Some((column, descending)) = order_by {
            let mut rows: Vec<_> = rows.map(|row| ((column.get)(&row), row)).collect();
            rows.sort_by(|(left, _), (right, _)| column.kind.sort_order(left, right, descending));
            rows.into_iter().take(limit).map(|(_, row)| project(row)).collect()
        } else {
            rows.take(limit).map(project).collect()
        };
        Ok(result)
    }
}

impl<R, F, P> SystemTable for Table<R, F, P>
where
    F: AsyncFn(&AdminClient, P) -> Result<Vec<R>> + Sync,
{
    fn info(&self) -> TableInfo {
        TableInfo {
            name: self.name,
            aliases: self.aliases,
            required_filter: match &self.scope {
                Scope::Unscoped(_) => None,
                Scope::Required { column, .. } => Some(column),
            },
        }
    }

    fn describe(&self) -> ColumnResult {
        ColumnResult {
            columns: vec!["column".into(), "type".into()],
            rows: self
                .columns
                .iter()
                .map(|column| Row { values: vec![column.name.into(), column.kind.name().into()] })
                .collect(),
        }
    }

    fn select<'a>(
        &'a self,
        stmt: &'a SelectStatement,
        client: &'a AdminClient,
    ) -> SelectFuture<'a> {
        Box::pin(self.read(stmt, client))
    }
}

// The current WHERE clause can bind one required equality, such as a database
// or group ID.
enum Scope<P> {
    Unscoped(fn() -> P),
    Required { column: &'static str, decode: fn(&Value) -> Option<P> },
}

impl<P> Scope<P> {
    const fn required(column: &'static str, decode: fn(&Value) -> Option<P>) -> Self {
        Self::Required { column, decode }
    }

    fn bind<R>(&self, table: &str, filter: Option<&Filter<'_, R>>) -> Result<P> {
        match self {
            Self::Unscoped(value) => Ok(value()),
            Self::Required { column, decode } => {
                let filter = filter
                    .filter(|filter| {
                        filter.column.name == *column && filter.comparison == Comparison::Eq
                    })
                    .with_context(|| format!("'{table}' requires WHERE {column} = <value>"))?;
                decode(&filter.value)
                    .with_context(|| format!("invalid value for required column '{column}'"))
            }
        }
    }
}

struct Filter<'a, R> {
    column: &'a Column<R>,
    comparison: Comparison,
    value: Value,
}

impl<R> Filter<'_, R> {
    fn matches(&self, row: &R) -> bool {
        let value = (self.column.get)(row);
        if value.is_null() {
            return false;
        }
        let order = self.column.kind.compare(&value, &self.value);
        match self.comparison {
            Comparison::Eq => order.is_eq(),
            Comparison::Ne => order.is_ne(),
            Comparison::Lt => order.is_lt(),
            Comparison::Le => order.is_le(),
            Comparison::Gt => order.is_gt(),
            Comparison::Ge => order.is_ge(),
        }
    }
}

struct Column<R> {
    name: &'static str,
    kind: Kind,
    get: fn(&R) -> Value,
}

#[derive(Clone, Copy)]
enum Kind {
    Unsigned,
    Float,
    Text,
    Bytes,
    ByteRate,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Unsigned => "uint64",
            Self::Float => "float64",
            Self::Text => "text",
            Self::Bytes => "bytes",
            Self::ByteRate => "bytes/s",
        }
    }

    fn parse(self, column: &str, value: &SqlValue) -> Result<Value> {
        let text = &value.text;
        match self {
            Self::Text => Ok(text.clone().into()),
            Self::Unsigned if !value.quoted => {
                let number: u64 = text
                    .parse()
                    .with_context(|| format!("{column} expects an unsigned integer"))?;
                Ok(number.into())
            }
            Self::Unsigned => bail!("{column} expects an unquoted unsigned integer"),
            Self::Float if !value.quoted => parse_number(column, text, 1),
            Self::Float => bail!("{column} expects an unquoted number"),
            Self::Bytes if !value.quoted => {
                let (number, unit) = byte_unit(text);
                let bytes = parse_byte_count(number, unit).with_context(|| {
                    format!("{column} expects a whole, non-negative byte count")
                })?;
                Ok(bytes.into())
            }
            Self::Bytes => bail!("{column} expects an unquoted byte count"),
            Self::ByteRate if !value.quoted => {
                let (number, unit) = byte_unit(text.strip_suffix("/s").unwrap_or(text));
                parse_number(column, number, unit)
            }
            Self::ByteRate => bail!("{column} expects an unquoted byte rate"),
        }
    }

    fn compare(self, left: &Value, right: &Value) -> Ordering {
        match self {
            Self::Unsigned | Self::Bytes => left.as_u64().cmp(&right.as_u64()),
            Self::Float | Self::ByteRate => {
                left.as_f64().partial_cmp(&right.as_f64()).expect("finite JSON numbers")
            }
            Self::Text => left.as_str().cmp(&right.as_str()),
        }
    }

    fn sort_order(self, left: &Value, right: &Value, descending: bool) -> Ordering {
        if left.is_null() || right.is_null() {
            return left.is_null().cmp(&right.is_null());
        }
        if descending { self.compare(right, left) } else { self.compare(left, right) }
    }

    fn display(self, value: Value) -> Value {
        match (self, value.as_f64()) {
            (Self::Bytes, Some(bytes)) => format_bytes(bytes).into(),
            (Self::ByteRate, Some(bytes)) => format!("{}/s", format_bytes(bytes)).into(),
            _ => value,
        }
    }
}

const BYTE_UNITS: &[(&str, u64)] = &[
    ("EiB", 1 << 60),
    ("PiB", 1 << 50),
    ("TiB", 1 << 40),
    ("GiB", 1 << 30),
    ("MiB", 1 << 20),
    ("KiB", 1 << 10),
    ("B", 1),
];

fn byte_unit(text: &str) -> (&str, u64) {
    BYTE_UNITS
        .iter()
        .find_map(|(unit, scale)| text.strip_suffix(unit).map(|number| (number, *scale)))
        .unwrap_or((text, 1))
}

fn parse_byte_count(number: &str, scale: u64) -> Option<u64> {
    let Some((whole, fraction)) = number.split_once('.') else {
        return number.parse::<u64>().ok()?.checked_mul(scale);
    };
    let whole = whole.parse::<u64>().ok()?.checked_mul(scale)?;
    // Scale from the least significant digit and reject fractions of a byte.
    let mut bytes = 0;
    for digit in fraction.bytes().rev() {
        let digit = digit.checked_sub(b'0').filter(|digit| *digit <= 9)?;
        let scaled = u64::from(digit) * scale + bytes;
        if !scaled.is_multiple_of(10) {
            return None;
        }
        bytes = scaled / 10;
    }
    whole.checked_add(bytes)
}

fn parse_number(column: &str, text: &str, scale: u64) -> Result<Value> {
    let number =
        text.parse::<f64>().with_context(|| format!("{column} expects a number"))? * scale as f64;
    if !number.is_finite() {
        bail!("{column} expects a finite number");
    }
    Ok(number.into())
}

fn format_bytes(bytes: f64) -> String {
    let &(unit, scale) = BYTE_UNITS
        .iter()
        .find(|(_, scale)| bytes.abs() >= *scale as f64)
        .unwrap_or(BYTE_UNITS.last().unwrap());
    let amount = bytes / scale as f64;
    if scale == 1 && amount.fract() == 0.0 {
        format!("{amount:.0} {unit}")
    } else {
        format!("{amount:.2} {unit}")
    }
}
