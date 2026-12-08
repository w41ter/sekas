// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use rustyline::completion::{Completer, Pair};
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::validate::Validator;
use rustyline::{Context, Helper};

pub(super) struct ShellCompleter;

impl Highlighter for ShellCompleter {}
impl Validator for ShellCompleter {}
impl Hinter for ShellCompleter {
    type Hint = String;
}
impl Helper for ShellCompleter {}

impl Completer for ShellCompleter {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let input = &line[..pos];
        let start = input
            .rfind(char::is_whitespace)
            .map_or(0, |index| index + input[index..].chars().next().unwrap().len_utf8());
        let prefix = input[start..].to_ascii_lowercase();
        let command = input[..start].to_ascii_uppercase();
        let words: Vec<_> = command.split_whitespace().collect();
        let words = words.strip_prefix(&["EXPLAIN"]).unwrap_or(&words);
        let candidates = keywords(words)
            .iter()
            .filter_map(|&word| {
                word.to_ascii_lowercase()
                    .starts_with(&prefix)
                    .then(|| Pair { display: word.into(), replacement: format!("{word} ") })
            })
            .collect();
        Ok((start, candidates))
    }
}

fn keywords(words: &[&str]) -> &'static [&'static str] {
    match words {
        [] => &[
            "ALTER", "EXECUTE", "EXPLAIN", "SELECT", "DESCRIBE", "CREATE", "HELP", "GET", "PUT",
            "DELETE", "SET",
        ],
        ["ALTER"] => &["NODE", "CLUSTER", "SCHEDULER", "BALANCER_POLICY", "GROUP"],
        ["ALTER", "CLUSTER" | "SCHEDULER"] | ["ALTER", "NODE" | "GROUP" | "BALANCER_POLICY", _] => {
            &["SET"]
        }
        ["ALTER", "NODE", _, "SET"] => &["STATE"],
        ["ALTER", "NODE", _, "SET", "STATE", "="] => {
            &["ACTIVE", "CORDONED", "DRAINED", "EVACUATED", "DECOMMISSIONED"]
        }
        ["ALTER", "CLUSTER", "SET"] => &[
            "balancer.max_concurrent_tasks",
            "balancer.max_concurrent_copy_bytes",
            "balancer.deadline.disk",
        ],
        ["ALTER", "SCHEDULER", "SET"] => &["AUTOMATIC_PLACEMENT"],
        ["ALTER", "BALANCER_POLICY", _, "SET"] => &["ENABLED"],
        ["ALTER", "GROUP", _, "SET"] => &["AUTOMATIC_PLACEMENT_PAUSED_UNTIL_MS"],
        ["EXECUTE"] => {
            &["NODE", "CLUSTER", "GROUP", "REPLICA", "SHARD", "JOB", "TABLE", "TRANSACTION"]
        }
        ["EXECUTE", "NODE", _] | ["EXECUTE", "CLUSTER"] => &["CHECK_RESTART"],
        ["EXECUTE", "GROUP", _] => &["TRANSFER_LEADER"],
        ["EXECUTE", "REPLICA", _] => &["MOVE", "SNAPSHOT"],
        ["EXECUTE", "SHARD", _] => &["MOVE", "SPLIT", "MERGE"],
        ["EXECUTE", "JOB", _] => &["WAIT", "CANCEL", "RETRY"],
        ["EXECUTE", "TABLE", _] => &["LOCATE", "INSPECT_INTENT"],
        ["EXECUTE", "TRANSACTION", _] => &["INSPECT"],
        [
            "EXECUTE",
            "GROUP" | "REPLICA" | "SHARD" | "TABLE" | "JOB",
            _,
            "TRANSFER_LEADER" | "MOVE" | "MERGE" | "LOCATE" | "INSPECT_INTENT" | "WAIT" | "RETRY",
        ]
        | ["EXECUTE", "CLUSTER", "CHECK_RESTART"] => &["WITH"],
        ["EXECUTE", "CLUSTER", "CHECK_RESTART", "WITH"] => &["offline_nodes"],
        ["EXECUTE", "GROUP", _, "TRANSFER_LEADER", "WITH"] => &["to_replica"],
        ["EXECUTE", "REPLICA", _, "MOVE", "WITH"] => &["to_node"],
        ["EXECUTE", "SHARD", _, "MOVE", "WITH"] => &["to_group"],
        ["EXECUTE", "SHARD", _, "MERGE", "WITH"] => &["with_shard"],
        ["EXECUTE", "TABLE", _, "LOCATE" | "INSPECT_INTENT", "WITH"] => &["key", "key_hex"],
        ["EXECUTE", "JOB", _, "WAIT", "WITH"] => &["timeout"],
        ["EXECUTE", "JOB", _, "RETRY", "WITH"] => &["request_id"],
        _ => &[],
    }
}
