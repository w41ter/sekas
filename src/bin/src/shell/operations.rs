// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use anyhow::{Context, Result, bail, ensure};
use sekas_server::admin::{NodeMaintenance, NodeTargetState, SetNodeState, path};
use serde_json::Value;

use super::admin::AdminClient;
use super::parser::{AdminAssignment, AdminCommand, AdminStatement};
use super::{ColumnResult, ExecuteResult, Row};

pub(super) const HELP: &str = "
ALTER <object> [<id>] SET <field> = <value>
EXECUTE <object> [<id>] <action> [WITH <argument> = <value>, ...]
Prefix an operation with EXPLAIN to preview it.

ALTER NODE 1 SET STATE = CORDONED | DRAINED | EVACUATED | ACTIVE;
EXECUTE NODE 1 CHECK_RESTART;
SELECT * FROM node_maintenance WHERE node_id = 1;
";

pub(super) async fn execute(client: &AdminClient, stmt: AdminStatement) -> Result<ExecuteResult> {
    let AdminStatement { object, id, command, preview } = stmt;
    match (object.as_str(), command) {
        ("node", AdminCommand::Alter(settings)) => {
            let id = object_id(id, "node")?;
            let setting = only(&settings, "state")?;
            let state = match scalar(setting)?.to_ascii_uppercase().as_str() {
                "ACTIVE" => NodeTargetState::Active,
                "CORDONED" => NodeTargetState::Cordoned,
                "DRAINED" => NodeTargetState::Drained,
                "EVACUATED" => NodeTargetState::Evacuated,
                _ => bail!("NODE state must be ACTIVE, CORDONED, DRAINED, or EVACUATED"),
            };
            let request = SetNodeState { id, state, preview };
            let status = client.post(path::NODE_MAINTENANCE, &request).await?;
            Ok(maintenance_result(status))
        }
        ("node", AdminCommand::Execute { action, arguments }) if action == "check_restart" => {
            ensure!(arguments.is_empty(), "CHECK_RESTART takes no arguments");
            let id = object_id(id, "node")?.to_string();
            let status = client.get(path::NODE_MAINTENANCE, &[("node_id", &id)]).await?;
            Ok(maintenance_result(status))
        }
        _ => bail!("unsupported operation on {object}; see HELP ALTER or HELP EXECUTE"),
    }
}

fn maintenance_result(report: NodeMaintenance) -> ExecuteResult {
    data([
        ("node_id", report.node_id.into()),
        ("state", report.state.into()),
        ("target_state", report.target_state.as_str().into()),
        ("leaders", report.leaders.into()),
        ("leader_unknown", report.leader_unknown.into()),
        ("replicas", report.replicas.into()),
        ("quorum_at_risk", report.quorum_at_risk.into()),
    ])
}

fn data<const N: usize>(entries: [(&str, Value); N]) -> ExecuteResult {
    let (columns, values) =
        entries.into_iter().map(|(name, value)| (name.to_owned(), value)).unzip();
    ExecuteResult::Data(ColumnResult { columns, rows: vec![Row { values }] })
}

fn object_id(id: Option<String>, object: &str) -> Result<u64> {
    id.context("missing object ID")?
        .parse()
        .with_context(|| format!("{object} ID must be an unsigned integer"))
}

fn only<'a>(settings: &'a [AdminAssignment], key: &str) -> Result<&'a AdminAssignment> {
    match settings {
        [setting] if setting.key == key => Ok(setting),
        _ => bail!("expected {key} = <value>"),
    }
}

fn scalar(setting: &AdminAssignment) -> Result<&str> {
    ensure!(!setting.list, "{} expects a single value", setting.key);
    Ok(&setting.values[0].text)
}
