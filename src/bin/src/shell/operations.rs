// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use sekas_server::admin::*;
use serde_json::Value;

use super::admin::AdminClient;
use super::parser::{AdminAssignment, AdminCommand, AdminStatement};
use super::{ColumnResult, ExecuteResult, Row};

pub(super) const HELP: &str = "
ALTER <object> [<id>] SET <field> = <value>
EXECUTE <object> [<id>] <action> [WITH <argument> = <value>, ...]
Prefix an operation with EXPLAIN to preview it.

ALTER NODE 1 SET STATE = CORDONED | DRAINED | EVACUATED | DECOMMISSIONED | ACTIVE;
EXECUTE NODE 1 CHECK_RESTART;
EXECUTE CLUSTER CHECK_RESTART WITH offline_nodes = (1, 2);
SELECT * FROM node_maintenance WHERE node_id = 1;
ALTER SCHEDULER SET automatic_placement = FALSE;
ALTER BALANCER_POLICY disk SET enabled = FALSE;
ALTER CLUSTER SET balancer.max_concurrent_tasks = 4;
ALTER CLUSTER SET balancer.max_concurrent_copy_bytes = 1073741824;
ALTER CLUSTER SET balancer.max_concurrent_tasks = DEFAULT;
ALTER GROUP 42 SET automatic_placement_paused_until_ms = 1796721600000;
SELECT * FROM configuration;
EXECUTE GROUP 42 TRANSFER_LEADER WITH to_replica = 103;
EXECUTE REPLICA 101 MOVE WITH to_node = 9;
EXECUTE REPLICA 101 SNAPSHOT;
SELECT * FROM local_replicas;
Use --local-addr to inspect or snapshot a replica without querying Root.
EXECUTE SHARD 5 MOVE WITH to_group = 42;
EXECUTE SHARD 5 SPLIT;
EXECUTE SHARD 5 MERGE WITH with_shard = 6;
EXECUTE TABLE db.kv LOCATE WITH key = 'example';
EXECUTE TABLE db.kv INSPECT_INTENT WITH key = 'example', start_version = 123;
EXECUTE TRANSACTION 123 INSPECT;
SELECT * FROM jobs WHERE id = 851;
EXECUTE JOB 851 WAIT WITH timeout = '60s';
EXECUTE JOB 851 CANCEL;
EXECUTE JOB 851 RETRY;
Placement actions accept an optional request_id for safe retries.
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
                "DECOMMISSIONED" => NodeTargetState::Decommissioned,
                _ => bail!("unknown NODE state; see HELP ALTER"),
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
        ("cluster", AdminCommand::Execute { action, arguments }) if action == "check_restart" => {
            let setting = only(&arguments, "offline_nodes")?;
            let offline_nodes = setting
                .values
                .iter()
                .map(|value| {
                    value.text.parse::<u64>().context("offline_nodes expects numeric node IDs")
                })
                .collect::<Result<Vec<_>>>()?;
            let impact: RestartImpact =
                client.post(path::RESTART_CHECK, &RestartCheck { offline_nodes }).await?;
            Ok(data([
                ("offline_nodes", impact.offline_nodes.into()),
                ("affected_groups", impact.affected_groups.into()),
                ("leaders", impact.leaders.into()),
                ("leader_unknown", impact.leader_unknown.into()),
                ("quorum_at_risk", impact.quorum_at_risk.into()),
                ("degraded", impact.degraded.into()),
            ]))
        }
        ("table", AdminCommand::Execute { action, arguments })
            if matches!(action.as_str(), "locate" | "inspect_intent") =>
        {
            ensure!(!preview, "key inspection is read-only");
            inspect_key(
                client,
                id.context("missing qualified table name")?,
                action == "inspect_intent",
                arguments,
            )
            .await
        }
        ("replica", AdminCommand::Execute { action, arguments }) if action == "snapshot" => {
            ensure!(arguments.is_empty(), "SNAPSHOT takes no arguments");
            let replica_id = object_id(id, "replica")?;
            let addr = match client.local_addr() {
                Some(addr) => addr.to_owned(),
                None => {
                    let location: ReplicaLocation = client
                        .get(path::REPLICA_LOCATION, &[("replica_id", &replica_id.to_string())])
                        .await?;
                    location.addr
                }
            };
            if preview {
                return Ok(data([("replica_id", replica_id.into()), ("addr", addr.into())]));
            }
            let snapshot: LocalSnapshot = client
                .post_local(&addr, path::LOCAL_SNAPSHOT, &SnapshotRequest { replica_id })
                .await?;
            Ok(data([
                ("replica_id", snapshot.replica_id.into()),
                ("snapshot_id", snapshot.snapshot_id.into()),
                ("index", snapshot.index.into()),
                ("term", snapshot.term.into()),
            ]))
        }
        ("job", AdminCommand::Execute { action, arguments }) => {
            ensure!(!preview || action == "retry", "only JOB RETRY can be previewed");
            let id = object_id(id, "job")?;
            match action.as_str() {
                "wait" => {
                    let timeout = if arguments.is_empty() {
                        Duration::from_secs(60)
                    } else {
                        let value = scalar(only(&arguments, "timeout")?)?;
                        let seconds = value.strip_suffix('s').unwrap_or(value).parse()?;
                        Duration::from_secs(seconds)
                    };
                    wait_for_job(client, id, timeout).await
                }
                "cancel" => {
                    ensure!(arguments.is_empty(), "CANCEL takes no arguments");
                    let job = client.post(path::JOBS, &serde_json::json!({"id": id})).await?;
                    Ok(job_result(job))
                }
                "retry" => {
                    let request_id = request_id(&arguments)?;
                    let request = RetryPlacement { id, request_id, preview };
                    let result = client
                        .post(path::RETRY_PLACEMENT, &request)
                        .await
                        .with_context(|| format!("placement request ID {}", request.request_id))?;
                    Ok(submission_result(result))
                }
                _ => bail!("JOB accepts WAIT, CANCEL, or RETRY"),
            }
        }
        (_, AdminCommand::Execute { action, mut arguments }) => {
            let request_id = match arguments.iter().position(|arg| arg.key == "request_id") {
                Some(index) => scalar(&arguments.remove(index))?.to_owned(),
                None => request_id(&[])?,
            };
            let id = object_id(id, &object)?;
            let operation = match (object.as_str(), action.as_str()) {
                ("group", "transfer_leader") => PlacementOperation::TransferLeader {
                    group_id: id,
                    to_replica: unsigned(&arguments, "to_replica")?,
                },
                ("replica", "move") => PlacementOperation::MoveReplica {
                    replica_id: id,
                    to_node: unsigned(&arguments, "to_node")?,
                },
                ("shard", "move") => PlacementOperation::MoveShard {
                    shard_id: id,
                    to_group: unsigned(&arguments, "to_group")?,
                },
                ("shard", "split") => {
                    ensure!(arguments.is_empty(), "SPLIT takes no arguments");
                    PlacementOperation::SplitShard { shard_id: id }
                }
                ("shard", "merge") => PlacementOperation::MergeShards {
                    shard_id: id,
                    with_shard: unsigned(&arguments, "with_shard")?,
                },
                _ => bail!("unsupported action {action} on {object}; see HELP EXECUTE"),
            };
            let request = ManualPlacement { request_id, preview, operation };
            let submitted: PlacementSubmission = client
                .post(path::PLACEMENT, &request)
                .await
                .with_context(|| format!("placement request ID {}", request.request_id))?;
            Ok(submission_result(submitted))
        }
        (_, AdminCommand::Alter(settings)) => {
            let [setting] = settings.as_slice() else {
                bail!("set one configuration field at a time")
            };
            let key = match object.as_str() {
                "cluster" => setting.key.clone(),
                "scheduler" if setting.key == "automatic_placement" => {
                    "scheduler.automatic_placement".into()
                }
                "balancer_policy" if setting.key == "enabled" => {
                    let policy = id.context("missing balancer policy")?.to_ascii_lowercase();
                    format!("balancer.enabled.{policy}")
                }
                "group" if setting.key == "automatic_placement_paused_until_ms" => {
                    format!("group.{}.{}", object_id(id, "group")?, setting.key)
                }
                _ => bail!("unsupported setting {} on {object}; see HELP ALTER", setting.key),
            };
            let value = scalar(setting)?;
            let value = if !setting.values[0].quoted && value.eq_ignore_ascii_case("default") {
                None
            } else {
                Some(value.to_ascii_lowercase())
            };
            let entry: ConfigurationEntry =
                client.post(path::CONFIGURATION, &SetConfiguration { key, value, preview }).await?;
            Ok(data([
                ("key", entry.key.into()),
                ("value", entry.value.into()),
                ("source", entry.source.into()),
                ("mode", entry.mode.into()),
            ]))
        }
    }
}

fn request_id(arguments: &[AdminAssignment]) -> Result<String> {
    if arguments.is_empty() {
        return Ok(format!("{:032x}", rand::random::<u128>()));
    }
    Ok(scalar(only(arguments, "request_id")?)?.to_owned())
}

fn submission_result(submitted: PlacementSubmission) -> ExecuteResult {
    data([
        ("job_id", submitted.job_id.into()),
        ("request_id", submitted.request_id.into()),
        ("action", submitted.action.into()),
        ("target", submitted.target.into()),
        ("state", submitted.state.into()),
    ])
}

pub(super) async fn inspect_transaction(
    client: &sekas_client::SekasClient,
    timeout: Option<Duration>,
    stmt: AdminStatement,
) -> Result<ExecuteResult> {
    let AdminCommand::Execute { action, arguments } = &stmt.command else {
        bail!("TRANSACTION accepts EXECUTE ... INSPECT");
    };
    ensure!(
        !stmt.preview && action == "inspect" && arguments.is_empty(),
        "expected EXECUTE TRANSACTION <start_version> INSPECT"
    );
    let version = object_id(stmt.id, "transaction")?;
    let record =
        sekas_client::TxnStateTable::new(client.clone(), timeout).get_txn_record(version).await?;
    let Some(record) = record else {
        return Ok(ExecuteResult::Msg(format!("No retained transaction record for {version}")));
    };
    Ok(data([
        ("start_version", record.start_version.into()),
        ("state", record.state.as_str_name().into()),
        ("heartbeat_ms", record.heartbeat.into()),
        ("commit_version", record.commit_version.into()),
        ("deadline_ms", record.deadline_ms.into()),
        ("async_keys", record.async_keys.len().into()),
    ]))
}

async fn inspect_key(
    client: &AdminClient,
    qualified: String,
    lookup_intent: bool,
    mut arguments: Vec<AdminAssignment>,
) -> Result<ExecuteResult> {
    let (database, table) = qualified.split_once('.').context("expected database.table")?;
    let start_version = if lookup_intent {
        let index = arguments
            .iter()
            .position(|arg| arg.key == "start_version")
            .context("INSPECT_INTENT requires start_version")?;
        Some(scalar(&arguments.remove(index))?.parse::<u64>().context("invalid start_version")?)
    } else {
        None
    };
    let key = match arguments.as_slice() {
        [setting] if setting.key == "key" => scalar(setting)?.as_bytes().to_vec(),
        [setting] if setting.key == "key_hex" => {
            let value = scalar(setting)?.as_bytes();
            ensure!(value.len() % 2 == 0, "key_hex requires pairs of hexadecimal digits");
            value
                .as_chunks::<2>()
                .0
                .iter()
                .map(|byte| Ok(u8::from_str_radix(std::str::from_utf8(byte)?, 16)?))
                .collect::<Result<Vec<_>>>()?
        }
        _ => bail!("specify key or key_hex"),
    };
    let result: KeyLocation = client
        .post(
            path::KEY_INSPECTION,
            &KeyInspection { database: database.into(), table: table.into(), key, start_version },
        )
        .await?;
    if let Some(intent) = result.intent {
        return Ok(data([
            ("start_version", start_version.into()),
            ("shard_id", result.shard_id.into()),
            ("group_id", result.group_id.into()),
            ("found", intent.found.into()),
            ("async_commit", intent.async_commit.into()),
            ("candidate_version", intent.candidate_version.into()),
            ("deadline_ms", intent.deadline_ms.into()),
        ]));
    }
    Ok(data([
        ("table_id", result.table_id.into()),
        ("shard_id", result.shard_id.into()),
        ("group_id", result.group_id.into()),
        ("route_epoch", result.route_epoch.into()),
        ("catalog_epoch", result.catalog_epoch.into()),
        ("leader_replica", result.leader_replica.into()),
        ("leader_node", result.leader_node.into()),
        ("term", result.term.into()),
    ]))
}

async fn wait_for_job(client: &AdminClient, id: u64, timeout: Duration) -> Result<ExecuteResult> {
    let poll = async {
        let id = id.to_string();
        loop {
            let jobs: Vec<PlacementJobStatus> = client.get(path::JOBS, &[("id", &id)]).await?;
            let job = jobs.into_iter().next().with_context(|| format!("job {id} not found"))?;
            if job.finished_at_ms.is_some() {
                return Ok(job_result(job));
            }
            sekas_runtime::time::sleep(Duration::from_millis(200)).await;
        }
    };
    sekas_runtime::select! {
        result = sekas_runtime::time::timeout(timeout, poll) => {
            result.with_context(|| format!("timed out waiting for job {id}"))?
        }
        () = sekas_runtime::ShutdownNotifier::new().ctrl_c() => bail!("stopped waiting for job {id}"),
    }
}

fn job_result(job: PlacementJobStatus) -> ExecuteResult {
    data([
        ("id", job.id.into()),
        ("action", job.action.into()),
        ("state", job.state.into()),
        ("detail", job.detail.into()),
    ])
}

fn unsigned(settings: &[AdminAssignment], key: &str) -> Result<u64> {
    scalar(only(settings, key)?)?
        .parse()
        .with_context(|| format!("{key} must be an unsigned integer"))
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
        ("degraded", report.degraded.into()),
        ("evacuation", serde_json::to_value(report.evacuation).expect("serialize evacuation")),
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
