// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use super::*;
use crate::admin::{
    ManualPlacement, PlacementJobStatus, PlacementOperation, PlacementSubmission, RetryPlacement,
};
use crate::replica::validate_shard_repartition;

impl ReconcileScheduler {
    pub(in crate::root) async fn submit_manual(
        &self,
        request: ManualPlacement,
    ) -> Result<PlacementSubmission> {
        let ManualPlacement { request_id, preview, operation } = request;
        if request_id.is_empty() || request_id.len() > 128 {
            return Err(invalid("request_id must contain 1 to 128 bytes"));
        }
        let encoded = serde_json::to_string(&operation)
            .map_err(|error| Error::InvalidData(error.to_string()))?;
        let mut recover = self.poll.lock().await;
        let schema = self.ctx.shared.schema()?;
        let term = schema.term().await?;
        if *recover {
            self.ctx.bg_jobs.recover_placement().await?;
            *recover = false;
        }
        if !preview {
            for job in schema.list_job().await? {
                if let Some(Job::Placement(task)) = &job.job
                    && task.request_id.as_ref() == Some(&request_id)
                {
                    if task.manual_operation.as_ref() != Some(&encoded) {
                        return Err(invalid("request_id was already used for another action"));
                    }
                    let (action, target) = task.action.as_ref().unwrap().target();
                    return Ok(PlacementSubmission {
                        job_id: Some(job.id),
                        request_id,
                        action: action.into(),
                        target,
                        state: if task.outcome.is_some() { "finished" } else { "accepted" }.into(),
                    });
                }
            }
        }

        let options = schema.balance_config(self.ctx.cfg.balance.clone()).await?;
        let view = self.ctx.cluster_view(&schema).await?;
        let action = manual_action(&view, &operation)?;
        if !view.permits_copy(&action, &options) {
            return Err(invalid("placement copy budget is occupied; wait for an active copy"));
        }
        self.check_copy_destinations(&view, &action, &options)?;
        let (kind, target) = action.target();
        let active = view.placements.len() + view.creating;
        if active >= options.max_concurrent_tasks.get() {
            return Err(invalid("placement queue is full; retry when an active task finishes"));
        }

        let mut result = PlacementSubmission {
            job_id: None,
            request_id: request_id.clone(),
            action: kind.into(),
            target,
            state: if preview { "planned" } else { "accepted" }.into(),
        };
        if !preview {
            self.ctx.check_term(&schema, term).await?;
            let job = BackgroundJob {
                id: 0,
                job: Some(Job::Placement(PlacementJob {
                    action: Some(action),
                    reason: "Manual placement requested".into(),
                    created_at: timestamp_millis(),
                    request_id: Some(request_id),
                    manual_operation: Some(encoded),
                    ..Default::default()
                })),
            };
            *recover = true;
            let job = self.ctx.bg_jobs.append(job).await?;
            *recover = false;
            result.job_id = Some(job.id);
            self.wake();
        }
        Ok(result)
    }

    fn check_copy_destinations(
        &self,
        view: &ClusterView,
        action: &Action,
        options: &BalanceConfig,
    ) -> Result<()> {
        let (destinations, bytes) = match action {
            Action::MoveReplica(move_replica) => (
                vec![move_replica.target_node],
                view.group(move_replica.group).and_then(|group| view.samples.group(group).bytes),
            ),
            Action::MoveShard(move_shard) => (
                view.group(move_shard.desc.dest_group_id)
                    .into_iter()
                    .flat_map(|group| group.replicas.iter().map(|replica| replica.node_id))
                    .collect(),
                view.samples.shard(move_shard.desc.get_shard_id()).bytes,
            ),
            _ => return Ok(()),
        };
        let resources = self
            .ctx
            .cluster_stats
            .node_resources(Duration::from_secs(self.ctx.cfg.liveness_threshold_sec));
        let fraction = options.deadline(BalanceDimension::Disk).unwrap_or(100.) / 100.;
        if let Some(node) = destinations
            .into_iter()
            .find(|node| !super::plan::copy_fits_disk(resources.get(node), bytes, fraction))
        {
            return Err(invalid(format!("node {node} has insufficient reported disk headroom")));
        }
        Ok(())
    }

    pub(in crate::root) async fn retry_manual(
        &self,
        request: RetryPlacement,
    ) -> Result<PlacementSubmission> {
        let schema = self.ctx.shared.schema()?;
        let job = schema
            .get_job(request.id)
            .await?
            .ok_or_else(|| invalid(format!("job {} not found", request.id)))?;
        let Some(Job::Placement(task)) = job.job else {
            return Err(invalid("only manual placement jobs can be retried"));
        };
        if !task.outcome.is_some_and(|outcome| {
            matches!(outcome.kind(), OutcomeKind::Cancelled | OutcomeKind::Failed)
        }) {
            return Err(invalid("retry requires a cancelled or failed job"));
        }
        if task.request_id.as_deref() == Some(&request.request_id) {
            return Err(invalid("retry requires a new request_id"));
        }
        let operation = task
            .manual_operation
            .as_ref()
            .ok_or_else(|| invalid("only manual placement jobs can be retried"))?;
        let operation = serde_json::from_str(operation)
            .map_err(|error| Error::InvalidData(error.to_string()))?;
        self.submit_manual(ManualPlacement {
            request_id: request.request_id,
            preview: request.preview,
            operation,
        })
        .await
    }

    pub(in crate::root) async fn cancel_manual(&self, id: u64) -> Result<PlacementJobStatus> {
        let mut recover = self.poll.lock().await;
        let schema = self.ctx.shared.schema()?;
        let job =
            schema.get_job(id).await?.ok_or_else(|| invalid(format!("job {id} not found")))?;
        let Some(Job::Placement(task)) = &job.job else {
            return Err(invalid("only manual placement jobs can be cancelled"));
        };
        if task.outcome.as_ref().is_some_and(|outcome| outcome.kind() == OutcomeKind::Cancelled) {
            return Ok(self.placement_status(&job).unwrap());
        }
        if task.request_id.is_none() || task.started || task.outcome.is_some() {
            return Err(invalid("only queued manual placement jobs can be cancelled"));
        }
        let new = BackgroundJob {
            id,
            job: Some(Job::Placement(PlacementJob {
                outcome: Some(Outcome {
                    kind: OutcomeKind::Cancelled as i32,
                    detail: "Cancelled before dispatch".into(),
                    finished_at: timestamp_millis(),
                }),
                ..task.clone()
            })),
        };
        *recover = true;
        self.ctx.bg_jobs.replace_schedule_job(&job, new.clone()).await?;
        *recover = false;
        self.attempts.lock().unwrap().remove(&id);
        self.wake();
        Ok(self.placement_status(&new).unwrap())
    }

    pub(in crate::root) fn placement_status(
        &self,
        job: &BackgroundJob,
    ) -> Option<PlacementJobStatus> {
        let Job::Placement(task) = job.job.as_ref()? else { return None };
        let (action, target) = task.action.as_ref()?.target();
        let attempts = self.attempts.lock().unwrap();
        let execution = attempts.get(&job.id);
        let (state, detail) = if let Some(outcome) = &task.outcome {
            let state = match outcome.kind() {
                OutcomeKind::Succeeded => "succeeded",
                OutcomeKind::Cancelled => "cancelled",
                OutcomeKind::Failed => "failed",
            };
            (state, outcome.detail.as_str())
        } else if execution.is_some_and(|status| status.running) {
            ("running", task.reason.as_str())
        } else if let Some(waiting) = execution.and_then(|status| status.waiting.as_deref()) {
            ("waiting", waiting)
        } else {
            ("ready", task.reason.as_str())
        };
        Some(PlacementJobStatus {
            id: job.id,
            action: action.into(),
            target,
            state: state.into(),
            source: if task.request_id.is_some() { "manual" } else { "scheduler" }.into(),
            request_id: task.request_id.clone(),
            created_at_ms: task.created_at,
            finished_at_ms: task.outcome.as_ref().map(|outcome| outcome.finished_at),
            detail: detail.into(),
        })
    }
}

fn manual_action(view: &ClusterView, operation: &PlacementOperation) -> Result<Action> {
    use PlacementOperation::*;
    Ok(match *operation {
        TransferLeader { group_id, to_replica } => {
            let group = ready_group(view, group_id)?;
            let leader = view
                .samples
                .leader(group_id)
                .ok_or_else(|| invalid(format!("group {group_id} has no fresh leader report")))?;
            if leader.replica_id == to_replica {
                return Err(invalid(format!("replica {to_replica} is already the leader")));
            }
            let eligible = group.replicas.iter().any(|replica| {
                replica.id == to_replica
                    && replica.role() == ReplicaRole::Voter
                    && view.available.contains(&replica.node_id)
            });
            if !eligible || view.leader_target_lag(group_id, to_replica).is_none() {
                return Err(invalid(format!(
                    "replica {to_replica} is not an active caught-up voter"
                )));
            }
            Action::TransferLeader(action::TransferLeader {
                group: group_id,
                source: leader.replica_id,
                target: to_replica,
                version: GroupVersion { epoch: group.epoch, term: leader.term },
                draining_node: None,
            })
        }
        MoveReplica { replica_id, to_node } => {
            let (group, replica) = view
                .groups
                .iter()
                .find_map(|group| {
                    group.replicas.iter().find(|r| r.id == replica_id).map(|r| (group, r))
                })
                .ok_or_else(|| invalid(format!("replica {replica_id} not found")))?;
            ready_group(view, group.id)?;
            if replica.role() != ReplicaRole::Voter
                || !view.replica_targets(group).any(|n| n == to_node)
            {
                return Err(invalid(format!("cannot move replica {replica_id} to node {to_node}")));
            }
            Action::MoveReplica(action::MoveReplica {
                group: group.id,
                outgoing: replica_id,
                target_node: to_node,
                ..Default::default()
            })
        }
        MoveShard { shard_id, to_group } => {
            let (source, shard) = ready_shard(view, shard_id)?;
            let target = ready_group(view, to_group)?;
            if source.id == to_group
                || to_group == ROOT_GROUP_ID
                || !view.migration_idle(to_group)
                || !target.replicas.iter().all(|r| view.available.contains(&r.node_id))
            {
                return Err(invalid(format!("group {to_group} cannot currently receive a shard")));
            }
            Action::MoveShard(action::MoveShard {
                desc: MoveShardDesc {
                    shard_desc: Some(shard.clone()),
                    src_group_id: source.id,
                    src_group_epoch: source.epoch,
                    dest_group_id: to_group,
                    dest_group_epoch: target.epoch,
                },
                target_term: view.samples.leader(to_group).unwrap().term,
            })
        }
        SplitShard { shard_id } => {
            let (group, shard) = ready_shard(view, shard_id)?;
            validate_shard_repartition(group.id).map_err(invalid)?;
            Action::SplitShard(action::SplitShard {
                group: group.id,
                epoch: group.epoch,
                shard: shard.clone(),
                ..Default::default()
            })
        }
        MergeShards { shard_id, with_shard } => {
            let (group, shard) = ready_shard(view, shard_id)?;
            validate_shard_repartition(group.id).map_err(invalid)?;
            let other = group
                .shard(with_shard)
                .ok_or_else(|| invalid("merge requires two shards in the same group"))?;
            let mut shards = [shard, other];
            shards.sort_by_key(|shard| sekas_schema::shard::start_key(shard));
            let [left, right] = shards;
            let end = sekas_schema::shard::end_key(left);
            if left.id == right.id
                || left.table_id != right.table_id
                || end.is_empty()
                || end != sekas_schema::shard::start_key(right)
            {
                return Err(invalid("merge requires adjacent ranges in the same table"));
            }
            Action::MergeShards(action::MergeShards {
                group: group.id,
                version: view.version(group.id).unwrap(),
                left: left.clone(),
                right: right.clone(),
            })
        }
    })
}

fn ready_group(view: &ClusterView, id: u64) -> Result<&GroupDesc> {
    let group = view.group(id).ok_or_else(|| invalid(format!("group {id} not found")))?;
    if !view.group_available(id) || view.leader(id).is_none() {
        return Err(invalid(format!("group {id} is busy or has no leader")));
    }
    Ok(group)
}

fn ready_shard(view: &ClusterView, id: u64) -> Result<(&GroupDesc, &ShardDesc)> {
    let (group, shard) = view
        .groups
        .iter()
        .find_map(|group| group.shard(id).map(|shard| (group, shard)))
        .ok_or_else(|| invalid(format!("shard {id} not found")))?;
    ready_group(view, group.id)?;
    if shard.table_id < sekas_schema::FIRST_USER_TABLE_ID || !view.migration_idle(group.id) {
        return Err(invalid(format!(
            "shard {id} is a system shard or its group has a migration in progress"
        )));
    }
    Ok((group, shard))
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidArgument(message.into())
}
