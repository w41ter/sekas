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

use std::time::{Duration, Instant};

use crate::metrics::record_retry_reason;
use crate::rpc::Router;
use crate::trace::{TraceFutureExt, span_name};
use crate::{Error, Result};

const MIN_INTERVAL_MS: u64 = 8;
const MAX_INTERVAL_MS: u64 = 3000;

pub struct RetryState {
    interval_ms: u64,
    deadline: Option<Instant>,
    unreachable_group: Option<(u64, u64)>,
}

impl Default for RetryState {
    fn default() -> Self {
        Self::with_deadline_opt(None)
    }
}

impl RetryState {
    pub fn new(timeout: Duration) -> Self {
        Self::with_deadline_opt(Instant::now().checked_add(timeout))
    }

    pub fn with_timeout_opt(timeout: Option<Duration>) -> Self {
        Self::with_deadline_opt(timeout.and_then(|v| Instant::now().checked_add(v)))
    }

    pub fn with_deadline(deadline: Instant) -> Self {
        Self::with_deadline_opt(Some(deadline))
    }

    pub fn with_deadline_opt(deadline: Option<Instant>) -> Self {
        RetryState { interval_ms: MIN_INTERVAL_MS, deadline, unreachable_group: None }
    }

    #[inline]
    pub fn timeout(&self) -> Option<Duration> {
        self.deadline.map(|d| d.saturating_duration_since(Instant::now()))
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn reset_wait_interval(&mut self) {
        self.interval_ms = MIN_INTERVAL_MS;
        self.unreachable_group = None;
    }

    pub fn is_retryable(&self, err: &Error) -> bool {
        match err {
            Error::NotFound(_)
            | Error::EpochNotMatch(_)
            | Error::ShardRouteChanged(_)
            | Error::GroupNotAccessable(_) => true,
            Error::NotLeader(..)
            | Error::GroupNotFound(_)
            | Error::NotRootLeader(..)
            | Error::Connect(_) => {
                unreachable!()
            }
            Error::AllocReplicaEpochMismatch(_)
            | Error::InvalidArgument(_)
            | Error::TableNotFound(_)
            | Error::DeadlineExceeded(_)
            | Error::ResourceExhausted(_)
            | Error::AlreadyExists(_)
            | Error::CasFailed(_, _, _)
            | Error::TxnConflict
            | Error::LocalTxnNotAllowed
            | Error::Rpc(_)
            | Error::Transport(_)
            | Error::Internal(_) => false,
        }
    }

    pub async fn retry(&mut self, err: Error) -> Result<()> {
        if !self.is_retryable(&err) {
            return Err(err);
        }

        record_retry_reason(&err);
        self.force_retry().await
    }

    pub(crate) async fn retry_routed(&mut self, router: &Router, err: Error) -> Result<()> {
        let group = match &err {
            Error::GroupNotAccessable(id) => router.cached_group(*id).map(|g| (*id, g.epoch)),
            _ => None,
        };
        let result = if let Some((id, epoch)) = group.filter(|g| Some(*g) == self.unreachable_group)
        {
            // Use the backoff window to refresh membership while the request is idle.
            let deadline = self.backoff_deadline()?;
            futures::join!(self.retry(err), router.refresh_group(id, epoch, Some(deadline))).0
        } else {
            self.retry(err).await
        };
        self.unreachable_group = group;
        result
    }

    pub async fn force_retry(&mut self) -> Result<()> {
        let wake_at = self.backoff_deadline()?;
        self.unreachable_group = None;
        sekas_runtime::time::sleep(wake_at.saturating_duration_since(Instant::now()))
            .in_trace(span_name::CLIENT_RETRY_BACKOFF)
            .await;
        self.interval_ms = std::cmp::min(self.interval_ms * 2, MAX_INTERVAL_MS);
        Ok(())
    }

    fn backoff_deadline(&self) -> Result<Instant> {
        let now = Instant::now();
        let wake_at = now + Duration::from_millis(self.interval_ms);
        let wake_at = self.deadline.map_or(wake_at, |deadline| deadline.min(wake_at));
        if wake_at < now {
            return Err(Error::DeadlineExceeded("timeout".into()));
        }
        Ok(wake_at)
    }
}
