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
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use fastrace::future::FutureExt;
use fastrace::prelude::Span;
use sekas_api::server::v1::group_request_union::Request;
use sekas_api::server::v1::group_response_union::Response;
use sekas_api::server::v1::*;
use sekas_rock::lexical::lexical_next_boundary;
use sekas_runtime::JoinHandle;
use sekas_runtime::sync::mpsc;
use sekas_schema::system::txn::TXN_MAX_VERSION;

use crate::metrics::{DatabaseOperation, scan_payload_len};
use crate::trace::{TraceFutureExt, span_name};
use crate::{GroupClient, RetryState, SekasClient};

/// The range descriptor.
#[derive(Debug, Clone)]
pub enum Range {
    /// Scan range with same prefix.
    Prefix(Vec<u8>),
    /// Scan range with boundary keys.
    Range {
        /// The start key of boundary. All keys are scanned if not specified.
        begin: Option<Vec<u8>>,
        /// The start key of boundary. All keys in [begin, inf) are scanned if
        /// not specified.
        end: Option<Vec<u8>>,
    },
}

/// The range request.
#[derive(Debug, Clone)]
pub struct RangeRequest {
    /// The table to scan.
    pub table_id: u64,
    /// The start version to scan, if this field is set, the txn start version
    /// will be ignored.
    pub version: Option<u64>,
    /// The range to scan.
    pub range: Range,
    /// The maximum number of keys to return in each underlying scan request.
    /// A range stream continues requesting subsequent batches until the range
    /// is exhausted. Zero means no per-request limit.
    pub limit: u64,
    /// The maximum number of keys to return across the entire range stream.
    /// Zero means no total limit.
    pub total_limit: u64,
    /// The total bytes of key-value pairs to limit.
    pub limit_bytes: u64,
    /// The max number of buffered requests. This is an internal option, do NOT
    /// change it if you don't known what it means.
    ///
    /// Default: 1
    pub buffered_requests: usize,
}

pub struct RangeStream {
    _fetch_handle: JoinHandle<()>,

    receiver: mpsc::Receiver<crate::Result<Vec<ValueSet>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScannerState {
    Normal,
    Finished,
    Cancelled,
}

struct RangeScanner {
    client: SekasClient,
    sender: mpsc::Sender<crate::Result<Vec<ValueSet>>>,

    /// The state of this scanner.
    state: ScannerState,

    /// The target table to request.
    table_id: u64,
    /// The target version to request.
    version: u64,
    /// The maximum number of keys to return in each scan request.
    limit: u64,
    /// The number of keys that may still be returned by this range stream.
    /// `None` means the stream has no total key limit.
    remaining_total: Option<u64>,
    /// The num of bytes to limit.
    limit_bytes: u64,

    /// The current cursor to scan.
    cursor_key: Vec<u8>,
    /// The end key to scan.
    end_key: Option<Vec<u8>>,
    /// The num scanned batch.
    num_scanned: usize,
}

impl Range {
    pub fn all() -> Self {
        Range::Range { begin: None, end: None }
    }
}

impl Default for RangeRequest {
    fn default() -> Self {
        RangeRequest {
            table_id: 0,
            version: None,
            range: Range::all(),
            limit: 0,
            total_limit: 0,
            limit_bytes: 0,
            buffered_requests: 1,
        }
    }
}

impl futures::Stream for RangeStream {
    type Item = crate::Result<Vec<ValueSet>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().receiver.poll_recv(cx)
    }
}

impl RangeStream {
    pub fn init(
        client: SekasClient,
        request: RangeRequest,
        deadline: Option<Instant>,
    ) -> RangeStream {
        let (sender, receiver) = mpsc::channel(request.buffered_requests);
        let input = match &request.range {
            Range::Prefix(prefix) => prefix.len(),
            Range::Range { begin, end } => {
                begin.as_ref().map_or(0, Vec::len) + end.as_ref().map_or(0, Vec::len)
            }
        };
        let timer = DatabaseOperation::range.record_request(input);
        let (cursor_key, end_key) = extract_request_range(request.range);
        let scanner = RangeScanner {
            client,
            sender,
            state: ScannerState::Normal,
            table_id: request.table_id,
            version: request.version.unwrap_or(TXN_MAX_VERSION),
            limit: request.limit,
            remaining_total: (request.total_limit != 0).then_some(request.total_limit),
            limit_bytes: request.limit_bytes,
            cursor_key,
            end_key,
            num_scanned: 0,
        };

        // Spawn a task to fetch value set in background.
        let span = Span::enter_with_local_parent(span_name::CLIENT_RANGE_SCAN);
        let fetch_handle = sekas_runtime::spawn(async move {
            let _timer = timer;
            let mut scanner = scanner;
            scanner.scan(deadline).in_span(span).await;
        });
        RangeStream { _fetch_handle: fetch_handle, receiver }
    }
}

impl RangeScanner {
    async fn scan(&mut self, deadline: Option<Instant>) {
        if let Err(err) = self.scan_inner(deadline).await {
            let _ = self.sender.send(Err(err)).await;
        }
    }

    async fn scan_inner(&mut self, deadline: Option<Instant>) -> crate::Result<()> {
        let mut retry_state = RetryState::with_deadline_opt(deadline);
        while self.state == ScannerState::Normal {
            let router = self.client.router();
            let route = router
                .locate_key(self.table_id, &self.cursor_key, deadline)
                .in_trace(span_name::CLIENT_ROUTER_FIND_SHARD)
                .await?;
            let mut group_client = GroupClient::routed(&route.group, self.client.clone());
            if let Err(err) = self.scan_shard(&mut group_client, &route.shard, &retry_state).await {
                retry_state.retry_routed(self.client.router(), err).await?;
                continue;
            }

            retry_state.reset_wait_interval();
            let Some(shard_range) = &route.shard.range else {
                return Err(crate::Error::Internal(
                    format!("shard range is required, shard={:?}", route.shard).into(),
                ));
            };
            if is_entire_range_scanned(self.end_key.as_deref(), &shard_range.end) {
                self.state = ScannerState::Finished;
            } else {
                // This shard has been scanned, skip to next shard.
                self.cursor_key.clone_from(&shard_range.end);
            }
        }
        Ok(())
    }

    async fn scan_shard(
        &mut self,
        group_client: &mut GroupClient,
        shard_desc: &ShardDesc,
        retry_state: &RetryState,
    ) -> crate::Result<()> {
        loop {
            if self.remaining_total == Some(0) {
                self.state = ScannerState::Finished;
                return Ok(());
            }

            let begin_key = self.cursor_key.clone();
            let req = ShardScanRequest {
                shard_id: shard_desc.id,
                start_version: self.version,
                limit: request_limit(self.limit, self.remaining_total),
                limit_bytes: self.limit_bytes,
                start_key: Some(begin_key),
                end_key: self.end_key.clone(),
                exclude_end_key: true,
                ..Default::default()
            };
            group_client.set_timeout_opt(retry_state.timeout());
            let scan_resp = match group_client
                .request(&Request::Scan(req))
                .in_trace(span_name::CLIENT_GROUP_REQUEST_SCAN)
                .await?
            {
                Response::Scan(resp) => resp,
                e => {
                    return Err(crate::Error::Internal(
                        format!("Response::Scan is required, but got {e:?}").into(),
                    ));
                }
            };
            let mut data = scan_resp.data;
            if let Some(remaining) = self.remaining_total {
                data.truncate(usize::try_from(remaining).unwrap_or(usize::MAX));
                self.remaining_total = Some(remaining.saturating_sub(data.len() as u64));
            }
            if let Some(last_value) = data.last() {
                self.cursor_key = lexical_next_boundary(&last_value.user_key);
            }
            let bytes = scan_payload_len(&data);
            if self.sender.send(Ok(data)).await.is_err() {
                self.state = ScannerState::Cancelled;
                return Ok(());
            }
            DatabaseOperation::range.record_response(bytes);

            self.num_scanned += 1;
            if self.remaining_total == Some(0) {
                self.state = ScannerState::Finished;
                return Ok(());
            }
            if !scan_resp.has_more {
                // This shard are scanned.
                return Ok(());
            }
        }
    }
}

fn request_limit(batch_limit: u64, remaining_total: Option<u64>) -> u64 {
    match (batch_limit, remaining_total) {
        (0, Some(remaining)) => remaining,
        (limit, Some(remaining)) => limit.min(remaining),
        (limit, None) => limit,
    }
}

fn extract_request_range(range: Range) -> (Vec<u8>, Option<Vec<u8>>) {
    match range {
        Range::Prefix(prefix) => {
            let end = lexical_next_boundary(&prefix);
            (prefix, Some(end))
        }
        Range::Range { begin, end } => (begin.unwrap_or_default(), end),
    }
}

fn is_entire_range_scanned(scan_end: Option<&[u8]>, shard_end: &[u8]) -> bool {
    if let Some(range_end) = scan_end {
        range_end <= shard_end || shard_end.is_empty()
    } else {
        shard_end.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_entire_range_scanned_basic() {
        assert!(is_entire_range_scanned(Some(b"test"), b"test"));
        assert!(is_entire_range_scanned(Some(b"test"), &[]));
        assert!(is_entire_range_scanned(None, &[]));
        assert!(!is_entire_range_scanned(None, b"test"));
        assert!(!is_entire_range_scanned(Some(b"test"), b"tes"));
    }

    #[test]
    fn request_limit_combines_batch_and_total_limits() {
        assert_eq!(request_limit(0, None), 0);
        assert_eq!(request_limit(10, None), 10);
        assert_eq!(request_limit(0, Some(25)), 25);
        assert_eq!(request_limit(10, Some(25)), 10);
        assert_eq!(request_limit(10, Some(4)), 4);
    }

    #[test]
    fn extract_request_range_basic() {
        struct TestCase {
            range: Range,
            start: Vec<u8>,
            end: Option<Vec<u8>>,
        }
        let cases = vec![
            TestCase {
                range: Range::Prefix(b"aa".to_vec()),
                start: b"aa".to_vec(),
                end: Some(b"ab".to_vec()),
            },
            TestCase {
                range: Range::Prefix(b"a\xFF".to_vec()),
                start: b"a\xFF".to_vec(),
                end: Some(b"b".to_vec()),
            },
            TestCase {
                range: Range::Range { begin: None, end: Some(b"b".to_vec()) },
                start: b"".to_vec(),
                end: Some(b"b".to_vec()),
            },
            TestCase {
                range: Range::Range { begin: Some(b"a".to_vec()), end: None },
                start: b"a".to_vec(),
                end: None,
            },
        ];
        for TestCase { range, start, end } in cases {
            let (start_key, end_key) = extract_request_range(range);
            assert_eq!(start_key, start);
            assert_eq!(end_key, end);
        }
    }
}
