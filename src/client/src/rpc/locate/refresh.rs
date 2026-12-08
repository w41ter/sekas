// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::future::Future;
use std::time::Instant;

use prost::Message;
use sekas_api::server::v1::locate_query::Target;
use sekas_api::server::v1::locate_result::Result as Outcome;
use sekas_api::server::v1::*;

use crate::{Error, Result, RetryState};

const BATCH_SIZE: usize = 8;
const MAX_PENDING_HOLES: usize = 64;

/// Refill uncovered intervals after the foreground page has been installed.
pub(super) async fn refresh_range<F>(
    mut query: LocateQuery,
    deadline: Instant,
    mut locate: impl FnMut(LocateRequest, Instant) -> F,
    mut install: impl FnMut(&LocateRequest, &LocateResponse) -> Result<()>,
    mut missing: impl FnMut(&LocateQuery, usize) -> Vec<LocateRange>,
) -> Result<()>
where
    F: Future<Output = Result<LocateResponse>>,
{
    let Some(Target::Range(range)) = &mut query.target else {
        return Err(Error::InvalidArgument("range refresh requires a range".into()));
    };
    // A focus belongs to the foreground operation. Background pages advance
    // from the start of each hole.
    range.focus_key = None;
    let whole_range = query.clone();
    let mut retry = RetryState::with_deadline(deadline);
    let mut pending = VecDeque::from(missing(&query, MAX_PENDING_HOLES));
    let mut stalled = VecDeque::new();
    let mut batch_size = BATCH_SIZE;
    if pending.is_empty() {
        return Ok(());
    }
    loop {
        if pending.is_empty() && stalled.is_empty() {
            // A newer group epoch may have invalidated an earlier page.
            pending.extend(missing(&whole_range, MAX_PENDING_HOLES));
            if pending.is_empty() {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(Error::DeadlineExceeded("Locate range refresh deadline".into()));
        }
        if pending.is_empty() {
            retry.force_retry().await?;
            std::mem::swap(&mut pending, &mut stalled);
        }
        let mut request = LocateRequest::default();
        let mut bytes = 0;
        while request.queries.len() < batch_size {
            let Some(range) = pending.pop_front() else { break };
            query.target = Some(Target::Range(range));
            // Recheck at dispatch. The cache may have been filled by another
            // lookup while the hole was queued.
            let Some(range) = missing(&query, 1).pop() else { continue };
            let item = LocateQuery { target: Some(Target::Range(range)), ..query.clone() };
            let size = item.encoded_len() + 8;
            if size > sekas_api::MAX_RPC_MESSAGE_SIZE {
                return Err(Error::ResourceExhausted("Locate range size".into()));
            }
            if !request.queries.is_empty() && bytes + size > super::BATCH_BYTES {
                let Some(Target::Range(range)) = item.target else { unreachable!() };
                pending.push_front(range);
                break;
            }
            bytes += size;
            request.queries.push(item);
        }
        if request.queries.is_empty() {
            continue;
        }

        let response = match locate(request.clone(), deadline).await {
            Ok(response) => response,
            Err(Error::ResourceExhausted(_)) => {
                // Admission or batch work can reject a request. Reduce the
                // next batch and leave its earlier holes at the head.
                batch_size = (request.queries.len() / 2).max(1);
                for item in request.queries.into_iter().rev() {
                    let Some(Target::Range(range)) = item.target else { unreachable!() };
                    pending.push_front(range);
                }
                retry.force_retry().await?;
                continue;
            }
            Err(error) => return Err(error),
        };
        validate_response(&request, &response)?;
        install(&request, &response)?;
        let mut progress = false;
        for (i, item) in request.queries.iter().enumerate() {
            let Some(Target::Range(previous)) = &item.target else { unreachable!() };
            let reserved = request.queries.len() - i - 1;
            let holes = missing(item, MAX_PENDING_HOLES - pending.len() - stalled.len() - reserved);
            if holes.as_slice() == std::slice::from_ref(previous) {
                stalled.extend(holes);
            } else {
                progress = true;
                pending.extend(holes);
            }
        }
        if progress {
            retry.reset_wait_interval();
        }
    }
}

fn validate_response(request: &LocateRequest, response: &LocateResponse) -> Result<()> {
    if response.results.len() != request.queries.len() {
        return Err(Error::Internal("Locate response item count mismatch".into()));
    }
    for (item, result) in request.queries.iter().zip(&response.results) {
        match result.result.as_ref() {
            Some(Outcome::Range(_)) => {}
            Some(Outcome::Miss(miss)) if *miss == LocateMiss::TableNotFound as i32 => {
                return Err(Error::NotFound(format!("table {}", item.table_id)));
            }
            Some(Outcome::Miss(miss)) if *miss == LocateMiss::ResponseTooLarge as i32 => {
                return Err(Error::ResourceExhausted("Locate route size".into()));
            }
            Some(Outcome::Miss(miss))
                if *miss == LocateMiss::Limit as i32
                    || *miss == LocateMiss::RouteNotReady as i32 => {}
            _ => return Err(Error::Internal("invalid Locate range response".into())),
        }
    }
    Ok(())
}

/// Subtract usable, start-ordered shard ranges. If the hole limit is reached,
/// retain the rest of the requested span as one pending item.
pub(super) fn uncovered_ranges<'a>(
    wanted: &LocateRange,
    covered: impl IntoIterator<Item = &'a RangePartition>,
    limit: usize,
) -> Vec<LocateRange> {
    debug_assert!(limit > 0);
    let mut holes: Vec<LocateRange> = Vec::new();
    let mut cursor = wanted.start.as_slice();
    let end = wanted.end.as_deref();
    for range in covered {
        if end.is_some_and(|end| cursor >= end || range.start.as_slice() >= end) {
            break;
        }
        if !range.end.is_empty() && range.end.as_slice() <= cursor {
            continue;
        }
        if range.start.as_slice() > cursor {
            if holes.len() == limit {
                holes.last_mut().unwrap().end = wanted.end.clone();
                return holes;
            }
            holes.push(hole(wanted, cursor, Some(&range.start)));
        }
        if range.end.is_empty() {
            return holes;
        }
        cursor = &range.end;
    }
    if end.is_none_or(|end| cursor < end) {
        if holes.len() == limit {
            holes.last_mut().unwrap().end = wanted.end.clone();
        } else {
            holes.push(hole(wanted, cursor, end));
        }
    }
    holes
}

fn hole(wanted: &LocateRange, start: &[u8], end: Option<&[u8]>) -> LocateRange {
    LocateRange {
        start: start.to_vec(),
        end: end.map(<[u8]>::to_vec),
        max_routes: wanted.max_routes,
        focus_key: None,
    }
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::sync::Mutex;
    use std::time::Duration;

    use sekas_runtime::ExecutorOwner;

    use super::*;

    fn span(start: u8, end: u8) -> RangePartition {
        RangePartition { start: vec![start], end: vec![end] }
    }

    #[test]
    fn refresh_batches_holes_between_cached_samples() {
        let covered = Mutex::new(vec![span(b'a', b'e'), span(b'h', b'j'), span(b'p', b'r')]);
        let query = LocateQuery {
            table_id: 1,
            target: Some(Target::Range(LocateRange {
                start: b"a".to_vec(),
                end: Some(b"z".to_vec()),
                focus_key: Some(b"x".to_vec()),
                ..Default::default()
            })),
            refresh_after: None,
        };
        let mut calls = Vec::new();
        let runtime = ExecutorOwner::new(1);
        runtime
            .executor()
            .block_on(refresh_range(
                query,
                Instant::now() + Duration::from_secs(1),
                |request, _| {
                    let mut ranges = Vec::new();
                    let results = request
                        .queries
                        .into_iter()
                        .map(|query| {
                            let Some(Target::Range(range)) = query.target else {
                                panic!("expected a range")
                            };
                            assert!(range.focus_key.is_none());
                            let end = range.end.unwrap();
                            ranges.push((range.start.clone(), end.clone()));
                            let route = LocatedShard {
                                shard: Some(ShardDesc::with_range(1, 1, range.start, end)),
                                group_id: 1,
                            };
                            LocateResult {
                                result: Some(Outcome::Range(LocateRangePage {
                                    prefix: vec![route],
                                    ..Default::default()
                                })),
                            }
                        })
                        .collect();
                    calls.push(ranges);
                    ready(Ok(LocateResponse { results, ..Default::default() }))
                },
                |_, reply| {
                    let mut covered = covered.lock().unwrap();
                    for result in &reply.results {
                        let Some(Outcome::Range(page)) = &result.result else {
                            panic!("expected a page")
                        };
                        covered.extend(
                            page.prefix
                                .iter()
                                .map(|route| route.shard.as_ref().unwrap().range.clone().unwrap()),
                        );
                    }
                    covered.sort_unstable_by(|a, b| a.start.cmp(&b.start));
                    Ok(())
                },
                |query, limit| {
                    let Some(Target::Range(range)) = &query.target else {
                        panic!("expected a range")
                    };
                    uncovered_ranges(range, covered.lock().unwrap().iter(), limit)
                },
            ))
            .unwrap();
        assert_eq!(
            calls,
            [vec![
                (b"e".to_vec(), b"h".to_vec()),
                (b"j".to_vec(), b"p".to_vec()),
                (b"r".to_vec(), b"z".to_vec())
            ]]
        );
    }
}
