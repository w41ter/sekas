// Copyright 2026-present The Sekas Authors.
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

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::{Job, Queue, ReadKind, metrics};

const LOAD_WINDOW: Duration = Duration::from_millis(100);

pub(super) struct Scheduler {
    queues: [VecDeque<Job>; 2],
    workers: usize,
    short_workers: usize,
    window_start: Instant,
    short_submissions: [u64; ReadKind::COUNT],
    short_demand: Option<f64>,
    pub(super) sleeping: usize,
    pub(super) closed: bool,
}

impl Scheduler {
    pub(super) fn new(workers: usize, now: Instant) -> Self {
        Self {
            queues: Default::default(),
            workers,
            short_workers: workers.saturating_sub(1),
            window_start: now,
            short_submissions: Default::default(),
            short_demand: None,
            sleeping: 0,
            closed: false,
        }
    }

    pub(super) fn submit(
        &mut self,
        job: Job,
        now: Instant,
        estimates: &[AtomicU64; ReadKind::COUNT],
    ) {
        self.update_worker_split(now, estimates);
        let queue = job.kind.queue();
        if queue == Queue::Short {
            self.short_submissions[job.kind as usize] += 1;
        }
        self.enqueue(queue, job, now);
    }

    pub(super) fn requeue(&mut self, job: Job, now: Instant) {
        self.enqueue(Queue::Long, job, now);
    }

    fn enqueue(&mut self, queue: Queue, mut job: Job, now: Instant) {
        job.queued_at = now;
        metrics::for_kind(job.kind).queued[queue as usize].inc();
        self.queues[queue as usize].push_back(job);
    }

    pub(super) fn has_jobs(&self) -> bool {
        self.queues.iter().any(|queue| !queue.is_empty())
    }

    pub(super) fn take(
        &mut self,
        worker: usize,
        now: Instant,
        estimates: &[AtomicU64; ReadKind::COUNT],
    ) -> Option<Job> {
        self.update_worker_split(now, estimates);

        let mut queue = self.preferred_queue(worker);
        if self.queues[queue as usize].is_empty() {
            queue = queue.other();
        }
        let job = self.queues[queue as usize].pop_front()?;
        metrics::for_kind(job.kind).queued[queue as usize].dec();
        Some(job)
    }

    fn preferred_queue(&self, worker: usize) -> Queue {
        if self.workers == 1 {
            let short = self.queues[Queue::Short as usize].front();
            let long = self.queues[Queue::Long as usize].front();
            return if short.zip(long).is_some_and(|(short, long)| long.queued_at < short.queued_at)
            {
                Queue::Long
            } else {
                Queue::Short
            };
        }

        // Worker indices define the current split. Taking work from the other
        // queue leaves the worker's preference intact.
        if worker < self.short_workers { Queue::Short } else { Queue::Long }
    }

    fn update_worker_split(&mut self, now: Instant, estimates: &[AtomicU64; ReadKind::COUNT]) {
        if self.workers == 1 {
            return;
        }
        let elapsed = now.duration_since(self.window_start);
        if elapsed < LOAD_WINDOW {
            return;
        }
        self.window_start = now;
        let submissions = std::mem::take(&mut self.short_submissions);
        let mut estimated_work = 0;
        for (submitted, estimate) in submissions.into_iter().zip(estimates) {
            if submitted != 0 {
                let cost = estimate.load(Ordering::Relaxed);
                if cost == 0 {
                    // Keep the previous split while an arriving kind has no samples.
                    return;
                }
                estimated_work += u128::from(submitted) * u128::from(cost);
            }
        }

        // An empty startup window gives us no information about the short workload.
        if estimated_work == 0 && self.short_demand.is_none() {
            return;
        }
        let sample = estimated_work as f64 / elapsed.as_nanos() as f64;
        let demand = self.short_demand.map_or(sample, |previous| {
            // A quiet pool can go several windows without a scheduling event.
            let weight = 0.5_f64.powf(elapsed.as_secs_f64() / LOAD_WINDOW.as_secs_f64());
            previous * weight + sample * (1.0 - weight)
        });
        self.short_demand = Some(demand);
        self.short_workers = (demand.ceil() as usize).clamp(1, self.workers - 1);
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use super::*;

    fn submit_jobs(
        scheduler: &mut Scheduler,
        kind: ReadKind,
        count: usize,
        now: Instant,
        estimates: &[AtomicU64; ReadKind::COUNT],
    ) {
        for _ in 0..count {
            scheduler.submit(Job::new(kind, now, move || Poll::Ready(now)), now, estimates);
        }
    }

    #[test]
    fn workers_borrow_from_another_queue_and_keep_their_preference() {
        let now = Instant::now();
        let estimates = Default::default();
        let mut scheduler = Scheduler::new(4, now);
        for (kind, queue) in [(ReadKind::Get, Queue::Short), (ReadKind::Scan, Queue::Long)] {
            submit_jobs(&mut scheduler, kind, 4, now, &estimates);
            for worker in 0..4 {
                assert_eq!(scheduler.take(worker, now, &estimates).unwrap().kind.queue(), queue);
            }
        }

        submit_jobs(&mut scheduler, ReadKind::Get, 3, now, &estimates);
        submit_jobs(&mut scheduler, ReadKind::Scan, 1, now, &estimates);
        for worker in 0..3 {
            assert_eq!(scheduler.take(worker, now, &estimates).unwrap().kind.queue(), Queue::Short);
        }
        assert_eq!(scheduler.take(3, now, &estimates).unwrap().kind.queue(), Queue::Long);
    }

    #[test]
    fn worker_split_follows_admitted_short_work_after_each_window() {
        let now = Instant::now();
        let estimates: [AtomicU64; ReadKind::COUNT] = Default::default();
        estimates[ReadKind::Get as usize].store(1_000_000, Ordering::Relaxed);
        let mut scheduler = Scheduler::new(4, now);

        // 120 ms of short work over 100 ms needs two workers.
        submit_jobs(&mut scheduler, ReadKind::Get, 120, now, &estimates);
        submit_jobs(&mut scheduler, ReadKind::Scan, 4, now, &estimates);
        let before_update = now + LOAD_WINDOW - Duration::from_millis(1);
        assert_eq!(
            scheduler.take(2, before_update, &estimates).unwrap().kind.queue(),
            Queue::Short
        );

        let next_window = now + LOAD_WINDOW;
        assert_eq!(scheduler.take(1, next_window, &estimates).unwrap().kind.queue(), Queue::Short);
        assert_eq!(scheduler.take(2, next_window, &estimates).unwrap().kind.queue(), Queue::Long);

        // Even when short work exceeds the whole pool, Scan keeps one worker.
        submit_jobs(&mut scheduler, ReadKind::Get, 800, next_window, &estimates);
        let overloaded = next_window + LOAD_WINDOW;
        assert_eq!(scheduler.take(2, overloaded, &estimates).unwrap().kind.queue(), Queue::Short);
        assert_eq!(scheduler.take(3, overloaded, &estimates).unwrap().kind.queue(), Queue::Long);
    }

    #[test]
    fn single_worker_can_run_a_point_read_between_scan_slices() {
        let now = Instant::now();
        let estimates = Default::default();
        let mut scheduler = Scheduler::new(1, now);
        submit_jobs(&mut scheduler, ReadKind::Scan, 1, now, &estimates);
        let later = now + Duration::from_micros(1);
        submit_jobs(&mut scheduler, ReadKind::Get, 1, later, &estimates);

        let scan = scheduler.take(0, later, &estimates).unwrap();
        assert_eq!(scan.kind.queue(), Queue::Long);
        let resumed = later + Duration::from_micros(1);
        scheduler.requeue(scan, resumed);
        assert_eq!(scheduler.take(0, resumed, &estimates).unwrap().kind.queue(), Queue::Short);
        assert_eq!(scheduler.take(0, resumed, &estimates).unwrap().kind.queue(), Queue::Long);
    }
}
