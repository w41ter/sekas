// Copyright 2026-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;

use super::{BalanceDecision, BalanceObservation, BalanceThresholds};
use crate::BalanceDimension;

const EPSILON: f64 = 1e-9;

pub(super) struct Axis {
    pub kind: BalanceDimension,
    loads: HashMap<u64, f64>,
    // Coverage for status. Candidate effects use the loads of the affected placements.
    complete: bool,
    thresholds: BalanceThresholds,
    observed: Option<BalanceObservation>,
    tolerance: (f64, f64),
    copy_peaks: HashMap<u64, f64>,
    deadline: Option<f64>,
    weights: Option<HashMap<u64, f64>>,
    count_targets: HashMap<u64, (f64, f64)>,
    soft_balance: bool,
}

impl Axis {
    pub fn new(
        kind: BalanceDimension,
        loads: HashMap<u64, f64>,
        complete: bool,
        min_tolerance: f64,
        relative_tolerance: f64,
        deadline: Option<f64>,
    ) -> Self {
        let thresholds = Self::limits(&loads, None, min_tolerance, relative_tolerance);
        let mut axis = Self {
            kind,
            complete,
            thresholds,
            loads,
            observed: None,
            tolerance: (min_tolerance, relative_tolerance),
            copy_peaks: HashMap::new(),
            deadline,
            weights: None,
            count_targets: HashMap::new(),
            soft_balance: !matches!(
                kind,
                BalanceDimension::LeaderCount
                    | BalanceDimension::ReplicaCount
                    | BalanceDimension::ShardCount
            ),
        };
        axis.observed = axis.observe();
        axis
    }

    fn limits(
        loads: &HashMap<u64, f64>,
        weights: Option<&HashMap<u64, f64>>,
        floor: f64,
        relative: f64,
    ) -> BalanceThresholds {
        let mut ids: Vec<_> = loads.keys().copied().collect();
        ids.sort_unstable();
        let capacity =
            weights.map_or(ids.len() as f64, |weights| ids.iter().map(|id| weights[id]).sum());
        let total: f64 = ids.iter().map(|id| loads[id] * weights.map_or(1., |w| w[id])).sum();
        let mean = if capacity > 0. { total / capacity } else { 0. };
        let (min, max) = loads
            .values()
            .fold((f64::INFINITY, 0_f64), |(min, max), &value| (min.min(value), max.max(value)));
        let min = if loads.is_empty() { 0. } else { min };
        BalanceThresholds::new(min, mean, max, floor.max(mean * relative))
    }

    pub fn with_pending(mut self, pending: &Change) -> Self {
        if pending.deltas.is_empty()
            && pending.unknown_sources.is_empty()
            && pending.unknown_receivers.is_empty()
        {
            return self;
        }
        for id in pending.unknown_sources.iter().chain(&pending.unknown_receivers) {
            self.loads.remove(id);
            self.complete = false;
        }
        for delta in &pending.deltas {
            if let Some(load) = self.loads.get_mut(&delta.id) {
                let weight = self.weights.as_ref().map_or(1., |weights| weights[&delta.id]);
                if self.deadline.is_some() || self.weights.is_some() {
                    // Reserve incoming load before assuming any source has released it.
                    self.copy_peaks.entry(delta.id).or_insert(*load + delta.incoming / weight);
                }
                *load = (*load + delta.steady / weight).max(0.);
            }
        }
        let (floor, relative) = self.tolerance;
        self.thresholds = Self::limits(&self.loads, self.weights.as_ref(), floor, relative);
        self
    }

    pub fn with_observation(mut self, observed: Option<BalanceObservation>) -> Self {
        self.observed = observed;
        self
    }

    pub fn with_soft_balance(mut self, enabled: bool) -> Self {
        self.soft_balance = enabled;
        self
    }

    pub fn with_weighted_counts(mut self, pending: &Change, weights: HashMap<u64, f64>) -> Self {
        self.set_count_targets(&weights);
        let observed = self.observe();
        let mut projected = self.with_pending(pending);
        if pending.changes_steady_load() {
            projected.set_count_targets(&weights);
        }
        projected.with_observation(observed)
    }

    fn set_count_targets(&mut self, weights: &HashMap<u64, f64>) {
        let weights = weights.iter().filter(|(id, _)| self.loads.contains_key(id));
        let total: f64 = self.loads.values().sum();
        let capacity: f64 = weights.clone().map(|(_, weight)| weight).sum();
        self.count_targets = weights
            .filter(|_| capacity > 0.)
            .map(|(&id, weight)| {
                let target = total * (weight / capacity);
                (id, (target.floor(), target.ceil()))
            })
            .collect();
    }

    pub fn requests(
        kind: BalanceDimension,
        totals: HashMap<u64, f64>,
        weights: HashMap<u64, f64>,
        complete: bool,
    ) -> Self {
        let loads: HashMap<_, _> =
            totals.into_iter().map(|(id, load)| (id, load / weights[&id])).collect();
        let tolerance = (1., 0.1);
        let thresholds = Self::limits(&loads, Some(&weights), tolerance.0, tolerance.1);
        let mut axis = Self {
            kind,
            complete,
            thresholds,
            observed: None,
            tolerance,
            copy_peaks: HashMap::new(),
            loads,
            deadline: None,
            weights: Some(weights),
            count_targets: HashMap::new(),
            soft_balance: true,
        };
        axis.observed = axis.observe();
        axis
    }

    pub fn may_donate(&self, id: u64) -> bool {
        self.drives_placement()
            && self.loads.get(&id).is_some_and(|&load| {
                load > self.bounds(id).1 || self.deadline.is_some_and(|limit| load > limit)
            })
    }

    pub fn admits_increase(&self, id: u64, change: &Change) -> bool {
        if change.unknown_receivers.contains(&id) {
            return false;
        }
        let incoming = change
            .deltas
            .iter()
            .find(|delta| delta.id == id)
            .map_or(0., |delta| delta.incoming.max(delta.steady));
        incoming <= EPSILON
            || self.loads.get(&id).is_some_and(|before| {
                let weight = self.weights.as_ref().map_or(1., |weights| weights[&id]);
                let peak = self.copy_peaks.get(&id).copied().unwrap_or(*before).max(*before);
                peak + incoming / weight <= self.bounds(id).1 + EPSILON
            })
    }

    pub fn deadline(&self) -> Option<f64> {
        self.deadline
    }

    pub fn over_deadline(&self, id: u64) -> bool {
        self.deadline.zip(self.loads.get(&id)).is_some_and(|(limit, &load)| load > limit)
    }

    pub fn copy_headroom(&self, id: u64) -> Option<f64> {
        let limit = self.deadline?;
        let &before = self.loads.get(&id)?;
        Some(self.copy_headroom_at(id, before, limit))
    }

    fn copy_headroom_at(&self, id: u64, before: f64, limit: f64) -> f64 {
        let peak = self.copy_peaks.get(&id).copied().unwrap_or(before);
        if peak.is_finite() { (limit - peak).max(0.) } else { 0. }
    }

    pub fn has_undersupplied_node(&self) -> bool {
        self.loads.values().any(|&load| load < self.thresholds.low)
    }

    pub fn has_imbalance(&self) -> bool {
        self.loads.iter().any(|(&id, &load)| {
            let (low, high) = self.bounds(id);
            load < low || load > high
        })
    }

    pub fn drives_placement(&self) -> bool {
        self.deadline.is_some() || self.soft_balance
    }

    pub fn has_balance_work(&self) -> bool {
        self.soft_balance && self.has_imbalance() || self.exceeds_deadline()
    }

    fn exceeds_deadline(&self) -> bool {
        self.deadline.is_some_and(|limit| self.loads.values().any(|&load| load - limit > EPSILON))
    }

    pub fn is_balanced(&self) -> bool {
        self.complete && self.drives_placement() && !self.has_balance_work()
    }

    pub fn score(&self, effect: &Effect) -> Option<Score> {
        let score = effect.score()?;
        (self.soft_balance || score.relief > EPSILON).then_some(score)
    }

    pub fn report(&self, result: &str) -> BalanceDecision {
        if self.complete {
            BalanceDecision::NoAction(result.to_owned())
        } else if self.has_comparable_loads() {
            BalanceDecision::NoAction(format!("{result}. Evaluated placements with load estimates"))
        } else {
            BalanceDecision::Deferred("missing load estimates for comparing placements".into())
        }
    }

    pub fn observation(&self) -> Option<BalanceObservation> {
        self.observed
    }

    fn observe(&self) -> Option<BalanceObservation> {
        self.complete.then(|| BalanceObservation {
            thresholds: self.thresholds,
            common_limits: self.common_limits(),
            deadline: self.deadline,
            balanced: (!self.loads.is_empty())
                .then(|| !self.has_imbalance() && !self.exceeds_deadline()),
        })
    }

    fn common_limits(&self) -> Option<(f64, f64)> {
        let mut targets = self.count_targets.values().copied();
        match targets.next() {
            Some(limits) => targets.all(|target| target == limits).then_some(limits),
            None => Some((self.thresholds.low, self.thresholds.high)),
        }
    }

    pub fn is_complete(&self) -> bool {
        self.complete
    }

    pub fn has_comparable_loads(&self) -> bool {
        self.loads.len() >= 2
    }

    pub fn relative_gain(&self, effect: &Effect) -> f64 {
        if !effect.known {
            return 0.;
        }
        let scale = self.thresholds.avg.max(1.);
        if self.weights.is_some() {
            effect.improvement / scale.powi(2)
        } else {
            effect.improvement / scale
        }
    }

    fn bounds(&self, id: u64) -> (f64, f64) {
        self.count_targets.get(&id).copied().unwrap_or((self.thresholds.low, self.thresholds.high))
    }

    fn penalty(&self, id: u64, value: f64, weight: Option<f64>) -> f64 {
        let (low, high) = self.bounds(id);
        let deviation = (value - high).max(0.) + (low - value).max(0.);
        weight.map_or(deviation, |weight| weight * deviation.powi(2))
    }

    pub fn effect(&self, change: &Change) -> Option<Effect> {
        self.effect_with_stability(change, true)
    }

    pub fn effect_relaxed(&self, change: &Change) -> Option<Effect> {
        self.effect_with_stability(change, false)
    }

    fn effect_with_stability(&self, change: &Change, strict: bool) -> Option<Effect> {
        let mut effect = Effect {
            known: change.unknown_sources.is_empty() && change.unknown_receivers.is_empty(),
            preserves_balance: true,
            ..Default::default()
        };
        if self.deadline.is_some() && !change.unknown_receivers.is_empty() {
            return None;
        }
        let mut stable = true;
        for delta in &change.deltas {
            let Some(&before) = self.loads.get(&delta.id) else {
                effect.known = false;
                if self.deadline.is_some() && (delta.steady > 0. || delta.incoming > 0.) {
                    return None;
                }
                continue;
            };
            let weight = self.weights.as_ref().map(|weights| weights[&delta.id]);
            let steady = delta.steady / weight.unwrap_or(1.);
            let incoming = delta.incoming / weight.unwrap_or(1.);
            let after = (before + steady).max(0.);
            if let Some(limit) = self.deadline {
                // Incoming copies can use resources before their old copies are
                // removed, including when both groups share a replica node.
                let added = incoming.max(steady).max(0.);
                if added > EPSILON
                    && added > self.copy_headroom_at(delta.id, before, limit) + EPSILON
                {
                    return None;
                }
                effect.relief += (before - limit).max(0.) - (after - limit).max(0.);
            }
            let before_penalty = self.penalty(delta.id, before, weight);
            let after_penalty = self.penalty(delta.id, after, weight);
            let improvement = before_penalty - after_penalty;
            effect.improvement += improvement;
            effect.previous_penalty += before_penalty;
            effect.preserves_balance &= improvement >= -EPSILON;
            let (low, high) = self.bounds(delta.id);
            if self.weights.is_some() && strict {
                // A request placement must land in a stable post-state: nodes
                // in the band stay in it, and overloaded or underloaded nodes
                // move toward the band without overshooting.
                let stays_stable = if before > high + EPSILON {
                    after >= low - EPSILON && after_penalty <= before_penalty + EPSILON
                } else if before < low - EPSILON {
                    after <= high + EPSILON && after_penalty <= before_penalty + EPSILON
                } else {
                    after >= low - EPSILON && after <= high + EPSILON
                };
                stable &= stays_stable;
                let peak = self.copy_peaks.get(&delta.id).copied().unwrap_or(before).max(before);
                let received = delta.incoming.max(delta.steady).max(0.) / weight.unwrap_or(1.);
                if received > EPSILON && peak + received > high + EPSILON {
                    stable = false;
                }
            }
            effect.donates |= delta.steady < 0. && before > high + EPSILON;
            effect.receives_below_low |= delta.steady > 0. && before <= low;
        }
        if self.weights.is_some() {
            effect.preserves_balance = effect.improvement >= -EPSILON && stable;
            effect.donates |= effect.receives_below_low;
            // Ignore improvements smaller than the noise of a single action.
            if effect.improvement < 0.01 * effect.previous_penalty {
                effect.donates = false;
            }
        }
        Some(effect)
    }
}

#[derive(Default)]
pub(super) struct Effect {
    relief: f64,
    improvement: f64,
    donates: bool,
    receives_below_low: bool,
    known: bool,
    preserves_balance: bool,
    previous_penalty: f64,
}

impl Effect {
    pub fn score(&self) -> Option<Score> {
        (self.known && (self.relief > EPSILON || self.donates && self.improvement > EPSILON))
            .then_some(Score {
                relief: self.relief,
                gain: self.improvement,
                receives_below_low: self.receives_below_low,
            })
    }

    pub fn preserves_balance(&self) -> bool {
        self.known && self.preserves_balance
    }
}

#[derive(Clone, Copy)]
pub(super) struct Score {
    pub relief: f64,
    pub gain: f64,
    pub receives_below_low: bool,
}

#[derive(Default)]
pub(super) struct Change {
    deltas: Vec<Delta>,
    unknown_sources: Vec<u64>,
    unknown_receivers: Vec<u64>,
}

struct Delta {
    id: u64,
    steady: f64,
    incoming: f64,
}

impl Change {
    pub fn steady_delta(&self, id: u64) -> f64 {
        self.deltas.iter().find(|delta| delta.id == id).map_or(0., |delta| delta.steady)
    }

    pub fn completed_load(&self, id: u64, before: f64) -> Option<f64> {
        (!self.unknown_sources.contains(&id) && !self.unknown_receivers.contains(&id))
            .then(|| (before + self.steady_delta(id)).max(0.))
    }

    pub fn changes_steady_load(&self) -> bool {
        !self.unknown_sources.is_empty()
            || !self.unknown_receivers.is_empty()
            || self.deltas.iter().any(|delta| delta.steady != 0.)
    }

    pub fn include_pending(&mut self, change: Change) {
        self.unknown_sources.extend(change.unknown_sources);
        self.unknown_receivers.extend(change.unknown_receivers);
        for delta in change.deltas {
            self.add(delta.id, delta.steady, delta.incoming.max(delta.steady).max(0.));
        }
    }

    pub fn mark_unknown_source(&mut self, id: u64) {
        self.unknown_sources.push(id);
    }

    pub fn mark_unknown_receiver(&mut self, id: u64) {
        self.unknown_receivers.push(id);
    }

    pub fn add(&mut self, id: u64, steady: f64, incoming: f64) {
        if steady == 0. && incoming == 0. {
            return;
        }
        if let Some(delta) = self.deltas.iter_mut().find(|delta| delta.id == id) {
            delta.steady += steady;
            delta.incoming += incoming;
        } else {
            self.deltas.push(Delta { id, steady, incoming });
        }
    }

    pub fn transfer(&mut self, source: u64, target: u64, amount: Option<f64>) {
        self.transfer_between(Some(source), Some(target), amount);
    }

    pub fn transfer_between(
        &mut self,
        source: Option<u64>,
        target: Option<u64>,
        amount: Option<f64>,
    ) {
        if source == target {
            return;
        }
        match amount {
            Some(amount) => {
                if let Some(source) = source {
                    self.add(source, -amount, 0.);
                }
                if let Some(target) = target {
                    self.add(target, amount, 0.);
                }
            }
            None => {
                self.unknown_sources.extend(source);
                self.unknown_receivers.extend(target);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_resource_relief_cannot_pay_for_an_earlier_incoming_copy() {
        let mut outgoing = Change::default();
        outgoing.transfer(1, 2, Some(20.));
        let mut pending = Change::default();
        pending.include_pending(outgoing);
        pending.mark_unknown_receiver(3);
        let disk = Axis::new(
            BalanceDimension::Disk,
            [(1, 85.), (2, 50.), (3, 50.), (4, 50.)].into(),
            true,
            5.,
            0.,
            Some(90.),
        )
        .with_pending(&pending);
        let observed = disk.observation().unwrap();
        assert_eq!(observed.thresholds.max, 85.);
        assert_eq!(observed.thresholds.min, 50.);
        assert_eq!(observed.balanced, Some(false));
        assert_eq!(disk.loads[&1], 65.);

        let mut candidate = Change::default();
        candidate.transfer(4, 1, Some(6.));
        assert!(disk.effect(&candidate).is_none());
        let mut candidate = Change::default();
        candidate.transfer(4, 3, Some(1.));
        assert!(disk.effect(&candidate).is_none());
        let mut candidate = Change::default();
        candidate.transfer(4, 2, Some(20.));
        assert!(disk.effect(&candidate).is_some());
    }

    #[test]
    fn balance_observation_uses_observed_weighted_count_targets() {
        let mut pending = Change::default();
        pending.transfer(2, 1, Some(1.));
        let leaders = Axis::new(
            BalanceDimension::LeaderCount,
            [(1, 1.), (2, 3.)].into(),
            true,
            0.5,
            0.,
            None,
        )
        .with_weighted_counts(&pending, [(1, 1.), (2, 3.)].into());
        let observed = leaders.observation().unwrap();
        assert!(observed.common_limits.is_none());
        assert_eq!(observed.balanced, Some(true));
        assert_eq!((observed.thresholds.min, observed.thresholds.max), (1., 3.));
        assert!(leaders.has_imbalance());

        let evenly_weighted =
            Axis::new(BalanceDimension::ShardCount, [(1, 2.), (2, 3.)].into(), true, 0.5, 0., None)
                .with_weighted_counts(&Change::default(), [(1, 1.), (2, 1.)].into());
        assert_eq!(evenly_weighted.observation().unwrap().common_limits, Some((2., 3.)));
    }

    #[test]
    fn checks_deadline_at_copy_peak_and_allows_repair() {
        let disk =
            Axis::new(BalanceDimension::Disk, [(1, 95.), (2, 84.)].into(), true, 5., 0., Some(90.));
        let mut movement = Change::default();
        movement.transfer(1, 2, Some(5.));
        assert_eq!(disk.effect(&movement).unwrap().score().unwrap().relief, 5.);
        movement.add(2, 0., 7.);
        assert!(disk.effect(&movement).is_none());

        let mut overlapping_copy = Change::default();
        overlapping_copy.add(1, 0., 1.);
        assert!(disk.effect(&overlapping_copy).is_none());
    }

    #[test]
    fn deadband_blocks_churn_and_loss_of_higher_priority_balance() {
        let axis = Axis::new(
            BalanceDimension::ReadUnits,
            [(1, 100.), (2, 110.)].into(),
            true,
            1.,
            0.1,
            None,
        );
        let mut small = Change::default();
        small.transfer(2, 1, Some(3.));
        let effect = axis.effect(&small).unwrap();
        assert!(effect.score().is_none());
        assert!(effect.preserves_balance());

        let mut large = Change::default();
        large.transfer(1, 2, Some(20.));
        assert!(!axis.effect(&large).unwrap().preserves_balance());
    }
}
