use nanocode_durability_core::Intent;
use serde_json::value::RawValue;

pub const WAYPOINTS: u64 = 1_024;

pub(crate) type Ungated = Vec<((u64, u64), Intent<Box<RawValue>>)>;

pub(crate) struct Waypoint {
    pub(crate) seq: u64,
    pub(crate) reach: u64,
    pub(crate) entries: usize,
    pub(crate) ungated: Ungated,
    closed: u64,
}

pub(crate) struct Waypoints {
    stride: u64,
    closed: u64,
    held: Vec<Waypoint>,
}

impl Default for Waypoints {
    fn default() -> Self {
        Self {
            stride: 1,
            closed: 0,
            held: Vec::new(),
        }
    }
}

impl Waypoints {
    pub(crate) fn passed(
        &mut self,
        seq: u64,
        reach: u64,
        entries: usize,
        ungated: impl FnOnce() -> Ungated,
    ) {
        assert!(self.stride > 0, "a waypoint stride counts closed turns");
        assert!(reach >= seq, "a waypoint reaches at least its own fact");
        self.closed += 1;
        if !self.closed.is_multiple_of(self.stride) {
            return;
        }
        if self.held.len() as u64 >= crate::sim::waypoints() {
            self.stride *= 2;
            let stride = self.stride;
            self.held.retain(|held| held.closed.is_multiple_of(stride));
            if !self.closed.is_multiple_of(stride) {
                return;
            }
        }
        if let Some(last) = self.held.last() {
            assert!(last.entries < entries, "waypoints follow the live entries");
            assert!(last.reach <= reach, "waypoints reach further in order");
        }
        let (seq, reach) = if crate::sim::mutated(crate::sim::Mutation::WaypointSkipped) {
            (seq + 1, reach + 1)
        } else {
            (seq, reach)
        };
        self.held.push(Waypoint {
            seq,
            reach,
            entries,
            ungated: ungated(),
            closed: self.closed,
        });
    }

    pub(crate) fn before(&self, through: u64, entries: usize) -> Option<&Waypoint> {
        let at = self
            .held
            .partition_point(|held| held.reach <= through && held.entries <= entries);
        at.checked_sub(1).and_then(|at| self.held.get(at))
    }
}
