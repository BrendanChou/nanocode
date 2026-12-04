#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lost {
    BeforeAdmission,
    AfterDispatch,
}

pub(super) const LOSSES: [Lost; 2] = [Lost::BeforeAdmission, Lost::AfterDispatch];

pub(super) fn simulate_case(_seed: u64, _lost: Lost) -> (Vec<String>, u64) {
    (Vec::new(), 0)
}
