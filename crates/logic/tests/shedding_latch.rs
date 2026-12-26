//! A walk down that cannot reach the resume line stops spending the working
//! set. It must not also stop giving back the cells nobody uses: admission is
//! closed until the latch releases, so those cells are the node's way out.
use std::collections::{BTreeMap, VecDeque};

use celld_logic::isolate::HeapId;
use celld_logic::pressure::{Load, PressureConfig};
use celld_logic::*;

const GIB: u64 = 1024 * 1024 * 1024;
const IDLE_MS: u64 = 300_000;
const CELLS: usize = 40;

/// Answers every effect as a healthy host would.
struct Node {
    state: State,
    now_ms: u64,
    next_request: RequestId,
    /// Which heap the next started cells land on.
    heap: u64,
    /// Leave durability proofs unanswered, so evictions stay in flight.
    hold_proofs: bool,
    held: Vec<OpId>,
    active: BTreeMap<String, RequestId>,
}

impl Node {
    fn new() -> Self {
        Self {
            state: State::new(
                "self",
                Config {
                    placement_pool: placement::Pool::DEFAULT,
                    max_resident: 1000,
                    max_activations: 100,
                    max_evictions: 4,
                    max_releases: 4,
                    max_outbound_websockets: 4,
                    ownership_on_evict: OwnershipOnEvict::Sticky,
                    require_node_lease: false,
                    peer_protocol: 1,
                    operation_deadline_ms: None,
                    owner_log_recovery_backoff_ms: 100,
                    owner_log_recovery_attempts: 3,
                    alarm_resident_ms: 3_600_000,
                    idle_evict_ms: Some(IDLE_MS),
                    pressure: PressureConfig {
                        high_bytes: Some(8 * GIB),
                        rss_hard_bytes: None,
                    },
                },
            ),
            now_ms: 1,
            next_request: 1,
            heap: 0,
            hold_proofs: false,
            held: Vec::new(),
            active: BTreeMap::new(),
        }
    }

    fn send(&mut self, event: Event) {
        let mut events = VecDeque::from([event]);
        while let Some(event) = events.pop_front() {
            for effect in on_event(&mut self.state, event) {
                match effect {
                    Effect::ReadOwner { op, .. } => events.push_back(Event::OwnerRead {
                        op,
                        now_ms: self.now_ms,
                        result: Ok(None),
                    }),
                    Effect::CasOwner { op, .. } => events.push_back(Event::OwnerCasCompleted {
                        op,
                        result: Ok(CasOutcome::Applied),
                    }),
                    Effect::Restore { op, .. } => events.push_back(Event::RestoreCompleted {
                        op,
                        result: Ok(RestoreOutcome {
                            restored: false,
                            alarm: Default::default(),
                        }),
                    }),
                    Effect::StartRuntime { op, .. } => events.push_back(Event::RuntimeStarted {
                        op,
                        isolate: Some(HeapId::new(self.heap)),
                        generation: 0,
                        result: Ok(()),
                    }),
                    Effect::Publish { op, .. } => {
                        events.push_back(Event::Published { op, result: Ok(()) })
                    }
                    Effect::EnsureDurable { op, .. } if self.hold_proofs => self.held.push(op),
                    Effect::EnsureDurable { op, .. } => {
                        events.push_back(Event::DurabilityChecked { op, result: Ok(()) })
                    }
                    Effect::StopRuntime { op, .. } => {
                        events.push_back(Event::RuntimeStopped { op })
                    }
                    Effect::Complete { request, result } => {
                        assert_eq!(result, Ok(Route::Local), "request {request}");
                    }
                    _ => {}
                }
            }
        }
    }

    fn open(&mut self, cell: &str) {
        let request = self.next_request;
        self.next_request += 1;
        self.active.insert(cell.into(), request);
        self.send(Event::RequestAt {
            request,
            cell: cell.into(),
            now_mono_ms: self.now_ms,
        });
    }

    fn finish(&mut self, cell: &str) {
        let request = self.active.remove(cell).expect("an open request");
        self.send(Event::ActivityFinished { request });
    }

    fn sample(&mut self, in_use_bytes: u64) {
        self.now_ms += 1_000;
        self.send(Event::LoadSampled {
            load: Load {
                resident_cells: self.state.occupied(),
                rss_bytes: in_use_bytes,
                in_use_bytes,
                cgroup_working_set_bytes: None,
                cgroup_current_bytes: None,
                container_reserved_bytes: 0,
            },
            now_mono_ms: self.now_ms,
        });
    }

    /// Two heaps of idle cells, each with one busy cell. The busy cells keep
    /// either heap from being emptied, so only the projection decides whether
    /// the walk down goes on.
    fn loaded() -> Self {
        let mut node = Self::new();
        for heap in 0..2 {
            node.heap = heap;
            node.open(&format!("Run:busy-{heap}"));
            for index in 0..CELLS / 2 {
                let cell = format!("Run:{heap}-{index:02}");
                node.open(&cell);
                node.finish(&cell);
            }
        }
        assert_eq!(node.state.occupied(), CELLS + 2);
        node
    }

    /// Latch, take the first cut, and see it return nothing.
    fn stop_the_walk_down(&mut self) -> usize {
        self.sample(8 * GIB);
        assert!(self.state.shedding());
        let after_cut = self.state.occupied();
        assert!(after_cut < CELLS + 2, "the first cut evicts");
        for _ in 0..5 {
            self.sample(8 * GIB);
        }
        assert_eq!(self.state.occupied(), after_cut, "the walk down stopped");
        after_cut
    }
}

#[test]
fn a_stopped_walk_down_still_releases_cold_cells_and_the_latch() {
    let mut node = Node::loaded();
    node.stop_the_walk_down();

    node.now_ms += IDLE_MS;
    node.sample(8 * GIB);
    assert!(
        node.state.shedding(),
        "the sample is still over the ceiling"
    );
    assert_eq!(node.state.occupied(), 2, "only the busy cells stay");

    node.sample(6 * GIB);
    assert!(!node.state.shedding());
    node.open("Run:new");
    assert_eq!(node.state.occupied(), 3, "admission reopened");
}

#[test]
fn a_stopped_walk_down_releases_cold_cells_with_an_imminent_alarm() {
    let mut node = Node::loaded();
    for heap in 0..2 {
        for index in 0..CELLS / 2 {
            node.send(Event::AlarmObserved {
                cell: format!("Run:{heap}-{index:02}"),
                alarm: wake::AlarmSnapshot::without_wake(Some(1_800_000)),
                covered: true,
                now_ms: node.now_ms,
                now_mono_ms: node.now_ms,
            });
        }
    }
    node.stop_the_walk_down();

    node.now_ms += IDLE_MS;
    node.sample(8 * GIB);
    assert_eq!(node.state.occupied(), 2, "only the busy cells stay");
}

#[test]
fn a_stopped_walk_down_keeps_the_warm_working_set() {
    let mut node = Node::loaded();
    let resident = node.stop_the_walk_down();

    // Half the surviving cells are used again; the rest go cold.
    node.now_ms += IDLE_MS - 10_000;
    let warm: Vec<_> = (10..CELLS / 2)
        .flat_map(|index| (0..2).map(move |heap| format!("Run:{heap}-{index:02}")))
        .collect();
    for cell in &warm {
        node.open(cell);
        node.finish(cell);
    }
    assert_eq!(
        node.state.occupied(),
        resident,
        "the warm cells were resident"
    );
    node.now_ms += 10_000;

    // Samples land while the cold evictions are still in flight. They must
    // not restart the walk down, which would take the warm cells next.
    node.hold_proofs = true;
    node.sample(8 * GIB);
    assert_eq!(node.held.len(), 4, "cold evictions fill the permits");
    node.sample(8 * GIB);
    node.hold_proofs = false;
    for op in std::mem::take(&mut node.held) {
        node.send(Event::DurabilityChecked { op, result: Ok(()) });
    }
    for _ in 0..5 {
        node.sample(8 * GIB);
    }
    assert!(node.state.shedding());
    assert_eq!(node.state.occupied(), warm.len() + 2, "warm and busy stay");
}
