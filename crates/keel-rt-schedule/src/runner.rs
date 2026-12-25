//! Drive loop: [`Alarms::next`] then `Runtime::start`. Not the kernel scheduler.
//!
//! One loop over one [`Alarms`]. Not per-spec tasks. Not a second workflow engine.

use crate::alarms::Alarms;
use crate::spec::ScheduleSpec;
use keel_rt::{Clock, Runtime, Timestamp};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::{AbortHandle, JoinHandle};

/// In-process cron ticker. Each due tick calls [`Runtime::start`] (new
/// `ExecutionId`). Overlap: a live previous run does **not** skip the next
/// start (kernel does not care). Crash of this loop loses the ticker; the
/// caller reconstructs specs. Catch-up is one start, then next from `now`.
pub struct Schedule {
    runtime: Arc<Runtime>,
    clock: Arc<dyn Clock>,
    jobs: Vec<ScheduleSpec>,
    max_starts_per_wake: usize,
}

pub struct ScheduleBuilder {
    runtime: Arc<Runtime>,
    clock: Option<Arc<dyn Clock>>,
    jobs: Vec<ScheduleSpec>,
    max_starts_per_wake: usize,
}

impl Schedule {
    pub fn builder(runtime: Arc<Runtime>) -> ScheduleBuilder {
        ScheduleBuilder {
            runtime,
            clock: None,
            jobs: Vec::new(),
            max_starts_per_wake: 64,
        }
    }

    /// Spawn the drive. Drop the returned runner to stop further starts.
    /// In-flight executions are not cancelled. A clock that never reaches the
    /// armed T is waited for without end; Drop is the only hang-bound.
    pub fn run(self) -> RunningSchedule {
        let drive = tokio::spawn(drive(
            self.runtime,
            self.clock,
            self.jobs,
            self.max_starts_per_wake,
        ));
        RunningSchedule {
            abort: drive.abort_handle(),
            _join: drive,
        }
    }
}

impl ScheduleBuilder {
    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = Some(clock);
        self
    }

    pub fn job(mut self, spec: ScheduleSpec) -> Self {
        self.jobs.push(spec);
        self
    }

    pub fn jobs(mut self, specs: impl IntoIterator<Item = ScheduleSpec>) -> Self {
        self.jobs.extend(specs);
        self
    }

    /// Cap `Runtime::start` calls per wake. Default is 64. Runtime concurrency
    /// is per execution, not across starts — an unbounded wake of 100k due
    /// specs is 100k live drives. Remaining due jobs after a cap still fire
    /// after a yield (a due alarm returns immediately).
    /// Fires are not dropped. Pass `usize::MAX` for an unbounded burst.
    pub fn max_starts_per_wake(mut self, n: usize) -> Self {
        self.max_starts_per_wake = n.max(1);
        self
    }

    pub fn build(self) -> Schedule {
        Schedule {
            runtime: self.runtime,
            clock: self.clock.unwrap_or_else(|| Arc::new(WallClock)),
            jobs: self.jobs,
            max_starts_per_wake: self.max_starts_per_wake,
        }
    }
}

/// Abort the drive on Drop. Does not cancel executions already started.
pub struct RunningSchedule {
    abort: AbortHandle,
    _join: JoinHandle<()>,
}

impl Drop for RunningSchedule {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

async fn drive(
    runtime: Arc<Runtime>,
    clock: Arc<dyn Clock>,
    jobs: Vec<ScheduleSpec>,
    max_starts_per_wake: usize,
) {
    let alarms = Alarms::new(clock.clone());
    let now = clock.now();
    for (i, spec) in jobs.iter().enumerate() {
        if let Some(next) = spec.next_after(now) {
            alarms.set(i, next);
        }
    }
    let mut started = 0usize;
    while !alarms.is_empty() {
        let (i, at) = alarms.next().await;
        // Drop handle cancels (kernel). wait() consumes so the fire
        // lives; a detached task-per-start is not a second engine.
        if let Ok(handle) = runtime.start(jobs[i].definition().clone()) {
            tokio::spawn(async move {
                handle.wait().await;
            });
        }
        // Catch-up=1: one start, then next from now (not each missed slot).
        if let Some(next) = jobs[i].next_after(clock.now().max(at)) {
            alarms.set(i, next);
        }
        // A jump can make every spec due at `now`. Yield so started
        // drives can finish before the next due batch. This is not a
        // live-execution supervisor and does not drop remaining fires.
        started += 1;
        if started == max_starts_per_wake {
            started = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// Local wall clock. Kernel `SystemClock` is not a public type.
struct WallClock;

#[async_trait::async_trait]
impl Clock for WallClock {
    fn now(&self) -> Timestamp {
        Timestamp::now_system()
    }

    async fn sleep(&self, duration: Duration) {
        if duration.is_zero() {
            return;
        }
        tokio::time::sleep(duration).await;
    }
}
