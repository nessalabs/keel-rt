//! In-process cron ticker. Each fire is [`Runtime::start`] — a new
//! `ExecutionId`. This is not a parked kernel deadline and not a
//! sqlite timer table. The kernel does not depend on this crate.
//!
//! The whole machine is [`ScheduleSpec`] → `next_after(now)` →
//! [`Clock::wait_until`](keel_rt::Clock::wait_until) → [`Runtime::start`]
//! → arm next. Drop [`RunningSchedule`] stops further starts. Durable
//! store, lease, and DAG execution stay in the kernel.
//!
//! A host that keeps its own schedules uses the two halves alone: [`When`]
//! says the next due instant, [`Alarms`] waits for the earliest of many that
//! can be set and cleared meanwhile. [`Schedule`] is those two and
//! [`Runtime::start`].
//!
//! Overlap default: still `start` if the previous run is live. Catch-up
//! after a paused ticker is **one** start, then next from `now`.

mod alarms;
mod runner;
mod spec;
mod when;

pub use alarms::Alarms;
pub use runner::{RunningSchedule, Schedule, ScheduleBuilder};
pub use spec::ScheduleSpec;
pub use when::{SpecError, When};
