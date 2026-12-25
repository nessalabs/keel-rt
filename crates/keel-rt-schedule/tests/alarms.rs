//! The two halves a host with its own schedules uses: `When` and `Alarms`.

use chrono::{TimeZone, Utc};
use keel_rt::{Clock, FakeClock, Timestamp, WorkflowDefinition};
use keel_rt_schedule::{Alarms, ScheduleSpec, SpecError, When};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

fn at(ms: u64) -> Timestamp {
    Timestamp(ms)
}

fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> Timestamp {
    let at = Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap();
    Timestamp(at.timestamp_millis() as u64)
}

fn alarms() -> (Arc<FakeClock>, Arc<Alarms<&'static str>>) {
    let clock = Arc::new(FakeClock::new());
    let alarms = Arc::new(Alarms::new(clock.clone() as Arc<dyn Clock>));
    (clock, alarms)
}

async fn soon<T>(what: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(2), what)
        .await
        .expect("nothing came due")
}

async fn not_yet(alarms: &Alarms<&'static str>) {
    let waited = tokio::time::timeout(Duration::from_millis(20), alarms.next()).await;
    assert!(waited.is_err(), "due too early: {waited:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn earliest_first_and_each_once() {
    let (clock, alarms) = alarms();
    alarms.set("b", at(2_000));
    alarms.set("a", at(1_000));
    not_yet(&alarms).await;
    clock.set(at(5_000));
    assert_eq!(soon(alarms.next()).await, ("a", at(1_000)));
    assert_eq!(soon(alarms.next()).await, ("b", at(2_000)));
    assert!(alarms.is_empty());
    not_yet(&alarms).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_past_deadline_is_due_at_once() {
    let (clock, alarms) = alarms();
    clock.set(at(9_000));
    alarms.set("kept over a restart", at(1_000));
    let due = soon(alarms.next()).await;
    assert_eq!(due, ("kept over a restart", at(1_000)));
}

#[tokio::test(flavor = "current_thread")]
async fn set_and_clear_reach_a_wait_that_is_under_way() {
    let (clock, alarms) = alarms();
    let waiting = {
        let alarms = alarms.clone();
        tokio::spawn(async move { alarms.next().await })
    };
    tokio::task::yield_now().await;
    alarms.set("later", at(60_000));
    alarms.set("moved", at(50_000));
    tokio::task::yield_now().await;
    alarms.set("moved", at(1_000));
    alarms.set("gone", at(500));
    assert!(alarms.clear(&"gone"));
    assert!(!alarms.clear(&"gone"));
    tokio::task::yield_now().await;
    clock.set(at(1_000));
    assert_eq!(soon(waiting).await.unwrap(), ("moved", at(1_000)));
    clock.set(at(55_000));
    not_yet(&alarms).await;
    clock.set(at(60_000));
    assert_eq!(soon(alarms.next()).await, ("later", at(60_000)));
}

#[tokio::test(flavor = "current_thread")]
async fn a_dropped_wait_loses_nothing() {
    let (clock, alarms) = alarms();
    alarms.set("a", at(1_000));
    for _ in 0..3 {
        not_yet(&alarms).await;
    }
    clock.set(at(1_000));
    drop(alarms.next());
    assert_eq!(soon(alarms.next()).await, ("a", at(1_000)));
}

/// A wall clock whose sleeps end early in wall time: a computer that slept
/// wakes to a clock far ahead of the time it waited.
struct Slept(FakeClock, std::sync::Mutex<Vec<Duration>>);

#[async_trait::async_trait]
impl Clock for Slept {
    fn now(&self) -> Timestamp {
        self.0.now()
    }

    async fn sleep(&self, duration: Duration) {
        self.1.lock().unwrap().push(duration);
        self.0.advance(Duration::from_secs(9 * 3_600));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn no_single_sleep_is_longer_than_the_clock_is_looked_at() {
    let clock = Arc::new(Slept(FakeClock::new(), Default::default()));
    let alarms = Alarms::new(clock.clone() as Arc<dyn Clock>);
    alarms.set("a", at(8 * 3_600_000));
    soon(alarms.next()).await;
    let slept = clock.1.lock().unwrap().clone();
    assert_eq!(slept, [Duration::from_secs(30)]);
}

#[test]
fn one_instant_is_due_once() {
    let when = When::at(at(1_000));
    assert_eq!(when.next_after(at(999)), Some(at(1_000)));
    assert_eq!(when.next_after(at(1_000)), None);
    assert_eq!((when.cron_expr(), when.timezone()), (None, None));
    let definition = WorkflowDefinition::builder("once").node("a", "a").build();
    let spec = ScheduleSpec::when(when, Arc::new(definition.unwrap()));
    assert_eq!(spec.next_after(at(0)), Some(at(1_000)));
    assert_eq!((spec.cron_expr(), spec.timezone()), (None, None));
}

#[test]
fn a_bad_cron_or_zone_is_refused() {
    let refused = |cron: &str, tz: &str| When::cron(cron, tz).unwrap_err();
    assert_eq!(refused("* * *", "UTC"), SpecError::CronFields { found: 3 });
    assert!(matches!(refused("61 * * * *", "UTC"), SpecError::Cron(_)));
    assert!(matches!(
        refused("0 9 * * *", "Mars/Base"),
        SpecError::Timezone(_)
    ));
}

/// Every ten minutes stays every ten minutes while the local clock jumps.
#[test]
fn an_interval_has_no_hole_and_no_double_where_the_clock_changes() {
    let when = When::cron("*/10 * * * *", "Europe/Berlin").unwrap();
    for (from, name) in [
        (utc(2026, 3, 28, 23, 55), "spring"),
        (utc(2026, 10, 24, 22, 55), "autumn"),
    ] {
        let mut now = from;
        for _ in 0..40 {
            let next = when.next_after(now).unwrap();
            let gap = next.saturating_duration_since(now);
            assert!(
                gap <= Duration::from_secs(600) && next > now,
                "{name}: {gap:?} after {now:?}"
            );
            now = next;
        }
    }
}

#[test]
fn a_daily_time_is_once_a_day_where_the_clock_changes() {
    let days = |cron: &str, from: Timestamp| {
        let when = When::cron(cron, "Europe/Berlin").unwrap();
        let mut now = from;
        let mut times = Vec::new();
        for _ in 0..3 {
            now = when.next_after(now).unwrap();
            times.push(now);
        }
        times
    };
    let autumn = days("30 2 * * *", utc(2026, 10, 24, 12, 0));
    assert_eq!(
        autumn,
        [
            utc(2026, 10, 25, 0, 30),
            utc(2026, 10, 26, 1, 30),
            utc(2026, 10, 27, 1, 30)
        ]
    );
    let spring = days("30 2 * * *", utc(2026, 3, 28, 12, 0));
    assert_eq!(
        spring,
        [
            utc(2026, 3, 29, 1, 0),
            utc(2026, 3, 30, 0, 30),
            utc(2026, 3, 31, 0, 30)
        ]
    );
    let listed = days("30 2,14 * * *", utc(2026, 10, 24, 13, 0));
    assert_eq!(
        listed,
        [
            utc(2026, 10, 25, 0, 30),
            utc(2026, 10, 25, 13, 30),
            utc(2026, 10, 26, 1, 30)
        ]
    );
}
