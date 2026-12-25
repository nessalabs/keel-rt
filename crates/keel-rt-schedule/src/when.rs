//! When something is due. No tokio, no definition: a function of `now`.

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use croner::parser::{CronParser, FixedTimeRule};
use croner::Cron;
use keel_rt::Timestamp;
use std::str::FromStr;
use std::sync::Arc;
use thiserror::Error;

/// A 5-field cron in an IANA timezone, or one instant.
///
/// [`Clone`] is an `Arc` bump: cron, tz, and strings are interned once.
#[derive(Clone, Debug)]
pub struct When(Kind);

#[derive(Clone, Debug)]
enum Kind {
    Cron(Arc<CronInner>),
    At(Timestamp),
}

#[derive(Debug)]
struct CronInner {
    cron: Cron,
    tz: Tz,
    expr: Arc<str>,
    tz_name: Arc<str>,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SpecError {
    #[error("cron must be 5 fields (min hour dom month dow), found {found}")]
    CronFields { found: usize },
    #[error("invalid cron: {0}")]
    Cron(String),
    #[error("unknown IANA timezone: {0}")]
    Timezone(String),
}

impl When {
    /// `cron` is 5-field (`min hour dom month dow`). `tz` is IANA (e.g. `UTC`).
    pub fn cron(cron: impl Into<String>, tz: impl Into<String>) -> Result<Self, SpecError> {
        let expr: Arc<str> = cron.into().into();
        let tz_name: Arc<str> = tz.into().into();
        let found = expr.split_whitespace().count();
        if found != 5 {
            return Err(SpecError::CronFields { found });
        }
        let cron = CronParser::builder()
            .fixed_time_rule(FixedTimeRule::NoWildcard)
            .build()
            .parse(expr.as_ref())
            .map_err(|e| SpecError::Cron(e.to_string()))?;
        let tz =
            Tz::from_str(tz_name.as_ref()).map_err(|_| SpecError::Timezone(tz_name.to_string()))?;
        Ok(Self(Kind::Cron(Arc::new(CronInner {
            cron,
            tz,
            expr,
            tz_name,
        }))))
    }

    /// Due once, at `at`.
    pub fn at(at: Timestamp) -> Self {
        Self(Kind::At(at))
    }

    /// The cron expression. None for [`Self::at`].
    pub fn cron_expr(&self) -> Option<&str> {
        match &self.0 {
            Kind::Cron(inner) => Some(&inner.expr),
            Kind::At(_) => None,
        }
    }

    /// The IANA timezone. None for [`Self::at`].
    pub fn timezone(&self) -> Option<&str> {
        match &self.0 {
            Kind::Cron(inner) => Some(&inner.tz_name),
            Kind::At(_) => None,
        }
    }

    /// Next due instant strictly after `now`. None if there is none (including
    /// when `now` does not fit a chrono instant — not due-now).
    ///
    /// Where the local clock changes, croner decides. A time of day is a
    /// pattern without `*` or `/` in its minute and hour:
    ///
    /// - Spring-forward gap: a time of day that is missing lands on the first
    ///   valid instant after the gap. `30 2 * * *` in America/Vancouver is
    ///   03:00 PDT (`2026-03-08T10:00:00Z`) that day. An interval skips the gap.
    /// - Fall-back overlap: a time of day is due once, the first time. An
    ///   interval goes on through both copies of the hour.
    pub fn next_after(&self, now: Timestamp) -> Option<Timestamp> {
        let inner = match &self.0 {
            Kind::At(at) => return (*at > now).then_some(*at),
            Kind::Cron(inner) => inner,
        };
        let utc = DateTime::<Utc>::from_timestamp_millis(i64::try_from(now.as_millis()).ok()?)?;
        let local = utc.with_timezone(&inner.tz);
        let next = inner.cron.find_next_occurrence(&local, false).ok()?;
        let ms = next.with_timezone(&Utc).timestamp_millis();
        u64::try_from(ms).ok().map(Timestamp)
    }
}
