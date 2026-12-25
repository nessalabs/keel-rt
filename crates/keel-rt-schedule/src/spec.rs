//! When + definition. No tokio. Next fire is a function of `now`.

use crate::when::{SpecError, When};
use keel_rt::{Timestamp, WorkflowDefinition};
use std::sync::Arc;

/// One reusable definition and [`When`] it starts. The definition is not
/// scheduled on [`WorkflowDefinition`].
///
/// [`Clone`] is an `Arc` bump, not a copy per armed spec or per tick.
#[derive(Clone, Debug)]
pub struct ScheduleSpec {
    when: When,
    definition: Arc<WorkflowDefinition>,
}

impl ScheduleSpec {
    /// `cron` is 5-field (`min hour dom month dow`). `tz` is IANA (e.g. `UTC`).
    pub fn new(
        cron: impl Into<String>,
        tz: impl Into<String>,
        definition: WorkflowDefinition,
    ) -> Result<Self, SpecError> {
        Self::with_shared(cron, tz, Arc::new(definition))
    }

    /// Same as [`Self::new`] with a shared definition (N specs, one DAG).
    pub fn with_shared(
        cron: impl Into<String>,
        tz: impl Into<String>,
        definition: Arc<WorkflowDefinition>,
    ) -> Result<Self, SpecError> {
        Ok(Self::when(When::cron(cron, tz)?, definition))
    }

    /// Any [`When`], such as one instant.
    pub fn when(when: When, definition: Arc<WorkflowDefinition>) -> Self {
        Self { when, definition }
    }

    pub fn cron_expr(&self) -> Option<&str> {
        self.when.cron_expr()
    }

    pub fn timezone(&self) -> Option<&str> {
        self.when.timezone()
    }

    pub fn definition(&self) -> &WorkflowDefinition {
        &self.definition
    }

    /// [`When::next_after`].
    pub fn next_after(&self, now: Timestamp) -> Option<Timestamp> {
        self.when.next_after(now)
    }
}
