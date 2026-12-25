//! `core.resilience.CircuitBreaker`: after so many failed requests in a row
//! nothing is sent for a minute, then trials, until one ends in a verdict.
//!
//! A trial may end without one: a 4xx, a 200 that is not JSON and a request
//! its caller dropped say neither that KeyCRM is well nor that it is down.
//! So a half-open breaker lets one more trial through every recovery period,
//! rather than wait for a verdict that would never come and refuse every
//! request until the process restarts.
//!
//! The clock is the caller's and only goes forward: Python's is the wall
//! clock, which a correction can set back.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use super::load::Rules;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Closed,
    /// Refusing since the last failure.
    Open {
        failed_at: Instant,
    },
    /// `trials` let through since `since`, beside the one that opened it.
    HalfOpen {
        since: Instant,
        trials: u32,
    },
}

/// One for the process ([`super::Client::from_env`]): KeyCRM being down is
/// one fact, whoever met it.
#[derive(Debug)]
pub struct Breaker(Mutex<(State, u32)>);

impl Default for Breaker {
    fn default() -> Self {
        Breaker::new()
    }
}

impl Breaker {
    pub const fn new() -> Self {
        Breaker(Mutex::new((State::Closed, 0)))
    }

    fn held(&self) -> MutexGuard<'_, (State, u32)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// `can_execute`: whether a request may go now.
    pub fn admits(&self, rules: &Rules, now: Instant) -> bool {
        let past = |then| now.saturating_duration_since(then) >= rules.breaker_recovery;
        let mut held = self.held();
        let (state, admits) = match held.0 {
            State::Closed => (State::Closed, true),
            State::Open { failed_at } if !past(failed_at) => (held.0, false),
            State::Open { .. } => {
                tracing::info!("KeyCRM's breaker lets a trial through");
                let (since, trials) = (now, 0);
                (State::HalfOpen { since, trials }, true)
            }
            State::HalfOpen { since, trials } => {
                let (since, trials) = if past(since) {
                    (now, 0)
                } else {
                    (since, trials)
                };
                let admits = trials < rules.breaker_trials;
                let trials = trials + u32::from(admits);
                (State::HalfOpen { since, trials }, admits)
            }
        };
        held.0 = state;
        admits
    }

    /// `record_success`. An open breaker stays open: the answer is to a
    /// request sent before it opened.
    pub fn succeeded(&self) {
        let mut held = self.held();
        if let State::HalfOpen { .. } = held.0 {
            tracing::info!("KeyCRM answered the trial: the breaker closes");
            held.0 = State::Closed;
        }
        held.1 = 0;
    }

    /// `record_failure`: one request failed, all its attempts together.
    pub fn failed(&self, rules: &Rules, now: Instant) {
        let mut held = self.held();
        held.1 += 1;
        let opens = match held.0 {
            State::Closed => held.1 >= rules.breaker_failures,
            State::Open { .. } | State::HalfOpen { .. } => true,
        };
        if opens {
            if !matches!(held.0, State::Open { .. }) {
                tracing::warn!(failures = held.1, "KeyCRM's breaker opens");
            }
            held.0 = State::Open { failed_at: now };
        }
    }
}
