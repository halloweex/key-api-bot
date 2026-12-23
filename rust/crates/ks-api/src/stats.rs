//! What this service answered, for the bot's canary (`bot/canary.py`,
//! `trend_requests_refused`). Every request to the app's table is counted
//! once, and each one this service failed by why: a read it could not make by
//! its reason (`crate::outage`), a handler that panicked, a route it does not
//! answer. `GET /stats` publishes the last `WINDOW_MINUTES` minutes and the
//! totals since the process started. It is this service's own path, outside
//! the app's table as `/healthz` is, and nginx routes no client to it.
//!
//! Counted by why and not by status, because one of the failures is a 401
//! (`access::session`: the user list did not answer), and because a 500 can be
//! the app's own answer to a cookie nobody's browser sends.
//!
//! The window is as long as the canary counts a refusal of the app's own as
//! news (`bot.canary.READ_REFUSED_RECENT_S`), and twice the canary's step, so
//! one failure is seen by a tick that came late too. A restart of this service
//! forgets the window; `window_s` says how much of it there is.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Instant;

use serde::Serialize;

/// How far back `window` reaches, in minutes.
pub const WINDOW_MINUTES: u64 = 30;

/// Put on a response by whoever built it: this service failed the request,
/// and why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failed(pub &'static str);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub requests: u64,
    /// The requests this service failed, by why; one that never occurred is
    /// absent.
    pub failed: BTreeMap<&'static str, u64>,
}

impl Counts {
    fn add(&mut self, failed: Option<Failed>) {
        self.requests += 1;
        if let Some(Failed(why)) = failed {
            *self.failed.entry(why).or_default() += 1;
        }
    }

    fn merge(&mut self, other: &Counts) {
        self.requests += other.requests;
        for (why, n) in &other.failed {
            *self.failed.entry(why).or_default() += n;
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Snapshot {
    pub uptime_s: u64,
    /// The seconds `window` covers: `WINDOW_MINUTES` once the process has
    /// lived that long, its age until then.
    pub window_s: u64,
    pub window: Counts,
    pub since_start: Counts,
}

#[derive(Default)]
struct Inner {
    total: Counts,
    /// (minute since start, that minute's counts), oldest first.
    minutes: VecDeque<(u64, Counts)>,
}

pub struct Stats {
    started: Instant,
    inner: Mutex<Inner>,
}

impl Default for Stats {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            inner: Mutex::default(),
        }
    }
}

impl Stats {
    pub fn record(&self, failed: Option<Failed>) {
        self.record_at(self.started.elapsed().as_secs(), failed);
    }

    pub fn snapshot(&self) -> Snapshot {
        self.snapshot_at(self.started.elapsed().as_secs())
    }

    fn record_at(&self, elapsed_s: u64, failed: Option<Failed>) {
        let minute = elapsed_s / 60;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.total.add(failed);
        if inner.minutes.back().is_none_or(|(m, _)| *m != minute) {
            inner.minutes.push_back((minute, Counts::default()));
        }
        if let Some((_, counts)) = inner.minutes.back_mut() {
            counts.add(failed);
        }
        while inner
            .minutes
            .front()
            .is_some_and(|(m, _)| m + WINDOW_MINUTES <= minute)
        {
            inner.minutes.pop_front();
        }
    }

    fn snapshot_at(&self, elapsed_s: u64) -> Snapshot {
        let minute = elapsed_s / 60;
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut window = Counts::default();
        for (m, counts) in &inner.minutes {
            if m + WINDOW_MINUTES > minute {
                window.merge(counts);
            }
        }
        Snapshot {
            uptime_s: elapsed_s,
            window_s: elapsed_s.min(WINDOW_MINUTES * 60),
            window,
            since_start: inner.total.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Failed, Stats, WINDOW_MINUTES};

    #[test]
    fn a_failed_request_is_counted_by_why_and_every_one_as_a_request() {
        let stats = Stats::default();
        stats.record_at(0, None);
        stats.record_at(1, Some(Failed("pool")));
        stats.record_at(2, Some(Failed("pool")));
        stats.record_at(3, Some(Failed("session")));
        let snap = stats.snapshot_at(10);
        assert_eq!(snap.window.requests, 4);
        assert_eq!(snap.window.failed["pool"], 2);
        assert_eq!(snap.window.failed["session"], 1);
        assert!(!snap.window.failed.contains_key("revision"));
        assert_eq!(snap.window, snap.since_start);
        assert_eq!(snap.window_s, 10);
    }

    #[test]
    fn the_window_forgets_what_is_older_than_its_minutes() {
        let stats = Stats::default();
        stats.record_at(0, Some(Failed("revision")));
        stats.record_at(60 * (WINDOW_MINUTES - 1), None);
        // The window's last minute: both minutes still inside.
        assert_eq!(
            stats.snapshot_at(60 * (WINDOW_MINUTES - 1)).window.requests,
            2
        );
        // A minute later minute 0 has left the window, and the totals keep it.
        let later = stats.snapshot_at(60 * WINDOW_MINUTES);
        assert_eq!(later.window.requests, 1);
        assert!(later.window.failed.is_empty());
        assert_eq!(later.since_start.requests, 2);
        assert_eq!(later.since_start.failed["revision"], 1);
        assert_eq!(later.window_s, 60 * WINDOW_MINUTES);
        // A quiet window later the window holds only a new answer, which
        // prunes what is older.
        let quiet_after = 60 * (2 * WINDOW_MINUTES + 60);
        stats.record_at(quiet_after, None);
        let quiet = stats.snapshot_at(quiet_after);
        assert_eq!(quiet.window.requests, 1);
        assert_eq!(quiet.since_start.requests, 3);
    }
}
