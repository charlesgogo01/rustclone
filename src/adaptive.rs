//! Separate AIMD windows for coordinator metadata and each worker process.
// Administrative ceilings always win. Lowering the limit drains in-flight IO.
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub enabled: bool,
    pub latency_ms: u64,
    pub bandwidth_mib: Option<u64>,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            enabled: false,
            latency_ms: 800,
            bandwidth_mib: None,
        }
    }
}
#[derive(Debug, Default, Clone)]
pub struct Governor(Arc<Mutex<Window>>);
#[derive(Debug, Default)]
struct Window {
    policy: Policy,
    max: usize,
    cap: usize,
    busy: usize,
    last_cut: Option<Instant>,
    last_raise: Option<Instant>,
    bytes: u64,
    start: Option<Instant>,
    slow: usize,
    throttles: u64,
}
impl Window {
    fn cut(&mut self, now: Instant) {
        if self
            .last_cut
            .is_none_or(|t| now.duration_since(t) >= Duration::from_secs(1))
        {
            self.cap = (self.cap / 2).max(1).min(self.max);
            self.last_cut = Some(now);
            self.last_raise = Some(now);
            self.slow = 0;
        }
    }
    fn observe(&mut self, now: Instant, status: u16, latency: Duration) {
        if !self.policy.enabled {
            return;
        }
        if matches!(status, 429 | 503) {
            self.throttles += 1;
            self.cut(now);
            return;
        }
        if latency > Duration::from_millis(self.policy.latency_ms) {
            self.slow += 1;
            if self.slow >= 3 {
                self.cut(now);
            }
            return;
        }
        self.slow = 0;
        if status < 400
            && self.cap < self.max
            && self
                .last_cut
                .is_none_or(|t| now.duration_since(t) >= Duration::from_secs(3))
            && self
                .last_raise
                .is_none_or(|t| now.duration_since(t) >= Duration::from_secs(1))
        {
            self.cap += 1;
            self.last_raise = Some(now);
        }
    }
}
impl Governor {
    fn lock(&self) -> std::sync::MutexGuard<'_, Window> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub(crate) fn configure(&self, policy: Option<Policy>, max: usize) -> usize {
        let mut w = self.lock();
        let policy = policy.unwrap_or_default();
        if w.policy != policy || w.max != max {
            let busy = w.busy;
            let throttles = w.throttles;
            *w = Window {
                max,
                cap: max,
                policy,
                busy,
                throttles,
                start: Some(Instant::now()),
                ..Default::default()
            };
        }
        w.cap
    }
    pub(crate) fn stats(&self) -> (usize, u64) {
        let w = self.lock();
        (w.cap, w.throttles)
    }
    pub(crate) fn observe(&self, status: u16, latency: Duration) {
        self.lock().observe(Instant::now(), status, latency)
    }
    pub(crate) fn transferred(&self, bytes: u64) {
        let mut w = self.lock();
        if !w.policy.enabled {
            return;
        }
        let now = Instant::now();
        w.bytes = w.bytes.saturating_add(bytes);
        if let (Some(start), Some(target)) = (w.start, w.policy.bandwidth_mib) {
            let seconds = now.duration_since(start).as_secs_f64();
            if seconds >= 1.0 {
                let utilization = w.bytes as f64 / (seconds * target as f64 * 1048576.);
                w.start = Some(now);
                w.bytes = 0;
                if utilization >= 1.0 {
                    w.cut(now);
                    return;
                }
                if utilization >= 0.9 {
                    return;
                }
            }
        }
        w.observe(now, 200, Duration::ZERO);
    }
    pub(crate) async fn acquire(&self) -> Permit {
        loop {
            let wait = {
                let mut w = self.lock();
                // Zero pauses new leases. Let metadata for in-flight leases drain.
                if !w.policy.enabled || w.max == 0 {
                    return Permit(None);
                }
                if w.busy < w.cap
                    && w.last_cut
                        .is_none_or(|t| t.elapsed() >= Duration::from_millis(200))
                {
                    w.busy += 1;
                    return Permit(Some(self.clone()));
                }
                Duration::from_millis(15)
            };
            tokio::time::sleep(wait).await;
        }
    }
}
pub(crate) struct Permit(Option<Governor>);
impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(g) = &self.0 {
            g.lock().busy -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn bandwidth_cuts_window_and_pause_does_not_strand_old_leases() {
        let gov = Governor::default();
        let policy = Some(Policy {
            enabled: true,
            bandwidth_mib: Some(1),
            ..Default::default()
        });
        gov.configure(policy.clone(), 8);
        gov.lock().start = Some(Instant::now() - Duration::from_secs(2));
        gov.transferred(4 * 1024 * 1024);
        assert_eq!(gov.stats().0, 4);
        gov.configure(policy, 0);
        let _permit = tokio::time::timeout(Duration::from_secs(1), gov.acquire())
            .await
            .unwrap();
        assert_eq!(gov.stats().0, 0);
    }
    #[test]
    fn throttling_cooldown_slow_requests_and_pause() {
        let gov = Governor::default();
        let policy = Some(Policy {
            enabled: true,
            ..Default::default()
        });
        gov.configure(policy.clone(), 8);
        let now = Instant::now();
        let mut w = gov.lock();
        w.observe(now, 429, Duration::ZERO);
        w.observe(now, 503, Duration::ZERO);
        assert_eq!((w.cap, w.throttles), (4, 2));
        w.observe(now + Duration::from_secs(2), 200, Duration::ZERO);
        assert_eq!(w.cap, 4);
        w.observe(now + Duration::from_secs(4), 200, Duration::ZERO);
        assert_eq!(w.cap, 5);
        for _ in 0..3 {
            w.observe(now + Duration::from_secs(5), 200, Duration::from_secs(1));
        }
        assert_eq!(w.cap, 2);
        drop(w);
        gov.configure(policy, 0);
        gov.observe(503, Duration::ZERO);
        assert_eq!(gov.stats().0, 0);
    }
}
