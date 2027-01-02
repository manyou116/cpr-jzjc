//! Optional dispatch policy. No scheduler state or credentials are persisted here.
use crate::domain::{Config, ProbeDiagnostics, ProbeMode};

/// Snapshot only the inputs that can change the meaning of an answer.
/// Scheduling knobs (including retries and parallelism) are deliberately absent.
impl Config {
    pub fn same_test(&self, other: &Self) -> bool {
        if self.probe_mode == ProbeMode::Audio && other.probe_mode == ProbeMode::Audio {
            return self.key_id == other.key_id;
        }
        self.probe_mode == other.probe_mode
            && self.request_model == other.request_model
            && self.key_id == other.key_id
            && self.reasoning_effort == other.reasoning_effort
            && self.temperature == other.temperature
            && self.max_output_tokens == other.max_output_tokens
            && self.confirmation_rounds == other.confirmation_rounds
            && (self.probe_mode == ProbeMode::Candy
                || (self.degrade_rule == other.degrade_rule
                    && self.degraded_models == other.degraded_models
                    && self.aliases == other.aliases
                    && self.challenges_per_round == other.challenges_per_round
                    && self.degraded_percent == other.degraded_percent
                    && self.low_confidence_percent == other.low_confidence_percent
                    && self.low_confidence_retries == other.low_confidence_retries))
    }

    pub fn same_policy(&self, other: &Self) -> bool {
        let mut old = self.protection.clone();
        old.concurrency = other.protection.concurrency;
        old == other.protection && self.same_test(other)
    }
}

#[derive(Default)]
pub struct Dispatch {
    window: usize,
    successes: usize,
    resume_growth_at: u64,
}

impl Dispatch {
    pub fn limit(&self, cfg: &Config) -> usize {
        let ceiling = cfg.max_concurrency.clamp(1, crate::lanes::MAX_TOTAL) as usize;
        if !cfg.fast_mode {
            return ceiling;
        }
        ceiling.min(if self.window == 0 {
            if ceiling > 16 { 8 } else { 4 }
        } else {
            self.window
        })
    }

    pub fn observe(&mut self, cfg: &Config, diag: &ProbeDiagnostics, ok: bool, now: u64) {
        if !cfg.fast_mode {
            return;
        }
        let current = self.limit(cfg);
        if congested(diag) {
            self.window = (current / 2).max(2).min(cfg.max_concurrency as usize);
            self.successes = 0;
            self.resume_growth_at = now.saturating_add(15_000);
        } else if ok && now >= self.resume_growth_at {
            self.successes += 1;
            if self.successes >= current {
                self.window = (current + 4).min(cfg.max_concurrency as usize);
                self.successes = 0;
            }
        }
    }
}

fn congested(d: &ProbeDiagnostics) -> bool {
    matches!(d.kind.as_str(), "request_timeout" | "host_budget_timeout")
        || d.failure.as_ref().is_some_and(|f| {
            matches!(f.http_status, Some(429 | 503))
                || matches!(
                    f.code.as_deref(),
                    Some(
                        "server_is_overloaded"
                            | "rate_limit_exceeded"
                            | "rate_limit"
                            | "no_available_provider"
                    )
                )
                || matches!(
                    f.classification.as_deref(),
                    Some(
                        "no_available_provider" | "rate_limited" | "upstream_capacity_unavailable"
                    )
                )
                || f.retry_after_ms.is_some()
        })
}

pub fn retry_ms(d: &ProbeDiagnostics, base: u32, id: &str) -> u64 {
    let delay = u64::from(base) * 1000;
    if !congested(d) {
        return delay;
    }
    let hint = d
        .failure
        .as_ref()
        .and_then(|f| f.retry_after_ms)
        .unwrap_or_default();
    let jitter = id.bytes().fold(0u64, |h, b| (h * 31 + u64::from(b)) % 3000);
    hint.max(delay.max(15_000).saturating_add(jitter))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wide_window_respects_new_ceiling_and_backoff() {
        let mut pool = Dispatch::default();
        let cfg = Config {
            fast_mode: true,
            max_concurrency: 64,
            ..Config::default()
        };
        let mut d: ProbeDiagnostics = serde_json::from_value(
            serde_json::json!({"kind":"completed","elapsedMs":1,"receivedBytes":2}),
        )
        .unwrap();
        assert_eq!(pool.limit(&cfg), 8);
        for _ in 0..600 {
            pool.observe(&cfg, &d, true, 0);
        }
        assert_eq!(pool.limit(&cfg), 64);
        d.failure = Some(serde_json::from_value(serde_json::json!({"httpStatus":503})).unwrap());
        pool.observe(&cfg, &d, false, 100);
        assert_eq!(pool.limit(&cfg), 32);
        d.failure = None;
        for _ in 0..32 {
            pool.observe(&cfg, &d, true, 15099);
        }
        assert_eq!(pool.limit(&cfg), 32);
        for _ in 0..32 {
            pool.observe(&cfg, &d, true, 15100);
        }
        assert_eq!(pool.limit(&cfg), 36);
    }
    #[test]
    fn adaptive_limit_and_server_delay() {
        let mut pool = Dispatch::default();
        let mut cfg = Config {
            fast_mode: true,
            max_concurrency: 16,
            ..Config::default()
        };
        let mut d: ProbeDiagnostics = serde_json::from_value(
            serde_json::json!({"kind":"completed","elapsedMs":1,"receivedBytes":2}),
        )
        .unwrap();
        assert_eq!(pool.limit(&cfg), 4);
        for _ in 0..24 {
            pool.observe(&cfg, &d, true, 0);
        }
        assert_eq!(pool.limit(&cfg), 16);
        d.failure = Some(
            serde_json::from_value(serde_json::json!({"httpStatus":429,"retryAfterMs":78000}))
                .unwrap(),
        );
        assert_eq!(retry_ms(&d, 0, "abc"), 78000);
        for target in [8, 4, 2, 2] {
            pool.observe(&cfg, &d, false, 100);
            assert_eq!(pool.limit(&cfg), target);
        }
        d.failure = None;
        for _ in 0..8 {
            pool.observe(&cfg, &d, true, 200);
        }
        assert_eq!(pool.limit(&cfg), 2);
        cfg.max_concurrency = 1;
        assert_eq!(pool.limit(&cfg), 1);
    }
}
