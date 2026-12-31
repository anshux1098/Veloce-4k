use crate::net::security::{now_unix_secs, validate_outbound_url, AntiRebindResolver};
use dashmap::DashMap;
use reqwest::redirect::Policy;
use serde::Serialize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// Build API reqwest client (HTTP/2 adaptive window, gzip/brotli, SSRF-guarded).
pub fn build_api_client(allow_local: bool) -> reqwest::Client {
    let redirect_allow_local = allow_local;
    reqwest::Client::builder()
        .use_rustls_tls()
        .http2_adaptive_window(true)
        .http2_keep_alive_interval(Duration::from_secs(20))
        .pool_max_idle_per_host(24)
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(4))
        .timeout(Duration::from_secs(10))
        .dns_resolver(Arc::new(AntiRebindResolver { allow_local }))
        .redirect(Policy::custom(move |attempt| {
            if attempt.previous().len() >= 5 {
                return attempt.error("too many redirects");
            }
            if !validate_outbound_url(attempt.url().as_str(), redirect_allow_local, redirect_allow_local) {
                return attempt.error("redirect rejected by SSRF guard");
            }
            attempt.follow()
        }))
        .build()
        .expect("failed to build api_client")
}

/// Build streaming reqwest client (`http1_only()` gives each parallel Range worker its own TCP
/// congestion window; `no_gzip`/`no_brotli` preserve exact byte offsets with zero CPU decompression).
pub fn build_stream_client(allow_local: bool) -> reqwest::Client {
    let redirect_allow_local = allow_local;
    reqwest::Client::builder()
        .use_rustls_tls()
        .http1_only()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .pool_max_idle_per_host(16)
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_keepalive(Duration::from_secs(30))
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .read_timeout(Duration::from_secs(15))
        .dns_resolver(Arc::new(AntiRebindResolver { allow_local }))
        .redirect(Policy::custom(move |attempt| {
            if attempt.previous().len() >= 5 {
                return attempt.error("too many redirects");
            }
            if !validate_outbound_url(attempt.url().as_str(), redirect_allow_local, redirect_allow_local) {
                return attempt.error("redirect rejected by SSRF guard");
            }
            attempt.follow()
        }))
        .build()
        .expect("failed to build stream_client")
}

/// EWMA latency-ranked host mirror pool (for `4KHDHub` failover).
pub struct HostPool {
    hosts: RwLock<Vec<String>>,
    ewma_ms: DashMap<String, f64>,
    cooldown_until: DashMap<String, u64>,
}

impl HostPool {
    pub fn new(hosts: Vec<String>) -> Self {
        let cleaned = hosts
            .into_iter()
            .map(|h| h.trim().trim_end_matches('/').to_string())
            .filter(|h| !h.is_empty())
            .collect();
        Self {
            hosts: RwLock::new(cleaned),
            ewma_ms: DashMap::new(),
            cooldown_until: DashMap::new(),
        }
    }

    pub fn replace_hosts(&self, new_hosts: Vec<String>) -> bool {
        let cleaned: Vec<String> = new_hosts
            .into_iter()
            .map(|h| h.trim().trim_end_matches('/').to_string())
            .filter(|h| !h.is_empty())
            .collect();
        if cleaned.is_empty() {
            return false;
        }
        if let Ok(mut guard) = self.hosts.write() {
            *guard = cleaned;
            true
        } else {
            false
        }
    }

    pub fn ranked_hosts(&self) -> Vec<String> {
        let now = now_unix_secs();
        let mut list = self
            .hosts
            .read()
            .map(|g| g.clone())
            .unwrap_or_default();
        list.retain(|h| {
            self.cooldown_until
                .get(h)
                .map(|t| *t <= now)
                .unwrap_or(true)
        });
        if list.is_empty() {
            list = self.hosts.read().map(|g| g.clone()).unwrap_or_default();
        }
        list.sort_by(|a, b| {
            let ea = self.ewma_ms.get(a).map(|v| *v).unwrap_or(250.0);
            let eb = self.ewma_ms.get(b).map(|v| *v).unwrap_or(250.0);
            ea.partial_cmp(&eb).unwrap_or(std::cmp::Ordering::Equal)
        });
        list
    }

    pub fn record_ok(&self, host: &str, latency_ms: u64) {
        let sample = latency_ms as f64;
        self.ewma_ms
            .entry(host.to_string())
            .and_modify(|v| *v = 0.7 * *v + 0.3 * sample)
            .or_insert(sample);
        self.cooldown_until.remove(host);
    }

    pub fn record_fail(&self, host: &str, cooldown_secs: u64) {
        let until = now_unix_secs().saturating_add(cooldown_secs.max(10));
        self.cooldown_until.insert(host.to_string(), until);
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ProviderHealth {
    pub id: String,
    pub label: String,
    pub state: &'static str,
    pub failures: u64,
    pub last_latency_ms: u64,
    pub streams_returned: u64,
    pub cooldown_remaining_secs: u64,
}

struct BreakerEntry {
    label: String,
    consecutive_failures: AtomicU64,
    cooldown_until: AtomicU64,
    probe_in_flight: AtomicBool,
    last_latency_ms: AtomicU64,
    streams_returned: AtomicU64,
}

/// Per-provider `Closed -> Open -> HalfOpen` circuit breaker with single-probe lock.
/// Empty `200 OK` responses reset failure counts and never trip the breaker.
pub struct ProviderMetrics {
    base_cooldown_secs: u64,
    entries: DashMap<String, Arc<BreakerEntry>>,
}

impl ProviderMetrics {
    pub fn new(base_cooldown_secs: u64) -> Self {
        Self {
            base_cooldown_secs: base_cooldown_secs.max(10),
            entries: DashMap::new(),
        }
    }

    fn get_or_create(&self, id: &str, label: &str) -> Arc<BreakerEntry> {
        self.entries
            .entry(id.to_string())
            .or_insert_with(|| {
                Arc::new(BreakerEntry {
                    label: label.to_string(),
                    consecutive_failures: AtomicU64::new(0),
                    cooldown_until: AtomicU64::new(0),
                    probe_in_flight: AtomicBool::new(false),
                    last_latency_ms: AtomicU64::new(0),
                    streams_returned: AtomicU64::new(0),
                })
            })
            .clone()
    }

    /// Returns `true` if a request may proceed. In `HalfOpen`, strictly 1 probe proceeds.
    pub fn allow_request(&self, id: &str, label: &str) -> (bool, bool) {
        let e = self.get_or_create(id, label);
        let until = e.cooldown_until.load(Ordering::Relaxed);
        if until == 0 {
            return (true, false);
        }
        let now = now_unix_secs();
        if now < until {
            return (false, false);
        }
        // Cooldown expired -> attempt single HalfOpen probe.
        if e.probe_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            (true, true)
        } else {
            (false, false)
        }
    }

    pub fn record_success(&self, id: &str, label: &str, latency_ms: u64, streams: usize) {
        let e = self.get_or_create(id, label);
        e.consecutive_failures.store(0, Ordering::Relaxed);
        e.cooldown_until.store(0, Ordering::Relaxed);
        e.probe_in_flight.store(false, Ordering::Release);
        e.last_latency_ms.store(latency_ms, Ordering::Relaxed);
        e.streams_returned
            .fetch_add(streams as u64, Ordering::Relaxed);
    }

    pub fn record_failure(
        &self,
        id: &str,
        label: &str,
        latency_ms: u64,
        http_status: Option<u16>,
        retry_after_secs: Option<u64>,
    ) {
        let e = self.get_or_create(id, label);
        e.probe_in_flight.store(false, Ordering::Release);
        e.last_latency_ms.store(latency_ms, Ordering::Relaxed);
        let fails = e.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1;

        let immediate_open = matches!(http_status, Some(401 | 403 | 429));
        if immediate_open || fails >= 3 {
            let backoff = if let Some(ra) = retry_after_secs {
                ra.clamp(10, 300)
            } else if immediate_open {
                self.base_cooldown_secs.clamp(30, 300)
            } else {
                match fails {
                    3 => 30,
                    4 => 60,
                    _ => 180,
                }
                .min(300)
            };
            e.cooldown_until
                .store(now_unix_secs().saturating_add(backoff), Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> Vec<ProviderHealth> {
        let now = now_unix_secs();
        let mut out: Vec<ProviderHealth> = self
            .entries
            .iter()
            .map(|kv| {
                let e = kv.value();
                let until = e.cooldown_until.load(Ordering::Relaxed);
                let (state, remaining) = if until == 0 {
                    ("closed", 0)
                } else if now < until {
                    ("open", until - now)
                } else {
                    ("half_open", 0)
                };
                ProviderHealth {
                    id: kv.key().clone(),
                    label: e.label.clone(),
                    state,
                    failures: e.consecutive_failures.load(Ordering::Relaxed),
                    last_latency_ms: e.last_latency_ms.load(Ordering::Relaxed),
                    streams_returned: e.streams_returned.load(Ordering::Relaxed),
                    cooldown_remaining_secs: remaining,
                }
            })
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn half_open_breaker_allows_single_probe() {
        let m = ProviderMetrics::new(30);
        m.record_failure("p1", "P1", 10, Some(429), Some(10));
        assert_eq!(m.allow_request("p1", "P1"), (false, false));

        // Force cooldown expiry
        m.entries
            .get("p1")
            .unwrap()
            .cooldown_until
            .store(now_unix_secs().saturating_sub(1), Ordering::Relaxed);

        assert_eq!(m.allow_request("p1", "P1"), (true, true));
        assert_eq!(m.allow_request("p1", "P1"), (false, false));
        m.record_success("p1", "P1", 50, 2);
        assert_eq!(m.allow_request("p1", "P1"), (true, false));
    }
}
