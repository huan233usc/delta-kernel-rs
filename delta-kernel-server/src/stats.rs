//! Process-wide counters (exposed through `GetDebugStats`) and injected faults (`InjectFault`).

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use crate::proto;

#[derive(Default)]
pub struct ServerCounters {
    /// Snapshot builds (full or incremental) started. A path-based latest re-listing counts here
    /// only once it turns out to be a build (new commits, or a failure); one that resolves to
    /// `CACHE_HIT` counts in `latest_renewals` instead.
    pub builds_started: AtomicI64,
    /// Path-based latest re-listings that found no new commit and renewed the cached instance.
    pub latest_renewals: AtomicI64,
    /// In-process only (not on the wire): path-based latest re-listings started; lets tests wait
    /// for a re-listing before it is known to be a build or a renewal.
    pub latest_relists_started: AtomicI64,
    /// Requests that joined an in-flight build instead of starting one.
    pub builds_coalesced: AtomicI64,
    /// Op sends to client streams (a handed-over op counts once per stream it was sent to).
    pub ops_issued_total: AtomicI64,
    /// Ops executed on the server (SPEC v9).
    pub ops_local_total: AtomicI64,
    /// In-process only (not on the wire): per-item `FileNotFound` results of server-side ops.
    pub local_not_found_items: AtomicI64,
    /// In-process only: listing entries the server dropped while applying a `ListingHint`.
    pub listing_items_dropped: AtomicI64,
    /// v10 L2 snapshot lookups of builds that L1 missed (on the wire as `l2_hits` / `l2_misses`).
    /// A hit rebuilt the native snapshot from the stored hint with zero ops.
    pub l2_hits: AtomicI64,
    pub l2_misses: AtomicI64,
    /// In-process only: L2 plan lookups of plans L1 missed.
    pub l2_plan_hits: AtomicI64,
    pub l2_plan_misses: AtomicI64,
    /// In-process only: plans not written to L2 because their compressed form exceeds 4 MiB.
    pub l2_plans_too_large: AtomicI64,
    /// In-process only: builds whose snapshot hint did not round-trip (L2 holds info only).
    pub l2_hint_unencodable: AtomicI64,
    /// In-process only: builds that found the L2 lock held by another replica and waited.
    pub l2_lock_waits: AtomicI64,
    /// In-process only: requests authorized by an L2 `authz` entry instead of a UC call.
    pub l2_authz_hits: AtomicI64,
    /// In-process only: failed L2 calls (each treated as a miss).
    pub l2_errors: AtomicI64,
    /// In-process only (SPEC v12.1): latest renewals handed to the background L2 writer as a new
    /// key, merged into a pending one, dropped because the queue was full, and written.
    pub l2_renewals_queued: AtomicI64,
    pub l2_renewals_coalesced: AtomicI64,
    pub l2_renewals_dropped: AtomicI64,
    pub l2_renewals_written: AtomicI64,
    /// In-process only: GetScanPlan refs naming this server instance.
    pub ref_same_instance: AtomicI64,
    cache: Mutex<CacheCounters>,
}

#[derive(Clone, Debug, Default)]
pub struct CacheCounterSnapshot {
    pub plan_hits_by_engine: HashMap<String, i64>,
    pub plan_misses_by_engine: HashMap<String, i64>,
    pub cross_engine_plan_hits: i64,
    pub cross_engine_plan_joins: i64,
    pub snapshot_hits_by_engine: HashMap<String, i64>,
    pub snapshot_misses_by_engine: HashMap<String, i64>,
    pub cross_engine_snapshot_hits: i64,
}

#[derive(Default)]
struct CacheCounters {
    plan_hits_by_engine: HashMap<String, i64>,
    plan_misses_by_engine: HashMap<String, i64>,
    cross_engine_plan_hits: i64,
    cross_engine_plan_joins: i64,
    snapshot_hits_by_engine: HashMap<String, i64>,
    snapshot_misses_by_engine: HashMap<String, i64>,
    cross_engine_snapshot_hits: i64,
}

impl ServerCounters {
    pub fn record_plan_hit(&self, engine: &str, creator_engine: &str) {
        let mut cache = self.cache.lock().unwrap();
        *cache
            .plan_hits_by_engine
            .entry(engine_name(engine))
            .or_default() += 1;
        if !creator_engine.is_empty() && creator_engine != engine {
            cache.cross_engine_plan_hits += 1;
        }
    }

    pub fn record_plan_miss(&self, engine: &str) {
        *self
            .cache
            .lock()
            .unwrap()
            .plan_misses_by_engine
            .entry(engine_name(engine))
            .or_default() += 1;
    }

    pub fn record_plan_coalesced_miss(&self, engine: &str, creator_engine: &str) {
        let mut cache = self.cache.lock().unwrap();
        *cache
            .plan_misses_by_engine
            .entry(engine_name(engine))
            .or_default() += 1;
        if !creator_engine.is_empty() && creator_engine != engine {
            cache.cross_engine_plan_joins += 1;
        }
    }

    pub fn record_snapshot_hit(&self, engine: &str, creator_engine: &str) {
        let mut cache = self.cache.lock().unwrap();
        *cache
            .snapshot_hits_by_engine
            .entry(engine_name(engine))
            .or_default() += 1;
        if !creator_engine.is_empty() && creator_engine != engine {
            cache.cross_engine_snapshot_hits += 1;
        }
    }

    pub fn record_snapshot_miss(&self, engine: &str) {
        *self
            .cache
            .lock()
            .unwrap()
            .snapshot_misses_by_engine
            .entry(engine_name(engine))
            .or_default() += 1;
    }

    pub fn cache_snapshot(&self) -> CacheCounterSnapshot {
        let cache = self.cache.lock().unwrap();
        CacheCounterSnapshot {
            plan_hits_by_engine: cache.plan_hits_by_engine.clone(),
            plan_misses_by_engine: cache.plan_misses_by_engine.clone(),
            cross_engine_plan_hits: cache.cross_engine_plan_hits,
            cross_engine_plan_joins: cache.cross_engine_plan_joins,
            snapshot_hits_by_engine: cache.snapshot_hits_by_engine.clone(),
            snapshot_misses_by_engine: cache.snapshot_misses_by_engine.clone(),
            cross_engine_snapshot_hits: cache.cross_engine_snapshot_hits,
        }
    }
}

fn engine_name(engine: &str) -> String {
    if engine.is_empty() {
        "unknown".into()
    } else {
        engine.to_string()
    }
}

/// One-shot faults armed through `InjectFault`. Each fault fires at most once and is then cleared.
#[derive(Default)]
pub struct Faults {
    inner: Mutex<FaultState>,
    /// In-process test hook: sleep before every server-side IO op. Not on the wire.
    local_io_delay_ms: AtomicU64,
}

#[derive(Default)]
struct FaultState {
    delay_before_response_ms: i64,
    /// `Some((n, mid_op))`: break the stream that is about to carry its (n+1)-th op.
    stream_fault: Option<(i32, bool)>,
}

impl Faults {
    /// Sets the in-process local-IO delay (tests only; `0` disables).
    pub fn set_local_io_delay(&self, delay: Duration) {
        self.local_io_delay_ms
            .store(delay.as_millis() as u64, Ordering::Relaxed);
    }

    pub fn local_io_delay(&self) -> Duration {
        Duration::from_millis(self.local_io_delay_ms.load(Ordering::Relaxed))
    }

    /// Replaces the armed faults. An all-zero spec disarms everything.
    pub fn arm(&self, spec: &proto::FaultSpec) {
        let mut st = self.inner.lock().unwrap();
        st.delay_before_response_ms = spec.delay_before_response_ms.max(0);
        st.stream_fault = (spec.fail_after_n_ops > 0 || spec.kill_stream_mid_op)
            .then_some((spec.fail_after_n_ops.max(0), spec.kill_stream_mid_op));
    }

    /// Consumes the response delay, if armed.
    pub fn take_response_delay_ms(&self) -> i64 {
        std::mem::take(&mut self.inner.lock().unwrap().delay_before_response_ms)
    }

    /// Called before a stream that has already carried `ops_before` ops sends another one.
    ///
    /// Returns `Some(false)` to close the stream before sending (the op was never delivered),
    /// `Some(true)` to send the op and then close the stream while it is in flight, and `None` to
    /// proceed normally.
    pub fn take_stream_fault(&self, ops_before: i32) -> Option<bool> {
        let mut st = self.inner.lock().unwrap();
        match st.stream_fault {
            Some((n, mid_op)) if n == ops_before => {
                st.stream_fault = None;
                Some(mid_op)
            }
            _ => None,
        }
    }
}
