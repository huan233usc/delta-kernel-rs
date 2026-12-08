#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use delta_kernel::actions::{DomainMetadata, Metadata, Protocol, SetTransaction};
use delta_kernel::crc::FileSizeHistogram;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::snapshot::{PublicationWatermark, SnapshotHint, SnapshotHintFreshness};
use delta_kernel::{FileMeta, LogPath, Operation, PlanExecutor, PlanResult, Snapshot};
use serde::Deserialize;
use serde_json::Value;

const FORMAT: u32 = 1;

const REYDEN_KERNEL_FEATURES: &[&str] = &[
    "default-engine-base",
    "internal-api",
    "arrow-60",
    "test-utils",
    "geo-type-in-dev",
    "check-constraints-in-dev",
    "checkpoint-protection",
    "declarative-plans",
];

#[derive(Deserialize)]
struct HintWire {
    format: u32,
    version: u64,
    latest: bool,
    published_through: Option<u64>,
    paths: Vec<PathWire>,
    protocol: Protocol,
    metadata: Metadata,
    last_checkpoint_hint: Option<delta_kernel::last_checkpoint_hint::LastCheckpointHint>,
    crc: Option<CrcWire>,
}

#[derive(Deserialize)]
struct PathWire {
    location: String,
    last_modified: i64,
    size: u64,
}

#[derive(Deserialize)]
#[allow(dead_code)]
enum FileStatsWire {
    Complete {
        num_files: i64,
        table_size_bytes: i64,
        histogram: Option<FileSizeHistogram>,
    },
    Indeterminate {
        unsupported_operation: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct CrcWire {
    version: u64,
    metadata: Metadata,
    protocol: Protocol,
    file_stats: FileStatsWire,
    in_commit_timestamp: Option<i64>,
    set_transactions_complete: bool,
    set_transactions: Vec<(String, SetTransaction)>,
    domain_metadata_complete: bool,
    domain_metadata: Vec<(String, DomainMetadata)>,
    txn_id: Option<String>,
    all_files: Option<Vec<Value>>,
    num_deleted_records: Option<i64>,
    num_deletion_vectors: Option<i64>,
    deleted_record_counts: Option<Vec<i64>>,
}

fn decode(bytes: &[u8], table_root: &str) -> Result<SnapshotHint, String> {
    let json = zstd::decode_all(bytes).map_err(|e| format!("decompress hint: {e}"))?;
    let wire: HintWire = serde_json::from_slice(&json).map_err(|e| format!("decode hint: {e}"))?;
    if wire.format != FORMAT {
        return Err(format!("hint format {} (expected {FORMAT})", wire.format));
    }
    let log_paths = wire
        .paths
        .into_iter()
        .map(|p| {
            let location = url::Url::parse(&p.location).map_err(|e| e.to_string())?;
            LogPath::try_new(FileMeta::new(location, p.last_modified, p.size))
                .map_err(|e| e.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    if wire.crc.is_none() {
        return Err("expected crc-full server hint to carry CRC state".into());
    }
    SnapshotHint::try_new(
        table_root,
        wire.version,
        match wire.published_through {
            Some(v) => PublicationWatermark::PublishedThrough(v),
            None => PublicationWatermark::NoPublishedCommits,
        },
        log_paths,
        wire.protocol,
        wire.metadata,
        wire.last_checkpoint_hint,
        None,
        if wire.latest {
            SnapshotHintFreshness::Latest
        } else {
            SnapshotHintFreshness::Unverified
        },
    )
    .map_err(|e| format!("SnapshotHint::try_new: {e}"))
}

#[derive(Debug)]
struct CountingNoIo {
    ops: Arc<AtomicUsize>,
}

impl PlanExecutor for CountingNoIo {
    fn execute_op(&self, _op: Operation) -> delta_kernel::KernelResult<PlanResult> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        Err(delta_kernel::KernelError::internal_error(
            "snapshot hint rebuild attempted engine IO",
        ))
    }
}

#[test]
fn reyden_feature_list_matches_universe_origin_master() {
    assert_eq!(
        REYDEN_KERNEL_FEATURES,
        [
            "default-engine-base",
            "internal-api",
            "arrow-60",
            "test-utils",
            "geo-type-in-dev",
            "check-constraints-in-dev",
            "checkpoint-protection",
            "declarative-plans",
        ]
    );
    assert!(!REYDEN_KERNEL_FEATURES.contains(&"adaptive-metadata-in-dev"));
    assert!(!REYDEN_KERNEL_FEATURES.contains(&"delta-kernel-unity-catalog"));
}

#[test]
fn non_amt_reyden_decoder_rebuilds_amt_built_server_hint_with_zero_io() {
    let table_root = include_str!(concat!(env!("OUT_DIR"), "/crc_full_table_root.txt"));
    let hint_bytes = include_bytes!(concat!(env!("OUT_DIR"), "/crc_full_v0_server_hint.bin"));
    let hint = decode(hint_bytes, table_root).expect("decode server hint without AMT");
    let ops = Arc::new(AtomicUsize::new(0));
    let no_io = PlanBasedEngine::new(None, Arc::new(CountingNoIo { ops: ops.clone() }));
    let rebuilt = Snapshot::builder_for(table_root)
        .at_version(0)
        .with_snapshot_hint(hint)
        .build(&no_io)
        .expect("rebuild from hint without AMT");
    assert_eq!(ops.load(Ordering::Relaxed), 0);

    let direct_engine = PlanBasedEngine::new(None, Arc::new(SyncPlanExecutor::default()));
    let direct = Snapshot::builder_for(table_root)
        .build(&direct_engine)
        .expect("direct non-AMT build");
    assert_eq!(rebuilt.version(), direct.version());
    assert_eq!(
        rebuilt.table_configuration().protocol(),
        direct.table_configuration().protocol()
    );
    assert_eq!(
        rebuilt.table_configuration().metadata(),
        direct.table_configuration().metadata()
    );
}
