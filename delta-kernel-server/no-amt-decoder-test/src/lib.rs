//! Isolated no-AMT snapshot-hint decoder regression tests.
//!
//! Run this crate by itself so Cargo does not unify `adaptive-metadata-in-dev` into its
//! `delta_kernel` dependency:
//!
//! ```bash
//! CARGO_TARGET_DIR=/ephemeral/cargo-out/dks-server \
//!   cargo +1.95.0 test -p delta-kernel-server-no-amt-decoder-test
//! ```
//!
//! Running it in the same cargo invocation as `delta-kernel-server` is an intentional negative
//! check: the server crate enables AMT, Cargo unifies that feature for the shared kernel build,
//! and `non_amt_kernel_rejects_adaptive_metadata_table_at_runtime` fails.

#![cfg(test)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use delta_kernel::actions::{Add, DomainMetadata, Metadata, Protocol, SetTransaction};
use delta_kernel::crc::{
    Crc, DeletedRecordCountsHistogram, DomainMetadataState, FileSizeHistogram, FileStats,
    FileStatsState, SetTransactionState,
};
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::snapshot::{PublicationWatermark, SnapshotHint, SnapshotHintFreshness};
use delta_kernel::{FileMeta, LogPath, Operation, PlanExecutor, PlanResult, Snapshot};
use serde::Deserialize;
use serde_json::Value;

const FORMAT: u32 = 2;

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
    let crc = wire.crc.map(crc_from_wire).transpose()?.map(Arc::new);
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
        crc,
        if wire.latest {
            SnapshotHintFreshness::Latest
        } else {
            SnapshotHintFreshness::Unverified
        },
    )
    .map_err(|e| format!("SnapshotHint::try_new: {e}"))
}

fn crc_from_wire(w: CrcWire) -> Result<Crc, String> {
    let e = |e: delta_kernel::KernelError| e.to_string();
    let file_stats_state = match w.file_stats {
        FileStatsWire::Complete {
            num_files,
            table_size_bytes,
            histogram,
        } => FileStatsState::Complete(
            FileStats::try_new(num_files, table_size_bytes, histogram).map_err(e)?,
        ),
        FileStatsWire::Indeterminate {
            unsupported_operation,
        } => FileStatsState::Indeterminate {
            unsupported_operation,
        },
    };
    let set_txns: HashMap<String, SetTransaction> = w.set_transactions.into_iter().collect();
    let dms: HashMap<String, DomainMetadata> = w.domain_metadata.into_iter().collect();
    let all_files = w
        .all_files
        .map(|adds| {
            adds.into_iter()
                .map(|v| serde_json::from_value::<Add>(v).map_err(|e| format!("add: {e}")))
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;

    #[cfg(not(kernel_adaptive_metadata_unified))]
    let crc = Crc::try_from_parts(
        w.version,
        w.metadata,
        w.protocol,
        file_stats_state,
        w.in_commit_timestamp,
        if w.set_transactions_complete {
            SetTransactionState::Complete(set_txns)
        } else {
            SetTransactionState::Partial(set_txns)
        },
        if w.domain_metadata_complete {
            DomainMetadataState::Complete(dms)
        } else {
            DomainMetadataState::Partial(dms)
        },
        w.txn_id,
        all_files,
        w.num_deleted_records,
        w.num_deletion_vectors,
        w.deleted_record_counts
            .map(DeletedRecordCountsHistogram::try_new)
            .transpose()
            .map_err(e)?,
    );
    #[cfg(kernel_adaptive_metadata_unified)]
    let crc = Crc::try_from_parts(
        w.version,
        w.metadata,
        w.protocol,
        file_stats_state,
        w.in_commit_timestamp,
        if w.set_transactions_complete {
            SetTransactionState::Complete(set_txns)
        } else {
            SetTransactionState::Partial(set_txns)
        },
        if w.domain_metadata_complete {
            DomainMetadataState::Complete(dms)
        } else {
            DomainMetadataState::Partial(dms)
        },
        w.txn_id,
        all_files,
        w.num_deleted_records,
        w.num_deletion_vectors,
        w.deleted_record_counts
            .map(DeletedRecordCountsHistogram::try_new)
            .transpose()
            .map_err(e)?,
        None,
    );
    crc.map_err(e)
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

struct Case {
    name: &'static str,
    table_root: &'static str,
    hint_bytes: &'static [u8],
    version: u64,
    catalog_tail: &'static [&'static str],
    max_catalog_version: Option<u64>,
    expect_crc: bool,
    expect_checkpoint: bool,
}

fn log_path_for(table_root: &str, rel: &str) -> LogPath {
    let location = url::Url::parse(table_root)
        .expect("table root URL")
        .join("_delta_log/")
        .expect("delta log URL")
        .join(rel)
        .expect("log tail URL");
    let path = location.to_file_path().expect("file URL");
    let meta = std::fs::metadata(&path).expect("log tail file metadata");
    let modified = meta
        .modified()
        .expect("mtime")
        .duration_since(std::time::UNIX_EPOCH)
        .expect("mtime after epoch")
        .as_millis() as i64;
    LogPath::try_new(FileMeta::new(location, modified, meta.len())).expect("valid delta log path")
}

fn direct_snapshot(case: &Case) -> delta_kernel::SnapshotRef {
    let direct_engine = PlanBasedEngine::new(None, Arc::new(SyncPlanExecutor::default()));
    let mut builder = Snapshot::builder_for(case.table_root);
    if case.catalog_tail.is_empty() {
        builder = builder.at_version(case.version);
    } else {
        builder = builder.with_log_tail(
            case.catalog_tail
                .iter()
                .map(|rel| log_path_for(case.table_root, rel))
                .collect(),
        );
    }
    if let Some(max_catalog_version) = case.max_catalog_version {
        builder = builder.with_max_catalog_version(max_catalog_version);
    }
    builder.build(&direct_engine).expect("direct non-AMT build")
}

fn assert_rebuilds_with_zero_io(case: Case) {
    let hint = decode(case.hint_bytes, case.table_root).expect("decode server hint without AMT");
    let ops = Arc::new(AtomicUsize::new(0));
    let no_io = PlanBasedEngine::new(None, Arc::new(CountingNoIo { ops: ops.clone() }));
    let rebuilt = Snapshot::builder_for(case.table_root)
        .at_version(case.version)
        .with_snapshot_hint(hint)
        .build(&no_io)
        .expect("rebuild from hint without AMT");
    assert_eq!(ops.load(Ordering::Relaxed), 0, "{}: zero IO", case.name);

    let direct = direct_snapshot(&case);
    assert_eq!(
        rebuilt.version(),
        direct.version(),
        "{}: version",
        case.name
    );
    assert_eq!(
        rebuilt.table_configuration().protocol(),
        direct.table_configuration().protocol(),
        "{}: protocol",
        case.name
    );
    assert_eq!(
        rebuilt.table_configuration().metadata(),
        direct.table_configuration().metadata(),
        "{}: metadata",
        case.name
    );
    assert_eq!(
        rebuilt.log_segment(),
        direct.log_segment(),
        "{}: log segment",
        case.name
    );
    assert_eq!(
        rebuilt.crc_at_version(),
        direct.crc_at_version(),
        "{}: CRC",
        case.name
    );
    assert_eq!(
        rebuilt.crc_at_version().is_some(),
        case.expect_crc,
        "{}: expected CRC presence",
        case.name
    );
    assert_eq!(
        rebuilt.log_segment().checkpoint_version.is_some(),
        case.expect_checkpoint,
        "{}: expected checkpoint presence",
        case.name
    );
}

#[test]
fn non_amt_kernel_rejects_adaptive_metadata_table_at_runtime() {
    let table_root = include_str!(concat!(
        env!("OUT_DIR"),
        "/adaptive_metadata_table_root.txt"
    ));
    let engine = PlanBasedEngine::new(None, Arc::new(SyncPlanExecutor::default()));
    let result = Snapshot::builder_for(table_root)
        .at_version(0)
        .build(&engine);
    match result {
        Ok(_) => panic!("kernel accepted adaptiveMetadata-preview; AMT was unified into this test"),
        Err(e) => {
            let message = e.to_string();
            assert!(
                message.contains("adaptiveMetadata")
                    || message.contains("Unsupported")
                    || message.contains("unsupported"),
                "unexpected AMT rejection error: {message}"
            );
        }
    }
}

#[test]
fn non_amt_reyden_decoder_rebuilds_amt_built_server_hints_with_zero_io() {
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

    assert_rebuilds_with_zero_io(Case {
        name: "crc-full",
        table_root: include_str!(concat!(env!("OUT_DIR"), "/crc_full_table_root.txt")),
        hint_bytes: include_bytes!(concat!(env!("OUT_DIR"), "/crc_full_v0_server_hint.bin")),
        version: 0,
        catalog_tail: &[],
        max_catalog_version: None,
        expect_crc: true,
        expect_checkpoint: false,
    });
    assert_rebuilds_with_zero_io(Case {
        name: "checkpointed-with-last-checkpoint",
        table_root: include_str!(concat!(env!("OUT_DIR"), "/checkpointed_table_root.txt")),
        hint_bytes: include_bytes!(concat!(env!("OUT_DIR"), "/checkpointed_v5_server_hint.bin")),
        version: 5,
        catalog_tail: &[],
        max_catalog_version: None,
        expect_crc: true,
        expect_checkpoint: true,
    });
    assert_rebuilds_with_zero_io(Case {
        name: "catalog-managed-published-tail",
        table_root: include_str!(concat!(env!("OUT_DIR"), "/catalog_managed_table_root.txt")),
        hint_bytes: include_bytes!(concat!(
            env!("OUT_DIR"),
            "/catalog_managed_v2_server_hint.bin"
        )),
        version: 2,
        catalog_tail: &["00000000000000000001.json", "00000000000000000002.json"],
        max_catalog_version: Some(2),
        expect_crc: false,
        expect_checkpoint: false,
    });
}
