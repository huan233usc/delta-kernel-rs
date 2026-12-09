use std::path::PathBuf;
use std::sync::Arc;

use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::{FileMeta, LogPath, Snapshot};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rustc-check-cfg=cfg(kernel_adaptive_metadata_unified)");
    if cargo_invocation_unifies_server_kernel() {
        println!("cargo:rustc-cfg=kernel_adaptive_metadata_unified");
    }

    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let out = PathBuf::from(std::env::var("OUT_DIR")?);
    let engine = PlanBasedEngine::new(None, Arc::new(SyncPlanExecutor::default()));

    encode_path_fixture(
        &manifest,
        &out,
        &engine,
        "crc-full",
        "crc_full_table_root.txt",
        "crc_full_v0_server_hint.bin",
    )?;
    encode_path_fixture(
        &manifest,
        &out,
        &engine,
        "v2-classic-parquet-struct-stats-only",
        "checkpointed_table_root.txt",
        "checkpointed_v5_server_hint.bin",
    )?;

    let catalog_root = write_catalog_managed_table(&out)?;
    let catalog_root_url = table_root_url(&catalog_root)?;
    let catalog_tail = ["00000000000000000001.json", "00000000000000000002.json"]
        .into_iter()
        .map(|rel| log_path_for(&catalog_root_url, rel))
        .collect::<Result<Vec<_>, _>>()?;
    let catalog_snapshot = Snapshot::builder_for(&catalog_root_url)
        .with_log_tail(catalog_tail)
        .with_max_catalog_version(2)
        .build(&engine)?;
    let catalog_hint = delta_kernel_server::hint::encode(&catalog_snapshot, &catalog_root_url)?;
    std::fs::write(out.join("catalog_managed_v2_server_hint.bin"), catalog_hint)?;
    std::fs::write(out.join("catalog_managed_table_root.txt"), catalog_root_url)?;

    let adaptive_root = write_adaptive_metadata_table(&out)?;
    std::fs::write(
        out.join("adaptive_metadata_table_root.txt"),
        table_root_url(&adaptive_root)?,
    )?;
    Ok(())
}

fn cargo_invocation_unifies_server_kernel() -> bool {
    std::env::consts::OS == "linux"
        && ancestor_cmdlines().iter().any(|args| {
            args.iter()
                .any(|arg| arg == "--workspace" || arg == "--all")
                || args.windows(2).any(|w| {
                    matches!(w[0].as_str(), "-p" | "--package") && w[1] == "delta-kernel-server"
                })
                || args.iter().any(|arg| {
                    matches!(
                        arg.as_str(),
                        "-p=delta-kernel-server" | "--package=delta-kernel-server"
                    )
                })
        })
}

fn ancestor_cmdlines() -> Vec<Vec<String>> {
    let mut out = Vec::new();
    let mut pid = std::process::id();
    for _ in 0..12 {
        let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
        if !cmdline.is_empty() {
            out.push(
                cmdline
                    .split(|b| *b == 0)
                    .filter(|part| !part.is_empty())
                    .map(|part| String::from_utf8_lossy(part).into_owned())
                    .collect(),
            );
        }
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
        let Some(ppid) = status.lines().find_map(|line| {
            line.strip_prefix("PPid:")
                .and_then(|value| value.trim().parse::<u32>().ok())
        }) else {
            break;
        };
        if ppid == 0 || ppid == pid {
            break;
        }
        pid = ppid;
    }
    out
}

fn encode_path_fixture(
    manifest: &std::path::Path,
    out: &std::path::Path,
    engine: &PlanBasedEngine,
    fixture: &str,
    root_file: &str,
    hint_file: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let table = manifest
        .join("../../kernel/tests/data")
        .join(fixture)
        .canonicalize()?;
    println!("cargo:rerun-if-changed={}", table.display());
    let table_root = table_root_url(&table)?;
    let snapshot = Snapshot::builder_for(&table_root).build(engine)?;
    let hint = delta_kernel_server::hint::encode(&snapshot, &table_root)?;
    std::fs::write(out.join(hint_file), hint)?;
    std::fs::write(out.join(root_file), table_root)?;
    Ok(())
}

fn table_root_url(table: &std::path::Path) -> Result<String, Box<dyn std::error::Error>> {
    url::Url::from_directory_path(table)
        .map_err(|_| format!("not a directory URL: {}", table.display()).into())
        .map(|url| url.to_string())
}

fn log_path_for(table_root: &str, rel: &str) -> Result<LogPath, Box<dyn std::error::Error>> {
    let location = url::Url::parse(table_root)?
        .join("_delta_log/")?
        .join(rel)?;
    let path = location
        .to_file_path()
        .map_err(|_| format!("not a file URL: {location}"))?;
    let meta = std::fs::metadata(&path)?;
    let modified = meta
        .modified()?
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    LogPath::try_new(FileMeta::new(location, modified, meta.len()))
        .map_err(|e| format!("log path {rel}: {e}").into())
}

const CM_V0: &str = r#"{"commitInfo":{"timestamp":1700000000000,"inCommitTimestamp":1700000000000,"operation":"CREATE TABLE","txnId":"cm-0"}}
{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["catalogManaged"],"writerFeatures":["catalogManaged","inCommitTimestamp"]}}
{"metaData":{"id":"5fba94ed-9794-4965-ba6e-6ee3c0d22af9","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{"delta.enableInCommitTimestamps":"true","io.unitycatalog.tableId":"cm-table"},"createdTime":1700000000000}}
"#;

fn cm_commit(version: i64) -> String {
    let ts = 1_700_000_000_000 + version * 1000;
    format!(
        "{{\"commitInfo\":{{\"timestamp\":{ts},\"inCommitTimestamp\":{ts},\
         \"operation\":\"WRITE\",\"txnId\":\"cm-{version}\"}}}}\n\
         {{\"add\":{{\"path\":\"file_{version}.parquet\",\"partitionValues\":{{}},\"size\":1234,\
         \"modificationTime\":{ts},\"dataChange\":true,\"stats\":\"{{\\\"numRecords\\\":1}}\"}}}}\n"
    )
}

fn write_catalog_managed_table(
    out: &std::path::Path,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let root = out.join("catalog_managed_table");
    let log = root.join("_delta_log");
    std::fs::create_dir_all(log.join("_staged_commits"))?;
    std::fs::write(log.join("00000000000000000000.json"), CM_V0)?;
    for version in [1, 2] {
        std::fs::write(log.join(format!("{version:020}.json")), cm_commit(version))?;
    }
    Ok(root.canonicalize()?)
}

fn write_adaptive_metadata_table(
    out: &std::path::Path,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let root = out.join("adaptive_metadata_table");
    let log = root.join("_delta_log");
    std::fs::create_dir_all(&log)?;
    let schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":1,\"delta.columnMapping.physicalName\":\"col-id\"}}]}"#;
    let commit = format!(
        "{{\"commitInfo\":{{\"timestamp\":1700000000000,\"inCommitTimestamp\":1700000000000,\
         \"operation\":\"CREATE TABLE\",\"txnId\":\"amt-0\"}}}}\n\
         {{\"protocol\":{{\"minReaderVersion\":3,\"minWriterVersion\":7,\
         \"readerFeatures\":[\"adaptiveMetadata-preview\",\"columnMapping\",\"deletionVectors\"],\
         \"writerFeatures\":[\"adaptiveMetadata-preview\",\"columnMapping\",\"deletionVectors\",\
         \"rowTracking\",\"domainMetadata\",\"inCommitTimestamp\"]}}}}\n\
         {{\"metaData\":{{\"id\":\"adaptive-metadata-table\",\"format\":{{\"provider\":\"parquet\",\
         \"options\":{{}}}},\"schemaString\":\"{schema}\",\"partitionColumns\":[],\
         \"configuration\":{{\"delta.columnMapping.mode\":\"id\",\
         \"delta.columnMapping.maxColumnId\":\"1\",\"delta.enableDeletionVectors\":\"true\",\
         \"delta.enableRowTracking\":\"true\",\"delta.enableInCommitTimestamps\":\"true\"}},\
         \"createdTime\":1700000000000}}}}\n"
    );
    std::fs::write(log.join("00000000000000000000.json"), commit)?;
    Ok(root.canonicalize()?)
}
