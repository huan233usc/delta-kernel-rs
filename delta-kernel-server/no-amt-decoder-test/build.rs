use std::path::PathBuf;
use std::sync::Arc;

use delta_kernel::Snapshot;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::engine::sync::plan::SyncPlanExecutor;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let table = manifest
        .join("../../kernel/tests/data/crc-full")
        .canonicalize()?;
    println!("cargo:rerun-if-changed={}", table.display());
    let table_root = url::Url::from_directory_path(&table)
        .map_err(|_| format!("not a directory URL: {}", table.display()))?
        .to_string();
    let engine = PlanBasedEngine::new(None, Arc::new(SyncPlanExecutor::default()));
    let snapshot = Snapshot::builder_for(&table_root).build(&engine)?;
    let hint = delta_kernel_server::hint::encode(&snapshot, &table_root)?;

    let out = PathBuf::from(std::env::var("OUT_DIR")?);
    std::fs::write(out.join("crc_full_v0_server_hint.bin"), hint)?;
    std::fs::write(out.join("crc_full_table_root.txt"), table_root)?;
    Ok(())
}
