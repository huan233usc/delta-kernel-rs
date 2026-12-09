//! Metadata scan plan generation for one [`proto::ScanPlanSpec`].

use delta_kernel::expressions::ColumnName;
use delta_kernel::plans::proto::plan as proto_plan;
use delta_kernel::scan::{PartitionValuesOptions, StatsOptions};
use delta_kernel::schema::{DataType, PrimitiveType, StructType};
use delta_kernel::{Engine, KernelError, SnapshotRef};
use prost::Message as _;

use crate::errors::{root_kernel_error, to_wire_kernel_error};
use crate::proto::{self, scan_plan_result, stats_options};

/// Canonical cache key of a spec. The message has no map fields, so prost's encoding is stable.
pub fn spec_key(spec: &proto::ScanPlanSpec) -> Vec<u8> {
    spec.encode_to_vec()
}

fn sorted_unique_columns(columns: &mut Vec<proto::ColumnPath>) {
    columns.sort_by(|a, b| a.parts.cmp(&b.parts));
    columns.dedup_by(|a, b| a.parts == b.parts);
}

fn data_type_contains_variant(data_type: &DataType) -> bool {
    match data_type {
        DataType::Variant(_) => true,
        DataType::Struct(s) | DataType::File(s) => schema_contains_variant(s),
        DataType::Array(a) => data_type_contains_variant(a.element_type()),
        DataType::Map(m) => {
            data_type_contains_variant(m.key_type()) || data_type_contains_variant(m.value_type())
        }
        DataType::Primitive(_) => false,
    }
}

fn schema_contains_variant(schema: &StructType) -> bool {
    schema
        .fields()
        .any(|field| data_type_contains_variant(field.data_type()))
}

fn data_type_contains_geometry(data_type: &DataType) -> bool {
    match data_type {
        DataType::Primitive(PrimitiveType::Geometry(_) | PrimitiveType::Geography(_)) => true,
        DataType::Struct(s) | DataType::File(s) => schema_contains_geometry(s),
        DataType::Array(a) => data_type_contains_geometry(a.element_type()),
        DataType::Map(m) => {
            data_type_contains_geometry(m.key_type()) || data_type_contains_geometry(m.value_type())
        }
        DataType::Primitive(_) | DataType::Variant(_) => false,
    }
}

fn schema_contains_geometry(schema: &StructType) -> bool {
    schema
        .fields()
        .any(|field| data_type_contains_geometry(field.data_type()))
}

fn schema_has_timestamp_partition(schema: &StructType, partition_columns: &[String]) -> bool {
    partition_columns.iter().any(|name| {
        schema.field(name).is_some_and(|field| {
            matches!(
                field.data_type(),
                DataType::Primitive(PrimitiveType::Timestamp)
            )
        })
    })
}

#[derive(Clone, Debug)]
pub struct SchemaFacts {
    pub has_variant: bool,
    pub has_geometry: bool,
    pub has_partition_columns: bool,
    pub has_timestamp_partition: bool,
}

pub fn schema_facts_for_snapshot(info: &proto::SnapshotInfo) -> Result<SchemaFacts, String> {
    let metadata = info
        .metadata
        .as_ref()
        .ok_or_else(|| "SnapshotInfo.metadata is required to normalize ScanPlanSpec".to_string())?;
    let schema: StructType = serde_json::from_str(&metadata.schema_string)
        .map_err(|e| format!("parse SnapshotInfo.metadata.schema_string: {e}"))?;
    Ok(SchemaFacts {
        has_variant: schema_contains_variant(&schema),
        has_geometry: schema_contains_geometry(&schema),
        has_partition_columns: !metadata.partition_columns.is_empty(),
        has_timestamp_partition: schema_has_timestamp_partition(
            &schema,
            &metadata.partition_columns,
        ),
    })
}

fn validate_timestamp_timezone(value: &str) -> Result<(), String> {
    if value == "Z" {
        return Ok(());
    }
    let valid = if value.starts_with(['+', '-']) {
        valid_normalized_fixed_offset(value)
    } else {
        value.parse::<chrono_tz::Tz>().is_ok()
    };
    valid
        .then_some(())
        .ok_or_else(|| format!("Invalid timestamp timezone: {value}"))
}

fn valid_normalized_fixed_offset(value: &str) -> bool {
    let Some(sign) = value.as_bytes().first() else {
        return false;
    };
    if !matches!(sign, b'+' | b'-') {
        return false;
    }
    let Some(rest) = value.get(1..) else {
        return false;
    };
    let mut components = rest.split(':');
    let Some(hours) = components.next().and_then(parse_two_digits) else {
        return false;
    };
    let Some(minutes) = components.next().and_then(parse_two_digits) else {
        return false;
    };
    let seconds = match components.next() {
        Some(component) => match parse_two_digits(component) {
            Some(seconds) => seconds,
            None => return false,
        },
        None => 0,
    };
    components.next().is_none()
        && hours <= 18
        && minutes <= 59
        && seconds <= 59
        && (hours != 18 || (minutes == 0 && seconds == 0))
}

fn parse_two_digits(value: &str) -> Option<i32> {
    let [tens, ones] = value.as_bytes() else {
        return None;
    };
    (tens.is_ascii_digit() && ones.is_ascii_digit())
        .then(|| i32::from(*tens - b'0') * 10 + i32::from(*ones - b'0'))
}

/// Snapshot-aware canonical form of a scan spec. This form drives both cache keys and plan
/// compilation, so equal keys imply equal compiled plans for the same snapshot.
pub fn normalize_spec_for_snapshot(
    spec: &proto::ScanPlanSpec,
    info: &proto::SnapshotInfo,
) -> Result<proto::ScanPlanSpec, String> {
    let facts = schema_facts_for_snapshot(info)?;
    normalize_spec_with_facts(spec, &facts)
}

pub fn normalize_spec_with_facts(
    spec: &proto::ScanPlanSpec,
    facts: &SchemaFacts,
) -> Result<proto::ScanPlanSpec, String> {
    let mut normalized = spec.clone();
    let stats = normalized
        .stats
        .get_or_insert_with(proto::StatsOptions::default);
    sorted_unique_columns(&mut stats.extra_indexed_columns);
    sorted_unique_columns(&mut stats.requested_columns);
    match stats_options::Kind::try_from(stats.kind) {
        Ok(stats_options::Kind::JsonOnly) => {
            stats.extra_indexed_columns.clear();
            stats.requested_columns.clear();
        }
        Ok(stats_options::Kind::AllStructWithExtraIndexed) => {
            stats.requested_columns.clear();
            if !facts.has_variant {
                stats.variant_min_max = false;
            }
            if !facts.has_geometry {
                stats.geometry_min_max = false;
            }
        }
        Ok(stats_options::Kind::StructColumns) => {
            stats.extra_indexed_columns.clear();
            if !facts.has_variant {
                stats.variant_min_max = false;
            }
            if !facts.has_geometry {
                stats.geometry_min_max = false;
            }
        }
        Err(_) => {}
    }
    if facts.has_partition_columns
        && let Some(tz) = normalized.timestamp_timezone.as_deref()
    {
        validate_timestamp_timezone(tz)?;
    }
    if !facts.has_timestamp_partition {
        normalized.timestamp_timezone = None;
    }
    Ok(normalized)
}

pub fn unsupported_plan_result(
    message: String,
    kernel_error: Option<proto::KernelError>,
) -> proto::ScanPlanResult {
    proto::ScanPlanResult {
        result: Some(scan_plan_result::Result::Unsupported(proto::Error {
            code: proto::error::Code::Unsupported as i32,
            message,
            retryable: false,
            kernel_error,
        })),
        cache_hit: false,
    }
}

/// Kernel scan options for a spec.
pub fn scan_options(
    spec: &proto::ScanPlanSpec,
) -> Result<(StatsOptions, PartitionValuesOptions), String> {
    let stats = spec.stats.clone().unwrap_or_default();
    let variant_min_max = stats.variant_min_max;
    let geometry_min_max = stats.geometry_min_max;
    let stats = match stats_options::Kind::try_from(stats.kind) {
        Ok(stats_options::Kind::JsonOnly) => StatsOptions::json_only(),
        Ok(stats_options::Kind::AllStructWithExtraIndexed) => {
            StatsOptions::all_struct_with_extra_indexed(
                stats
                    .extra_indexed_columns
                    .into_iter()
                    .map(|c| ColumnName::new(c.parts))
                    .collect(),
            )
        }
        Ok(stats_options::Kind::StructColumns) => StatsOptions::struct_columns(
            stats
                .requested_columns
                .into_iter()
                .map(|c| ColumnName::new(c.parts))
                .collect(),
        ),
        Err(_) => return Err(format!("unknown StatsOptions.Kind {}", stats.kind)),
    };
    let stats = stats
        .with_variant_min_max_stats(variant_min_max)
        .with_geometry_min_max_stats(geometry_min_max);
    let partition = match proto::PartitionValuesMode::try_from(spec.partition_values) {
        Ok(proto::PartitionValuesMode::WithStruct) => PartitionValuesOptions::with_struct(),
        Err(_) => {
            return Err(format!(
                "unknown PartitionValuesMode {}",
                spec.partition_values
            ));
        }
    };
    let partition = match &spec.timestamp_timezone {
        Some(tz) => partition.with_timestamp_timezone(tz.clone()),
        None => partition,
    };
    Ok((stats, partition))
}

/// Result of generating one plan: a per-plan outcome, or a kernel error that fails the request.
pub enum PlanOutcome {
    Result(proto::ScanPlanResult),
    Failed(KernelError),
}

/// Builds the scan for `spec` and returns its declarative metadata plan, encoded.
///
/// Kernel `Unsupported` errors (TIMESTAMP partitions with a timezone, adaptive-metadata checkpoint
/// actions) become a per-plan `unsupported` result so the client can fall back for that plan only.
pub fn generate_plan(
    snapshot: &SnapshotRef,
    spec: &proto::ScanPlanSpec,
    engine: &dyn Engine,
) -> PlanOutcome {
    let (stats, partition) = match scan_options(spec) {
        Ok(opts) => opts,
        Err(message) => return PlanOutcome::Result(unsupported_plan_result(message, None)),
    };
    let result = snapshot
        .clone()
        .scan_builder()
        .with_stats(stats)
        .with_partition_values(partition)
        .build()
        .and_then(|scan| scan.declarative_metadata_scan_plan(engine));
    match result {
        Ok(Some(plan)) => PlanOutcome::Result(proto::ScanPlanResult {
            result: Some(scan_plan_result::Result::Plan(
                proto_plan::Plan::from(&plan).encode_to_vec(),
            )),
            cache_hit: false,
        }),
        Ok(None) => PlanOutcome::Result(proto::ScanPlanResult {
            result: Some(scan_plan_result::Result::Empty(proto::StaticallyEmpty {})),
            cache_hit: false,
        }),
        Err(e) if matches!(root_kernel_error(&e), KernelError::Unsupported(_)) => {
            PlanOutcome::Result(unsupported_plan_result(
                e.to_string(),
                Some(to_wire_kernel_error(root_kernel_error(&e))),
            ))
        }
        Err(e) => PlanOutcome::Failed(e),
    }
}
