//! Shared Delta-log fixture text used by integration tests and test-only build scripts.

pub fn adaptive_metadata_protocol_commit(adaptive_metadata: bool) -> String {
    let schema = r#"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":1,\"delta.columnMapping.physicalName\":\"col-id\"}}]}"#;
    let reader_features = if adaptive_metadata {
        r#""adaptiveMetadata-preview","columnMapping","deletionVectors""#
    } else {
        r#""columnMapping","deletionVectors""#
    };
    let writer_features = if adaptive_metadata {
        r#""adaptiveMetadata-preview","columnMapping","deletionVectors","rowTracking","domainMetadata","inCommitTimestamp""#
    } else {
        r#""columnMapping","deletionVectors","rowTracking","domainMetadata","inCommitTimestamp""#
    };
    format!(
        "{{\"commitInfo\":{{\"timestamp\":1700000000000,\"inCommitTimestamp\":1700000000000,\
         \"operation\":\"CREATE TABLE\",\"txnId\":\"amt-0\"}}}}\n\
         {{\"protocol\":{{\"minReaderVersion\":3,\"minWriterVersion\":7,\
         \"readerFeatures\":[{reader_features}],\
         \"writerFeatures\":[{writer_features}]}}}}\n\
         {{\"metaData\":{{\"id\":\"adaptive-metadata-table\",\"format\":{{\"provider\":\"parquet\",\
         \"options\":{{}}}},\"schemaString\":\"{schema}\",\"partitionColumns\":[],\
         \"configuration\":{{\"delta.columnMapping.mode\":\"id\",\
         \"delta.columnMapping.maxColumnId\":\"1\",\"delta.enableDeletionVectors\":\"true\",\
         \"delta.enableRowTracking\":\"true\",\"delta.enableInCommitTimestamps\":\"true\"}},\
         \"createdTime\":1700000000000}}}}\n"
    )
}
