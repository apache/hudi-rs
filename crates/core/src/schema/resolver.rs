/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
use crate::avro_to_arrow::to_arrow_schema;
use crate::config::table::BaseFileFormatValue;
use crate::config::table::HudiTableConfig;
use crate::error::{CoreError, Result};
#[cfg(feature = "lance")]
use crate::file_group::base_file::lance::LanceBaseFileReader;
use crate::file_group::base_file::parquet::ParquetBaseFileReader;
use crate::metadata::commit::HoodieCommitMetadata;
use crate::schema::avro_names::resolve_null_namespace_references;
use crate::schema::{prepend_meta_fields, prepend_meta_fields_to_avro_schema_str};
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::storage::util::join_path_segments;
use crate::table::Table;
use crate::table::partition::dropped_partition_fields;
use apache_avro::schema::Schema as AvroSchema;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use serde_json::{Map, Value};
use std::sync::Arc;

/// Resolves the data [`arrow_schema::Schema`] for a given Hudi table, without Hudi meta fields.
///
/// The resolution process follows these steps:
/// 1. Try to get the schema from the timeline (commit metadata or base file).
/// 2. Fall back to [`HudiTableConfig::CreateSchema`] from `hoodie.properties`.
///
/// A table that leaves its partition columns out of the data files
/// (`hoodie.datasource.write.drop.partition.columns`) records its schema without
/// them, so they are appended here; see [`append_dropped_partition_fields`].
pub async fn resolve_data_schema(table: &Table) -> Result<Schema> {
    let schema = match table.get_timeline().get_latest_schema().await {
        Ok(schema) => schema,
        Err(CoreError::TimelineNoCommit) => resolve_data_schema_from_create_schema(table)?,
        Err(e) => return Err(name_metadata_table(table, e)),
    };
    Ok(append_dropped_partition_fields(
        schema,
        &dropped_partition_fields(&table.hudi_configs)?,
    ))
}

/// Resolves the [`arrow_schema::Schema`] for a given Hudi table, with Hudi meta fields prepended.
pub async fn resolve_schema(table: &Table) -> Result<Schema> {
    let data_schema = resolve_data_schema(table).await?;
    prepend_meta_fields(SchemaRef::new(data_schema))
}

/// Resolves the [`apache_avro::schema::Schema`] as a [`String`] for a given Hudi table.
///
/// The resolution process follows these steps:
/// 1. Try to get the Avro schema from the timeline (commit metadata).
/// 2. Fall back to [`HudiTableConfig::CreateSchema`] from `hoodie.properties`.
///
/// ### Note
///
/// - For resolving Avro schema, we don't read the schema from a base file like we do when resolving Arrow schema.
/// - Avro schema does not contain [`MetaField`](crate::metadata::meta_field::MetaField)s.
/// - The partition columns a table leaves out of its data files are appended, as
///   [`resolve_data_schema`] appends them.
pub async fn resolve_avro_schema(table: &Table) -> Result<String> {
    let schema = match table.get_timeline().get_latest_avro_schema().await {
        Ok(schema) => schema,
        Err(CoreError::TimelineNoCommit) => resolve_avro_schema_from_create_schema(table)?,
        Err(e) => return Err(name_metadata_table(table, e)),
    };
    append_dropped_partition_fields_to_avro_schema_str(
        schema,
        &dropped_partition_fields(&table.hudi_configs)?,
    )
}

/// Appends `partition_fields`, the partition columns a table leaves out of its
/// data files, to the `schema` its commits record without them. Each is a
/// nullable string, as Java's `TableSchemaResolver.appendPartitionColumns` has
/// it: the partition path is the only record of the values, and it holds them as
/// text. A field the schema already has is left as it is.
pub(crate) fn append_dropped_partition_fields(
    schema: Schema,
    partition_fields: &[String],
) -> Schema {
    let missing: Vec<Arc<Field>> = partition_fields
        .iter()
        .filter(|name| schema.field_with_name(name).is_err())
        .map(|name| Arc::new(Field::new(name, DataType::Utf8, true)))
        .collect();
    if missing.is_empty() {
        return schema;
    }
    let mut fields = schema.fields().to_vec();
    fields.extend(missing);
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// [`append_dropped_partition_fields`] for a schema in its Avro JSON form.
fn append_dropped_partition_fields_to_avro_schema_str(
    avro_schema_str: String,
    partition_fields: &[String],
) -> Result<String> {
    if partition_fields.is_empty() {
        return Ok(avro_schema_str);
    }
    let mut schema: Value = serde_json::from_str(&sanitize_avro_schema_str(&avro_schema_str))
        .map_err(|e| CoreError::Schema(format!("Failed to parse Avro schema JSON: {e}")))?;
    let fields = schema
        .get_mut("fields")
        .and_then(|f| f.as_array_mut())
        .ok_or_else(|| CoreError::Schema("Avro schema has no 'fields' array".to_string()))?;
    let missing: Vec<Value> = partition_fields
        .iter()
        .filter(|name| {
            !fields
                .iter()
                .any(|f| f.get("name").and_then(Value::as_str) == Some(name.as_str()))
        })
        .map(|name| {
            serde_json::json!({
                "name": name,
                "type": ["null", "string"],
                "default": null
            })
        })
        .collect();
    if missing.is_empty() {
        return Ok(avro_schema_str);
    }
    fields.extend(missing);
    serde_json::to_string(&schema)
        .map_err(|e| CoreError::Schema(format!("Failed to serialize Avro schema: {e}")))
}

/// Same as [`resolve_avro_schema`] but with Hudi meta fields prepended to the schema.
pub async fn resolve_avro_schema_with_meta_fields(table: &Table) -> Result<String> {
    let avro_schema_str = resolve_avro_schema(table).await?;
    prepend_meta_fields_to_avro_schema_str(&avro_schema_str)
}

/// Adds the data table to open to the error for a schema that cannot be resolved, when `table` is
/// a metadata table. Other errors are returned as they are.
fn name_metadata_table(table: &Table, err: CoreError) -> CoreError {
    if !matches!(
        err,
        CoreError::SchemaNotFound(_) | CoreError::CommitMetadata(_)
    ) {
        return err;
    }
    match table.data_table_hint() {
        Some(hint) => CoreError::MetadataTable(format!("{err}; {hint}")),
        None => err,
    }
}

pub(crate) fn resolve_data_schema_from_create_schema(table: &Table) -> Result<Schema> {
    if let Some(create_schema) = table.hudi_configs.try_get(HudiTableConfig::CreateSchema)? {
        let avro_schema_str: String = create_schema.into();
        arrow_schema_from_avro_schema_str(&avro_schema_str)
    } else {
        Err(CoreError::SchemaNotFound(
            "No completed commit, and no create schema for the table.".to_string(),
        ))
    }
}

fn resolve_avro_schema_from_create_schema(table: &Table) -> Result<String> {
    if let Some(create_schema) = table.hudi_configs.try_get(HudiTableConfig::CreateSchema)? {
        let create_schema: String = create_schema.into();
        Ok(sanitize_avro_schema_str(&create_schema))
    } else {
        Err(CoreError::SchemaNotFound(
            "No completed commit, and no create schema for the table.".to_string(),
        ))
    }
}

pub(crate) async fn resolve_data_schema_from_commit_metadata(
    commit_metadata: &Map<String, Value>,
    storage: Arc<Storage>,
) -> Result<Schema> {
    let avro_schema_str = match resolve_avro_schema_from_commit_metadata(commit_metadata) {
        Ok(s) => s,
        Err(CoreError::SchemaNotFound(_)) => {
            return resolve_schema_from_base_file(commit_metadata, storage).await;
        }
        Err(e) => return Err(e),
    };

    arrow_schema_from_avro_schema_str(&avro_schema_str)
}

/// The data schema an earlier commit wrote with: the one it recorded, or that of
/// the first data file it wrote that is still there. `None` when it has neither.
///
/// Metadata that cannot be parsed is an error, not a commit without a schema.
pub(crate) async fn resolve_data_schema_of_commit(
    commit_metadata: &Map<String, Value>,
    storage: Arc<Storage>,
) -> Result<Option<Schema>> {
    if let Some(avro_schema_str) = extract_avro_schema_from_commit_metadata(commit_metadata) {
        return arrow_schema_from_avro_schema_str(&avro_schema_str).map(Some);
    }
    let metadata = HoodieCommitMetadata::from_json_map(commit_metadata)?;
    // `baseFile` is not tried: a merge-on-read update names there the file an
    // earlier commit wrote, which can miss a column this commit added.
    for path in metadata
        .iter_write_stats()
        .filter_map(|(_, stat)| stat.path.as_ref())
    {
        match read_schema_by_extension(path, &storage).await {
            Ok(Some(schema)) => return Ok(Some(schema)),
            // Not a data file, or one that a clean removed since.
            Ok(None) => {}
            Err(CoreError::Storage(StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            ))) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}

pub(crate) fn resolve_avro_schema_from_commit_metadata(
    commit_metadata: &Map<String, Value>,
) -> Result<String> {
    if commit_metadata.is_empty() {
        return Err(CoreError::CommitMetadata(
            "Commit metadata is empty.".to_string(),
        ));
    }

    match extract_avro_schema_from_commit_metadata(commit_metadata) {
        Some(schema) => Ok(schema),
        None => Err(CoreError::SchemaNotFound(
            "No schema found in the commit metadata.".to_string(),
        )),
    }
}

async fn resolve_schema_from_base_file(
    commit_metadata: &Map<String, Value>,
    storage: Arc<Storage>,
) -> Result<Schema> {
    let metadata = HoodieCommitMetadata::from_json_map(commit_metadata)?;

    // Get the first write stat from any partition
    let (partition, first_stat) = metadata.iter_write_stats().next().ok_or_else(|| {
        CoreError::CommitMetadata(
            "Failed to resolve the latest schema: no write status in commit metadata".to_string(),
        )
    })?;

    // Try to get the base file path from either 'path' or 'baseFile' field
    if let Some(path) = &first_stat.path
        && let Some(schema) = read_schema_by_extension(path, &storage).await?
    {
        return Ok(schema);
    }

    // Handle deltacommit case with baseFile
    if let Some(base_file) = &first_stat.base_file {
        let path = join_path_segments(partition, base_file);
        if let Some(schema) = read_schema_by_extension(&path, &storage).await? {
            return Ok(schema);
        }
    }

    Err(CoreError::CommitMetadata(
        "Failed to resolve the latest schema: no file path found".to_string(),
    ))
}

/// Reads the Arrow schema from a base file using the reader matching the
/// path's extension. Returns `Ok(None)` for unrecognized or unsupported
/// extensions so callers can fall through to the next resolution step.
async fn read_schema_by_extension(path: &str, storage: &Arc<Storage>) -> Result<Option<Schema>> {
    match BaseFileFormatValue::from_extension(path) {
        Some(BaseFileFormatValue::Parquet) => Ok(Some(
            ParquetBaseFileReader::new(storage.clone())
                .get_schema(path)
                .await?,
        )),
        #[cfg(feature = "lance")]
        Some(BaseFileFormatValue::Lance) => Ok(Some(
            LanceBaseFileReader::new(storage.clone())
                .get_schema(path)
                .await?,
        )),
        #[cfg(not(feature = "lance"))]
        Some(BaseFileFormatValue::Lance) => {
            Err(crate::file_group::base_file::reader::lance_feature_disabled().into())
        }
        _ => Ok(None),
    }
}

pub(crate) fn sanitize_avro_schema_str(avro_schema_str: &str) -> String {
    avro_schema_str.trim().replace("\\:", ":")
}

fn arrow_schema_from_avro_schema_str(avro_schema_str: &str) -> Result<Schema> {
    let s = sanitize_avro_schema_str(avro_schema_str);
    let avro_schema = AvroSchema::parse_str(&resolve_null_namespace_references(&s))
        .map_err(|e| CoreError::Schema(format!("Failed to parse Avro schema: {e}")))?;

    to_arrow_schema(&avro_schema)
}

/// Convert an Avro schema in JSON form to an Arrow schema.
pub fn avro_json_to_arrow_schema(avro_schema_str: &str) -> Result<Schema> {
    let avro = AvroSchema::parse_str(&resolve_null_namespace_references(avro_schema_str))
        .map_err(|e| CoreError::Schema(format!("Failed to parse Avro schema: {e}")))?;
    to_arrow_schema(&avro)
}

fn extract_avro_schema_from_commit_metadata(
    commit_metadata: &Map<String, Value>,
) -> Option<String> {
    commit_metadata
        .get("extraMetadata")
        .and_then(|v| v.as_object())
        .and_then(|obj| {
            obj.get("schema")
                .and_then(|v| v.as_str())
                // Writers record an empty schema for a commit that has none.
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.to_string())
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_avro_list_element_nullability_follows_items_union() {
        let schema = avro_json_to_arrow_schema(
            r#"{"type":"record","name":"r","fields":[
                {"name":"n","type":{"type":"array","items":["null","int"]}},
                {"name":"r","type":{"type":"array","items":"int"}}]}"#,
        )
        .unwrap();
        let element = |name: &str| match schema.field_with_name(name).unwrap().data_type() {
            arrow_schema::DataType::List(item) => item.is_nullable(),
            other => panic!("{name} is {other:?}"),
        };
        assert!(element("n"));
        assert!(!element("r"));
    }

    #[test]
    fn append_dropped_partition_fields_adds_missing_fields_as_nullable_strings() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("zone", DataType::Int32, false),
        ]);
        let partition_fields = vec!["city".to_string(), "zone".to_string()];

        let appended = append_dropped_partition_fields(schema.clone(), &partition_fields);
        assert_eq!(
            appended,
            Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                // Already in the schema, so it keeps its place and its type.
                Field::new("zone", DataType::Int32, false),
                Field::new("city", DataType::Utf8, true),
            ])
        );

        assert_eq!(append_dropped_partition_fields(schema.clone(), &[]), schema);
    }

    #[test]
    fn append_dropped_partition_fields_to_avro_schema_str_adds_missing_fields() {
        let avro_schema =
            r#"{"type":"record","name":"t","fields":[{"name":"id","type":"string"}]}"#;
        let partition_fields = vec!["city".to_string(), "id".to_string()];

        let appended = append_dropped_partition_fields_to_avro_schema_str(
            avro_schema.to_string(),
            &partition_fields,
        )
        .unwrap();
        let parsed: Value = serde_json::from_str(&appended).unwrap();
        let fields = parsed["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0]["name"], "id");
        assert_eq!(fields[0]["type"], "string");
        assert_eq!(
            fields[1],
            json!({"name": "city", "type": ["null", "string"], "default": null})
        );
        let arrow = avro_json_to_arrow_schema(&appended).unwrap();
        let city = arrow.field_with_name("city").unwrap();
        assert_eq!(city.data_type(), &DataType::Utf8);
        assert!(city.is_nullable());

        // Nothing to append leaves the text as it was.
        for fields in [vec![], vec!["id".to_string()]] {
            let unchanged = append_dropped_partition_fields_to_avro_schema_str(
                avro_schema.to_string(),
                &fields,
            )
            .unwrap();
            assert_eq!(unchanged, avro_schema);
        }
    }

    #[test]
    fn test_resolve_avro_schema_from_commit_metadata_with_schema() {
        let metadata = json!({
            "extraMetadata": {
                "schema": r#"{"type":"record","name":"TestRecord","fields":[{"name":"id","type":"int"}]}"#
            }
        })
        .as_object()
        .unwrap()
        .clone();

        let result = resolve_avro_schema_from_commit_metadata(&metadata);
        assert!(result.is_ok());
        let schema = result.unwrap();
        assert!(schema.contains("TestRecord"));
    }

    #[test]
    fn test_resolve_avro_schema_from_commit_metadata_empty() {
        let metadata = Map::new();
        let result = resolve_avro_schema_from_commit_metadata(&metadata);
        assert!(result.is_err());
        assert!(matches!(result, Err(CoreError::CommitMetadata(_))));
    }

    #[test]
    fn test_resolve_avro_schema_from_commit_metadata_no_schema() {
        let metadata = json!({
            "extraMetadata": {
                "other": "value"
            }
        })
        .as_object()
        .unwrap()
        .clone();

        let result = resolve_avro_schema_from_commit_metadata(&metadata);
        assert!(result.is_err());
        assert!(matches!(result, Err(CoreError::SchemaNotFound(_))));
    }

    #[test]
    fn test_sanitize_avro_schema_str() {
        let schema_with_escape = r#"test\:schema"#;
        let sanitized = sanitize_avro_schema_str(schema_with_escape);
        assert_eq!(sanitized, "test:schema");

        let schema_with_whitespace = "  test schema  ";
        let sanitized = sanitize_avro_schema_str(schema_with_whitespace);
        assert_eq!(sanitized, "test schema");
    }

    #[test]
    fn test_extract_avro_schema_from_commit_metadata() {
        let metadata = json!({
            "extraMetadata": {
                "schema": "test_schema"
            }
        })
        .as_object()
        .unwrap()
        .clone();

        let schema = extract_avro_schema_from_commit_metadata(&metadata);
        assert_eq!(schema, Some("test_schema".to_string()));
    }

    /// Commit metadata whose only write stat names the Lance fixture's base file
    /// and carries no schema, so resolution falls back to reading that file.
    fn lance_base_file_commit_metadata() -> (Arc<Storage>, Map<String, Value>) {
        use hudi_test::SampleTable;
        use url::Url;

        let table_path = SampleTable::V9LanceNonpartitioned.path_to_cow();
        let base_url = Url::from_directory_path(&table_path).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();

        let lance_file_name = std::fs::read_dir(&table_path)
            .unwrap()
            .filter_map(|e| e.ok())
            .find(|e| e.path().extension().is_some_and(|ext| ext == "lance"))
            .unwrap()
            .file_name()
            .into_string()
            .unwrap();

        let metadata = json!({
            "partitionToWriteStats": {
                "": [{
                    "path": lance_file_name,
                    "partitionPath": ""
                }]
            }
        })
        .as_object()
        .unwrap()
        .clone();
        (storage, metadata)
    }

    #[cfg(feature = "lance")]
    #[tokio::test]
    async fn test_resolve_schema_from_base_file_lance_path() {
        let (storage, metadata) = lance_base_file_commit_metadata();
        let schema = resolve_schema_from_base_file(&metadata, storage)
            .await
            .expect("Lance schema should resolve from base file");
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(names.contains(&"id"));
        assert!(names.contains(&"name"));
    }

    #[cfg(not(feature = "lance"))]
    #[tokio::test]
    async fn test_resolve_schema_from_lance_base_file_without_lance_feature_errors() {
        let (storage, metadata) = lance_base_file_commit_metadata();
        let err = resolve_data_schema_from_commit_metadata(&metadata, storage)
            .await
            .expect_err("a Lance base file must not resolve a schema without the feature");
        assert!(
            err.to_string().contains("Unsupported base file format: lance (hudi-core was built without its `lance` feature"),
            "{err}"
        );
    }

    #[test]
    fn test_extract_avro_schema_from_commit_metadata_none() {
        let metadata = json!({
            "other": "value"
        })
        .as_object()
        .unwrap()
        .clone();

        let schema = extract_avro_schema_from_commit_metadata(&metadata);
        assert_eq!(schema, None);
    }
}
