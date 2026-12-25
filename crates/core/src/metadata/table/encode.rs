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
//! Avro encoding for metadata table records written by hudi-rs.
//!
//! Uses the vendored Java `HoodieMetadata.avsc` (`org.apache.hudi.avro.model`).

use std::collections::HashMap;
use std::sync::OnceLock;

use apache_avro::Schema;
use apache_avro::types::Value;

use crate::Result;
use crate::error::CoreError;
use crate::metadata::meta_field::MetaField;
use crate::metadata::table::records::{FilesPartitionRecord, MetadataRecordType};
use crate::schema::avsc::strip_avro_line_comments;

/// JSON text of the metadata table writer schema, embedded into HFile file-info
/// under key `schema` and into log block headers.
///
/// Matches the schema Java writes metadata table files with:
/// `HoodieMetadataRecord.SCHEMA$` with the five `_hoodie_*` meta fields
/// prepended as nullable strings, always null. Readers merge a file slice to its
/// base file's schema, so every block in a slice must carry the same fields. String fields and map key types of the record carry
/// `"avro.java.string":"String"` so Spark's `GenericDatumReader` materializes
/// `java.lang.String` instead of `Utf8` (required by `constructFilesMetadataPayload`
/// and `fetchBaseFileRecordsByKeys`).
pub fn hoodie_metadata_schema_json() -> Result<&'static str> {
    static JSON: OnceLock<std::result::Result<String, String>> = OnceLock::new();
    JSON.get_or_init(|| {
        let raw = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/schemas/HoodieMetadata.avsc"
        ));
        let cleaned = strip_avro_line_comments(raw);
        let json = cleaned
            .find('{')
            .map(|i| cleaned[i..].trim().to_string())
            .unwrap_or(cleaned);
        inject_avro_java_string_props(&json).and_then(|json| prepend_meta_fields(&json))
    })
    .as_deref()
    .map_err(|e| {
        crate::error::CoreError::MetadataTable(format!(
            "vendored HoodieMetadata.avsc failed to annotate: {e}"
        ))
    })
}

/// Prepend the meta fields in Java `HoodieAvroUtils.addMetadataFields` form.
fn prepend_meta_fields(schema_json: &str) -> std::result::Result<String, String> {
    let mut value: serde_json::Value =
        serde_json::from_str(schema_json).map_err(|e| e.to_string())?;
    let fields = value
        .get_mut("fields")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or("metadata schema has no fields")?;
    let meta_fields = MetaField::field_names().into_iter().map(|name| {
        serde_json::json!({"name": name, "type": ["null", "string"], "doc": "", "default": null})
    });
    fields.splice(0..0, meta_fields);
    serde_json::to_string(&value).map_err(|e| e.to_string())
}

/// Annotate Avro JSON so Java readers decode strings as `java.lang.String`.
fn inject_avro_java_string_props(schema_json: &str) -> std::result::Result<String, String> {
    let mut value: serde_json::Value =
        serde_json::from_str(schema_json).map_err(|e| e.to_string())?;
    inject_avro_java_string_props_value(&mut value);
    serde_json::to_string(&value).map_err(|e| e.to_string())
}

fn inject_avro_java_string_props_value(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            match map.get("type").cloned() {
                // Avoid re-expanding `{"type":"string","avro.java.string":"String"}`.
                Some(serde_json::Value::String(t))
                    if t == "string" && !map.contains_key("avro.java.string") =>
                {
                    map.insert(
                        "type".to_string(),
                        serde_json::json!({"type": "string", "avro.java.string": "String"}),
                    );
                }
                Some(serde_json::Value::String(t)) if t == "map" => {
                    map.entry("avro.java.string".to_string())
                        .or_insert_with(|| serde_json::Value::String("String".to_string()));
                }
                _ => {}
            }
            for child in map.values_mut() {
                inject_avro_java_string_props_value(child);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                if item.as_str() == Some("string") {
                    *item = serde_json::json!({"type": "string", "avro.java.string": "String"});
                } else {
                    inject_avro_java_string_props_value(item);
                }
            }
        }
        _ => {}
    }
}

/// Alias kept for call sites that embed the files-partition schema into HFiles.
pub fn files_metadata_avro_schema_json() -> Result<&'static str> {
    hoodie_metadata_schema_json()
}

/// Alias kept for call sites that embed the record_index schema into HFiles.
pub fn record_index_metadata_avro_schema_json() -> Result<&'static str> {
    hoodie_metadata_schema_json()
}

pub(crate) fn metadata_schema() -> Result<&'static Schema> {
    static SCHEMA: OnceLock<std::result::Result<Schema, String>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            hoodie_metadata_schema_json()
                .map_err(|e| e.to_string())
                .and_then(|json| Schema::parse_str(json).map_err(|e| e.to_string()))
        })
        .as_ref()
        .map_err(|e| CoreError::MetadataTable(format!("metadata writer schema: {e}")))
}

/// Encode a `HoodieMetadataRecord` with null meta fields, per [`metadata_schema`].
fn encode_metadata_record(fields: Vec<(String, Value)>) -> Result<Vec<u8>> {
    let record = MetaField::field_names()
        .into_iter()
        .map(|name| (name.to_string(), null_union()))
        .chain(fields)
        .collect();
    apache_avro::to_avro_datum(metadata_schema()?, Value::Record(record)).map_err(CoreError::from)
}

fn null_union() -> Value {
    Value::Union(0, Box::new(Value::Null))
}

/// A file entry stored in a files-partition metadata record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilesMetadataEntry {
    /// File name or partition name.
    pub name: String,
    /// File size in bytes.
    pub size: i64,
    /// Whether this entry is a deletion marker.
    pub is_deleted: bool,
}

/// A comparable column statistic value wrapped for MDT Avro payloads.
///
/// Its JSON form names the variant, as `{"long": 5}`. A float and a decimal's
/// unscaled value are strings, since JSON numbers do not hold them exactly.
#[derive(Debug, Clone, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnStatValue {
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(#[serde(with = "json_float")] f32),
    Double(#[serde(with = "json_float")] f64),
    Bytes(Vec<u8>),
    String(String),
    Date(i32),
    TimeMicros(i64),
    TimestampMicros(i64),
    /// Timezone-less timestamp micros (Java `LOCAL_TIMESTAMP_MICROS`).
    LocalTimestampMicros(i64),
    /// Decimal as its unscaled value (Java `BigDecimal`).
    Decimal {
        #[serde(with = "json_i128")]
        unscaled: i128,
        precision: u8,
        scale: i8,
    },
}

/// Serde for a float as a string: its shortest round-trip form, or `NaN`,
/// `Infinity` or `-Infinity`. `serde_json` rounds some 17-digit numbers when
/// it parses them, which would narrow a column's bounds.
mod json_float {
    use std::fmt::Debug;
    use std::str::FromStr;

    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<T: Debug + Into<f64> + Copy, S: Serializer>(
        value: &T,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let float: f64 = (*value).into();
        if float.is_nan() {
            serializer.serialize_str("NaN")
        } else if float == f64::INFINITY {
            serializer.serialize_str("Infinity")
        } else if float == f64::NEG_INFINITY {
            serializer.serialize_str("-Infinity")
        } else {
            serializer.collect_str(&format_args!("{value:?}"))
        }
    }

    pub(super) fn deserialize<'de, T, D>(deserializer: D) -> Result<T, D::Error>
    where
        T: FromStr + Into<f64> + Copy,
        D: Deserializer<'de>,
    {
        let text = String::deserialize(deserializer)?;
        // `str::parse` also takes `inf` and `nan`; only these spellings are written.
        let non_finite = matches!(text.as_str(), "NaN" | "Infinity" | "-Infinity");
        match text.parse::<T>() {
            Ok(value) if non_finite || Into::<f64>::into(value).is_finite() => Ok(value),
            _ => Err(serde::de::Error::custom(format!(
                "invalid float value '{text}'"
            ))),
        }
    }
}

/// Serde for an `i128` as a decimal string.
mod json_i128 {
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(value: &i128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<i128, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// MDT stats index version: V1 (tv8, logical wrappers, no `valueType`) vs V2
/// (tv9+, primitive wrappers + `HoodieValueTypeInfo`). Java
/// `HoodieIndexVersion.getCurrentVersion`: COLUMN_STATS/PARTITION_STATS are V2
/// from table version 9.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatsIndexVersion {
    V1,
    V2,
}

impl ColumnStatValue {
    /// Java `ValueType` enum ordinal (stats/ValueType.java declaration order):
    /// V1=0 NULL=1 BOOLEAN=2 INT=3 LONG=4 FLOAT=5 DOUBLE=6 STRING=7 BYTES=8
    /// FIXED=9 DECIMAL=10 UUID=11 DATE=12 TIME_MILLIS=13 TIME_MICROS=14
    /// TIMESTAMP_MILLIS=15 TIMESTAMP_MICROS=16 TIMESTAMP_NANOS=17
    /// LOCAL_TIMESTAMP_{MILLIS,MICROS,NANOS}=18/19/20.
    fn value_type_ordinal(&self) -> i32 {
        match self {
            ColumnStatValue::Boolean(_) => 2,
            ColumnStatValue::Int(_) => 3,
            ColumnStatValue::Long(_) => 4,
            ColumnStatValue::Float(_) => 5,
            ColumnStatValue::Double(_) => 6,
            ColumnStatValue::String(_) => 7,
            ColumnStatValue::Bytes(_) => 8,
            ColumnStatValue::Date(_) => 12,
            ColumnStatValue::TimeMicros(_) => 14,
            ColumnStatValue::TimestampMicros(_) => 16,
            ColumnStatValue::LocalTimestampMicros(_) => 19,
            ColumnStatValue::Decimal { .. } => 10,
        }
    }
}

/// Column / partition statistics payload (Avro `HoodieMetadataColumnStats`).
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStatsMetadata {
    pub file_name: String,
    pub column_name: String,
    pub min_value: Option<ColumnStatValue>,
    pub max_value: Option<ColumnStatValue>,
    pub value_count: i64,
    pub null_count: i64,
    pub total_size: i64,
    pub total_uncompressed_size: i64,
    pub is_deleted: bool,
    pub is_tight_bound: bool,
    /// Java `ValueType` ordinal decoded from a V2 record's `valueType`;
    /// `None` for V1 records. On encode, only a millisecond type is kept (its
    /// values are written back as millis); any other is derived from the values.
    pub decoded_value_type_ordinal: Option<i32>,
}

/// Encode the `__all_partitions__` files-partition record.
pub fn encode_all_partitions(partitions: impl IntoIterator<Item = String>) -> Result<Vec<u8>> {
    let entries: Vec<FilesMetadataEntry> = partitions
        .into_iter()
        .map(|name| FilesMetadataEntry {
            name,
            size: 0,
            is_deleted: false,
        })
        .collect();
    encode_files_record(
        FilesPartitionRecord::ALL_PARTITIONS_KEY,
        MetadataRecordType::AllPartitions,
        entries,
    )
}

/// Encode a files-partition metadata record.
///
/// `key` is the HFile row key and is intentionally **not** written into the Avro
/// payload. Java's `HoodieAvroHFileWriter` clears the Avro `key` field to `""` and
/// stores the real key only in the HFile key; on read,
/// `HoodieAvroHFileReaderImplBase.deserialize` reinjects a Java `String` from the
/// HFile key. Embedding a non-empty Avro key makes GenericDatumReader produce
/// `Utf8`, and Spark then `ClassCastException`s in `fetchBaseFileRecordsByKeys`.
pub fn encode_files_record(
    key: &str,
    record_type: MetadataRecordType,
    entries: impl IntoIterator<Item = FilesMetadataEntry>,
) -> Result<Vec<u8>> {
    let _hfile_row_key = key;
    let mut filesystem_metadata = HashMap::new();
    for entry in entries {
        filesystem_metadata.insert(
            entry.name,
            Value::Record(vec![
                ("size".to_string(), Value::Long(entry.size)),
                ("isDeleted".to_string(), Value::Boolean(entry.is_deleted)),
            ]),
        );
    }
    encode_metadata_record(vec![
        ("key".to_string(), Value::String(String::new())),
        ("type".to_string(), Value::Int(record_type as i32)),
        (
            "filesystemMetadata".to_string(),
            Value::Union(1, Box::new(Value::Map(filesystem_metadata))),
        ),
        ("BloomFilterMetadata".to_string(), null_union()),
        ("ColumnStatsMetadata".to_string(), null_union()),
        ("recordIndexMetadata".to_string(), null_union()),
        ("SecondaryIndexMetadata".to_string(), null_union()),
    ])
}

/// A location stored in the record_index metadata partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordIndexEntry {
    pub record_key: String,
    pub partition_path: String,
    pub file_id: String,
    /// Instant time as epoch millis (Hudi RLI wire format).
    pub instant_time_millis: i64,
    /// When true, this entry deletes the key from RLI.
    pub is_deleted: bool,
}

/// Encode a record-index metadata record (type = 5).
///
/// Deletes must not use this path — emit a delete log block instead. Null
/// `recordIndexMetadata` NPEs Java's RLI reader.
///
/// Written straight into Avro binary rather than through a generic `Value`
/// tree, since the record's shape is fixed. The tests hold this encoding to
/// the generic `Value` encoding.
pub fn encode_record_index_entry(entry: &RecordIndexEntry) -> Result<Vec<u8>> {
    if entry.is_deleted {
        return Err(CoreError::MetadataTable(
            "RLI deletes must be written as delete log blocks, not null payloads".to_string(),
        ));
    }
    Ok(encode_record_index_location(
        &entry.partition_path,
        &entry.file_id,
        entry.instant_time_millis,
    ))
}

/// The record-index payload for a key at this location. The record key
/// lives on the HFile key only, so every key at one location shares it.
pub(crate) fn encode_record_index_location(
    partition_path: &str,
    file_id: &str,
    instant_time_millis: i64,
) -> Vec<u8> {
    let (high, low, file_index, file_id_str, encoding) = encode_file_id_for_record_index(file_id);
    // Field order and union branches follow HoodieMetadata.avsc: a union is
    // its branch index then the value, `null` encodes as nothing.
    let mut out = Vec::with_capacity(56 + partition_path.len() + file_id_str.len());
    for _ in MetaField::field_names() {
        put_int(&mut out, 0); // _hoodie_* meta fields: null
    }
    put_string(&mut out, ""); // key: lives on the HFile key only
    put_int(&mut out, MetadataRecordType::RecordIndex as i32);
    put_int(&mut out, 0); // filesystemMetadata: null
    put_int(&mut out, 0); // BloomFilterMetadata: null
    put_int(&mut out, 0); // ColumnStatsMetadata: null
    put_int(&mut out, 1); // recordIndexMetadata: HoodieRecordIndexInfo
    put_int(&mut out, 1);
    put_string(&mut out, partition_path);
    put_int(&mut out, 1);
    put_long(&mut out, high);
    put_int(&mut out, 1);
    put_long(&mut out, low);
    put_int(&mut out, 1);
    put_int(&mut out, file_index);
    put_int(&mut out, 1);
    put_string(&mut out, &file_id_str);
    put_int(&mut out, 1);
    put_long(&mut out, instant_time_millis);
    put_int(&mut out, encoding);
    put_int(&mut out, 0); // position: null
    put_int(&mut out, 0); // SecondaryIndexMetadata: null
    out
}

/// Avro zig-zag varint for a `long`.
pub(crate) fn put_long(out: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    loop {
        let byte = (zigzag & 0x7f) as u8;
        zigzag >>= 7;
        if zigzag == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// Avro zig-zag varint for an `int`.
fn put_int(out: &mut Vec<u8>, value: i32) {
    put_long(out, i64::from(value));
}

/// Avro `string`: byte length as a varint, then the UTF-8 bytes.
pub(crate) fn put_string(out: &mut Vec<u8>, value: &str) {
    put_long(out, value.len() as i64);
    out.extend_from_slice(value.as_bytes());
}

/// The same record through the generic Avro encoder; the reference for
/// [`encode_record_index_entry`].
#[cfg(test)]
fn encode_record_index_entry_generic(entry: &RecordIndexEntry) -> Result<Vec<u8>> {
    let (high, low, file_index, file_id_str, encoding) =
        encode_file_id_for_record_index(&entry.file_id);
    let rli_payload = Value::Union(
        1,
        Box::new(Value::Record(vec![
            (
                "partitionName".to_string(),
                Value::Union(1, Box::new(Value::String(entry.partition_path.clone()))),
            ),
            (
                "fileIdHighBits".to_string(),
                Value::Union(1, Box::new(Value::Long(high))),
            ),
            (
                "fileIdLowBits".to_string(),
                Value::Union(1, Box::new(Value::Long(low))),
            ),
            (
                "fileIndex".to_string(),
                Value::Union(1, Box::new(Value::Int(file_index))),
            ),
            (
                "fileId".to_string(),
                Value::Union(1, Box::new(Value::String(file_id_str))),
            ),
            (
                "instantTime".to_string(),
                Value::Union(1, Box::new(Value::Long(entry.instant_time_millis))),
            ),
            // 0 = UUID bits; 1 = raw fileId string (Java HoodieRecordIndexInfo).
            ("fileIdEncoding".to_string(), Value::Int(encoding)),
            ("position".to_string(), null_union()),
        ])),
    );
    // Empty Avro key — real key lives only on the HFile key (see encode_files_record).
    encode_metadata_record(vec![
        ("key".to_string(), Value::String(String::new())),
        (
            "type".to_string(),
            Value::Int(MetadataRecordType::RecordIndex as i32),
        ),
        ("filesystemMetadata".to_string(), null_union()),
        ("BloomFilterMetadata".to_string(), null_union()),
        ("ColumnStatsMetadata".to_string(), null_union()),
        ("recordIndexMetadata".to_string(), rli_payload),
        ("SecondaryIndexMetadata".to_string(), null_union()),
    ])
}

/// Match Java `HoodieMetadataPayload.createRecordIndexUpdate` fileId packing.
fn encode_file_id_for_record_index(file_id: &str) -> (i64, i64, i32, String, i32) {
    if let Some((uuid, file_index)) = parse_uuid_file_id(file_id) {
        let (high, low) = uuid.as_u64_pair();
        (high as i64, low as i64, file_index, String::new(), 0)
    } else {
        (-1, -1, -1, file_id.to_string(), 1)
    }
}

/// Parse `{uuid}` or `{uuid}-{fileIndex}` as used by Java FSUtils file ids.
fn parse_uuid_file_id(file_id: &str) -> Option<(uuid::Uuid, i32)> {
    if file_id.len() == 36 {
        return uuid::Uuid::parse_str(file_id).ok().map(|u| (u, -1));
    }
    let idx = file_id.rfind('-')?;
    let uuid = uuid::Uuid::parse_str(&file_id[..idx]).ok()?;
    let file_index: i32 = file_id[idx + 1..].parse().ok()?;
    Some((uuid, file_index))
}

/// Decode a record-index Avro payload. Returns `None` when the entry is a delete.
///
/// `writer_schema` is the schema of the container the bytes were read from
/// (mixed-writer tables have differing HoodieMetadataRecord schemas per
/// container); falls back to our vendored schema when unknown.
pub fn decode_record_index_entry(
    key: &str,
    bytes: &[u8],
    writer_schema: Option<&Schema>,
) -> Result<Option<RecordIndexEntry>> {
    RecordIndexDecoder::new(writer_schema)?.decode(key, bytes)
}

/// Decodes the secondary index payloads of one container.
pub(crate) struct SecondaryIndexDecoder<'a> {
    schema: &'a Schema,
}

impl<'a> SecondaryIndexDecoder<'a> {
    /// `writer_schema` as for [`decode_record_index_entry`].
    pub(crate) fn new(writer_schema: Option<&'a Schema>) -> Result<Self> {
        Ok(Self {
            schema: match writer_schema {
                Some(schema) => schema,
                None => metadata_schema()?,
            },
        })
    }

    /// Whether `bytes` marks its key as deleted.
    pub(crate) fn is_deleted(&self, bytes: &[u8]) -> Result<bool> {
        if bytes.is_empty() {
            return Ok(true);
        }
        if let Value::Record(fields) = decode_metadata_payload(self.schema, bytes)?
            && let Some((_, Value::Union(_, metadata))) = fields
                .into_iter()
                .find(|(name, _)| name == "SecondaryIndexMetadata")
            && let Value::Record(metadata) = *metadata
            && let Some((_, Value::Boolean(deleted))) =
                metadata.into_iter().find(|(name, _)| name == "isDeleted")
        {
            return Ok(deleted);
        }
        Err(CoreError::MetadataTable(
            "secondary index payload has no SecondaryIndexMetadata".to_string(),
        ))
    }
}

/// Decodes the record-index payloads of one container.
///
/// The fields a location is made of are read straight from the Avro bytes and
/// every other field is stepped over. A schema or a payload this cannot follow
/// goes through the generic Avro decoder, which is also what reports the error
/// for a malformed one.
pub(crate) struct RecordIndexDecoder<'a> {
    schema: &'a Schema,
    layout: Option<RecordIndexLayout>,
}

impl<'a> RecordIndexDecoder<'a> {
    /// `writer_schema` as for [`decode_record_index_entry`].
    pub(crate) fn new(writer_schema: Option<&'a Schema>) -> Result<Self> {
        let schema = match writer_schema {
            Some(schema) => schema,
            None => metadata_schema()?,
        };
        Ok(Self {
            schema,
            layout: RecordIndexLayout::of(schema),
        })
    }

    /// The entry `bytes` holds for `key`, or `None` when it is a delete.
    pub(crate) fn decode(&self, key: &str, bytes: &[u8]) -> Result<Option<RecordIndexEntry>> {
        Ok(self
            .decode_location(bytes)?
            .map(|location| RecordIndexEntry {
                record_key: key.to_string(),
                ..location
            }))
    }

    /// As [`Self::decode`], leaving the entry's record key empty for a caller
    /// that already holds it.
    pub(crate) fn decode_location(&self, bytes: &[u8]) -> Result<Option<RecordIndexEntry>> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let info = match self.layout.as_ref().and_then(|layout| layout.read(bytes)) {
            Some(info) => info,
            None => read_record_index_info(self.schema, bytes)?,
        };
        Ok(info.map(RecordIndexInfo::into_location))
    }
}

/// The `HoodieRecordIndexInfo` fields a location is made of.
#[derive(Debug, Default, PartialEq)]
struct RecordIndexInfo {
    partition_path: String,
    file_id: String,
    file_id_high: Option<i64>,
    file_id_low: Option<i64>,
    file_index: Option<i32>,
    file_id_encoding: i32,
    instant_time_millis: i64,
}

impl RecordIndexInfo {
    /// The entry for this location, with no record key.
    fn into_location(self) -> RecordIndexEntry {
        let mut file_id = self.file_id;
        if file_id.is_empty()
            && self.file_id_encoding == 0
            && let (Some(high), Some(low), Some(idx)) =
                (self.file_id_high, self.file_id_low, self.file_index)
        {
            let uuid = uuid_from_u64_pair(high as u64, low as u64);
            file_id = if idx >= 0 {
                format!("{uuid}-{idx}")
            } else {
                uuid
            };
        }
        RecordIndexEntry {
            record_key: String::new(),
            partition_path: self.partition_path,
            file_id,
            instant_time_millis: self.instant_time_millis,
            is_deleted: false,
        }
    }
}

/// The record-index info of a payload through the generic Avro decoder; `None`
/// when the payload carries none.
fn read_record_index_info(schema: &Schema, bytes: &[u8]) -> Result<Option<RecordIndexInfo>> {
    decode_record_index_value(decode_metadata_payload(schema, bytes)?)
}

/// Decode an index payload through the generic Avro decoder.
///
/// Decodes with an empty schemata list so `apache-avro` skips rebuilding a full
/// `ResolvedSchema` per record: index payloads leave `ColumnStatsMetadata` null
/// and do not visit its `Schema::Ref` wrappers. Falls back to `from_avro_datum`
/// on `SchemaResolutionError` if a payload or writer schema reaches a named
/// reference.
fn decode_metadata_payload(schema: &Schema, bytes: &[u8]) -> Result<Value> {
    Ok(
        match apache_avro::from_avro_datum_schemata(schema, Vec::new(), &mut &bytes[..], None) {
            Ok(value) => value,
            Err(err)
                if matches!(
                    err.details(),
                    apache_avro::error::Details::SchemaResolutionError(_)
                ) =>
            {
                apache_avro::from_avro_datum(schema, &mut &bytes[..], None)?
            }
            Err(err) => return Err(err.into()),
        },
    )
}

fn decode_record_index_value(value: Value) -> Result<Option<RecordIndexInfo>> {
    let Value::Record(fields) = value else {
        return Err(CoreError::MetadataTable(
            "record_index payload must be an Avro record".to_string(),
        ));
    };
    let mut info = RecordIndexInfo::default();
    let mut has_info = false;
    for (name, field_value) in fields {
        if name != "recordIndexMetadata" {
            continue;
        }
        match field_value {
            Value::Union(0, _) | Value::Null => return Ok(None),
            Value::Union(1, inner) => {
                let Value::Record(info_fields) = *inner else {
                    return Err(CoreError::MetadataTable(
                        "recordIndexMetadata must be a record".to_string(),
                    ));
                };
                has_info = true;
                for (fname, fval) in info_fields {
                    match (fname.as_str(), fval) {
                        ("partitionName", Value::Union(1, v)) => {
                            if let Value::String(s) = *v {
                                info.partition_path = s;
                            }
                        }
                        ("fileId", Value::Union(1, v)) => {
                            if let Value::String(s) = *v {
                                info.file_id = s;
                            }
                        }
                        ("fileIdHighBits", Value::Union(1, v)) => {
                            if let Value::Long(v) = *v {
                                info.file_id_high = Some(v);
                            }
                        }
                        ("fileIdLowBits", Value::Union(1, v)) => {
                            if let Value::Long(v) = *v {
                                info.file_id_low = Some(v);
                            }
                        }
                        ("fileIndex", Value::Union(1, v)) => {
                            if let Value::Int(v) = *v {
                                info.file_index = Some(v);
                            }
                        }
                        ("fileIdEncoding", Value::Int(v)) => info.file_id_encoding = v,
                        ("instantTime", Value::Union(1, v)) => {
                            if let Value::Long(ts) = *v {
                                info.instant_time_millis = ts;
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    Ok(has_info.then_some(info))
}

/// Nesting beyond this is left to the generic decoder, which bounds a schema
/// that refers to itself.
const MAX_SKIP_DEPTH: usize = 32;

/// How to step over one Avro value of a known schema.
enum Skip {
    /// A fixed number of bytes: `null` is none.
    Fixed(usize),
    /// A zig-zag varint: `int`, `long`, `enum` and their logical types.
    Varint,
    /// A byte length, then that many bytes: `bytes`, `string`.
    LengthPrefixed,
    /// Counted blocks whose items are each made of these parts: one for an
    /// array, key then value for a map.
    Blocks(Vec<Skip>),
    Union(Vec<Skip>),
    Record(Vec<Skip>),
}

impl Skip {
    /// `None` for a schema this does not follow.
    fn of(
        schema: &Schema,
        names: &apache_avro::schema::NamesRef<'_>,
        namespace: &apache_avro::schema::Namespace,
        depth: usize,
    ) -> Option<Self> {
        if depth > MAX_SKIP_DEPTH {
            return None;
        }
        let of = |schema: &Schema| Self::of(schema, names, namespace, depth + 1);
        Some(match schema {
            Schema::Null => Self::Fixed(0),
            Schema::Boolean => Self::Fixed(1),
            Schema::Float => Self::Fixed(4),
            Schema::Double => Self::Fixed(8),
            Schema::Duration => Self::Fixed(12),
            Schema::Fixed(fixed) => Self::Fixed(fixed.size),
            Schema::Int
            | Schema::Long
            | Schema::Date
            | Schema::TimeMillis
            | Schema::TimeMicros
            | Schema::TimestampMillis
            | Schema::TimestampMicros
            | Schema::TimestampNanos
            | Schema::LocalTimestampMillis
            | Schema::LocalTimestampMicros
            | Schema::LocalTimestampNanos
            | Schema::Enum(_) => Self::Varint,
            Schema::Bytes | Schema::String | Schema::Uuid | Schema::BigDecimal => {
                Self::LengthPrefixed
            }
            Schema::Decimal(decimal) => of(decimal.inner.as_ref())?,
            Schema::Array(array) => Self::Blocks(vec![of(array.items.as_ref())?]),
            Schema::Map(map) => Self::Blocks(vec![Self::LengthPrefixed, of(map.types.as_ref())?]),
            Schema::Union(union) => {
                Self::Union(union.variants().iter().map(of).collect::<Option<_>>()?)
            }
            Schema::Record(record) => {
                let namespace = record.name.fully_qualified_name(namespace).namespace;
                Self::Record(
                    record
                        .fields
                        .iter()
                        .map(|field| Self::of(&field.schema, names, &namespace, depth + 1))
                        .collect::<Option<_>>()?,
                )
            }
            Schema::Ref { name } => {
                let name = name.fully_qualified_name(namespace);
                Self::of(names.get(&name)?, names, &name.namespace, depth + 1)?
            }
        })
    }
}

/// A `HoodieRecordIndexInfo` field the decoder reads.
#[derive(Clone, Copy)]
enum InfoValue {
    PartitionName,
    FileId,
    FileIdHighBits,
    FileIdLowBits,
    FileIndex,
    InstantTime,
}

enum InfoField {
    /// A union read when it holds its second branch; the others are stepped over.
    Nullable(InfoValue, Vec<Skip>),
    FileIdEncoding,
    Other(Skip),
}

/// Where the record-index info sits in a `HoodieMetadataRecord` of one schema.
struct RecordIndexLayout {
    /// The fields ahead of `recordIndexMetadata`.
    leading: Vec<Skip>,
    info: Vec<InfoField>,
    /// The fields after `recordIndexMetadata`, stepped over so that a payload
    /// cut short in them fails as it does through the generic decoder.
    trailing: Vec<Skip>,
}

impl RecordIndexLayout {
    /// `None` when `schema` is not a record whose `recordIndexMetadata` is a
    /// union of null and the info record, in that order.
    fn of(schema: &Schema) -> Option<Self> {
        let resolved = apache_avro::schema::ResolvedSchema::try_from(schema).ok()?;
        let names = resolved.get_names();
        let Schema::Record(record) = schema else {
            return None;
        };
        let namespace = record.name.fully_qualified_name(&None).namespace;
        let position = *record.lookup.get("recordIndexMetadata")?;
        let skips = |fields: &[apache_avro::schema::RecordField]| {
            fields
                .iter()
                .map(|field| Skip::of(&field.schema, names, &namespace, 0))
                .collect::<Option<Vec<_>>>()
        };
        let leading = skips(&record.fields[..position])?;
        let trailing = skips(&record.fields[position + 1..])?;
        let Schema::Union(union) = &record.fields[position].schema else {
            return None;
        };
        if !matches!(union.variants().first(), Some(Schema::Null)) {
            return None;
        }
        let (info, namespace) = match union.variants().get(1)? {
            Schema::Record(info) => (info, namespace),
            Schema::Ref { name } => {
                let name = name.fully_qualified_name(&namespace);
                let Schema::Record(info) = names.get(&name)? else {
                    return None;
                };
                (info, name.namespace)
            }
            _ => return None,
        };
        let namespace = info.name.fully_qualified_name(&namespace).namespace;
        let info = info
            .fields
            .iter()
            .map(|field| {
                let nullable = |value: InfoValue, of: fn(&Schema) -> bool| match &field.schema {
                    Schema::Union(union) if union.variants().get(1).is_some_and(of) => union
                        .variants()
                        .iter()
                        .map(|variant| Skip::of(variant, names, &namespace, 0))
                        .collect::<Option<_>>()
                        .map(|variants| InfoField::Nullable(value, variants)),
                    schema => Skip::of(schema, names, &namespace, 0).map(InfoField::Other),
                };
                let string = |schema: &Schema| matches!(schema, Schema::String);
                let long = |schema: &Schema| matches!(schema, Schema::Long);
                match field.name.as_str() {
                    "partitionName" => nullable(InfoValue::PartitionName, string),
                    "fileId" => nullable(InfoValue::FileId, string),
                    "fileIdHighBits" => nullable(InfoValue::FileIdHighBits, long),
                    "fileIdLowBits" => nullable(InfoValue::FileIdLowBits, long),
                    "fileIndex" => {
                        nullable(InfoValue::FileIndex, |schema| matches!(schema, Schema::Int))
                    }
                    "instantTime" => nullable(InfoValue::InstantTime, long),
                    "fileIdEncoding" if matches!(field.schema, Schema::Int) => {
                        Some(InfoField::FileIdEncoding)
                    }
                    _ => Skip::of(&field.schema, names, &namespace, 0).map(InfoField::Other),
                }
            })
            .collect::<Option<_>>()?;
        Some(Self {
            leading,
            info,
            trailing,
        })
    }

    /// The info `bytes` holds: `Some(None)` for a delete, `None` when the
    /// bytes do not read as this layout.
    fn read(&self, bytes: &[u8]) -> Option<Option<RecordIndexInfo>> {
        let mut input = AvroInput(bytes);
        for skip in &self.leading {
            input.skip(skip)?;
        }
        let info = match input.long()? {
            0 => None,
            1 => Some(Self::read_info(&self.info, &mut input)?),
            _ => return None,
        };
        for skip in &self.trailing {
            input.skip(skip)?;
        }
        Some(info)
    }

    fn read_info(fields: &[InfoField], input: &mut AvroInput<'_>) -> Option<RecordIndexInfo> {
        let mut info = RecordIndexInfo::default();
        for field in fields {
            match field {
                InfoField::Nullable(value, variants) => match input.long()? {
                    1 => match value {
                        InfoValue::PartitionName => info.partition_path = input.string()?,
                        InfoValue::FileId => info.file_id = input.string()?,
                        InfoValue::FileIdHighBits => info.file_id_high = Some(input.long()?),
                        InfoValue::FileIdLowBits => info.file_id_low = Some(input.long()?),
                        InfoValue::FileIndex => info.file_index = Some(input.int()?),
                        InfoValue::InstantTime => info.instant_time_millis = input.long()?,
                    },
                    branch => input.skip(variants.get(usize::try_from(branch).ok()?)?)?,
                },
                InfoField::FileIdEncoding => info.file_id_encoding = input.int()?,
                InfoField::Other(skip) => input.skip(skip)?,
            }
        }
        Some(info)
    }
}

/// Avro binary input; every read is `None` past the end or on a value that
/// does not fit.
struct AvroInput<'a>(&'a [u8]);

impl<'a> AvroInput<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(taken)
    }

    fn long(&mut self) -> Option<i64> {
        let mut zigzag = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = *self.take(1)?.first()?;
            zigzag |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some((zigzag >> 1) as i64 ^ -((zigzag & 1) as i64));
            }
        }
        None
    }

    fn int(&mut self) -> Option<i32> {
        i32::try_from(self.long()?).ok()
    }

    fn length_prefixed(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.long()?).ok()?;
        self.take(len)
    }

    fn string(&mut self) -> Option<String> {
        std::str::from_utf8(self.length_prefixed()?)
            .ok()
            .map(str::to_string)
    }

    fn skip(&mut self, skip: &Skip) -> Option<()> {
        match skip {
            Skip::Fixed(len) => {
                self.take(*len)?;
            }
            Skip::Varint => {
                self.long()?;
            }
            Skip::LengthPrefixed => {
                self.length_prefixed()?;
            }
            Skip::Blocks(parts) => loop {
                let count = match self.long()? {
                    0 => break,
                    // A negative count is followed by the block's byte size.
                    count if count < 0 => {
                        self.long()?;
                        count.checked_neg()?
                    }
                    count => count,
                };
                for _ in 0..count {
                    for part in parts {
                        self.skip(part)?;
                    }
                }
            },
            Skip::Union(variants) => {
                let branch = usize::try_from(self.long()?).ok()?;
                self.skip(variants.get(branch)?)?;
            }
            Skip::Record(fields) => {
                for field in fields {
                    self.skip(field)?;
                }
            }
        }
        Some(())
    }
}

/// Decode a column_stats / partition_stats Avro payload.
///
/// Returns `None` when the record carries no `ColumnStatsMetadata` (e.g. a
/// files or record_index record read from a mixed scan).
pub fn decode_column_stats_entry(
    bytes: &[u8],
    writer_schema: Option<&Schema>,
) -> Result<Option<ColumnStatsMetadata>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let schema = match writer_schema {
        Some(s) => s,
        None => metadata_schema()?,
    };
    let value = apache_avro::from_avro_datum(schema, &mut &bytes[..], None)?;
    let Value::Record(fields) = value else {
        return Err(CoreError::MetadataTable(
            "column_stats payload must be an Avro record".to_string(),
        ));
    };
    for (name, field_value) in fields {
        if name != "ColumnStatsMetadata" {
            continue;
        }
        match field_value {
            Value::Union(0, _) | Value::Null => return Ok(None),
            Value::Union(1, inner) => {
                let Value::Record(stat_fields) = *inner else {
                    return Err(CoreError::MetadataTable(
                        "ColumnStatsMetadata must be a record".to_string(),
                    ));
                };
                let mut out = ColumnStatsMetadata {
                    file_name: String::new(),
                    column_name: String::new(),
                    min_value: None,
                    max_value: None,
                    value_count: 0,
                    null_count: 0,
                    total_size: 0,
                    total_uncompressed_size: 0,
                    is_deleted: false,
                    is_tight_bound: false,
                    decoded_value_type_ordinal: None,
                };
                let mut value_type_ordinal: Option<i32> = None;
                let mut value_type_info: Option<String> = None;
                for (fname, fval) in stat_fields {
                    match (fname.as_str(), fval) {
                        ("fileName", Value::Union(1, v)) => {
                            if let Value::String(s) = *v {
                                out.file_name = s;
                            }
                        }
                        ("valueType", Value::Union(1, v)) => {
                            if let Value::Record(info) = *v {
                                for (iname, ival) in info {
                                    match (iname.as_str(), ival) {
                                        ("typeOrdinal", Value::Int(ordinal)) => {
                                            value_type_ordinal = Some(ordinal);
                                        }
                                        ("additionalInfo", Value::Union(1, info)) => {
                                            if let Value::String(info) = *info {
                                                value_type_info = Some(info);
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                        ("columnName", Value::Union(1, v)) => {
                            if let Value::String(s) = *v {
                                out.column_name = s;
                            }
                        }
                        ("minValue", v) => out.min_value = unwrap_stat_value(v),
                        ("maxValue", v) => out.max_value = unwrap_stat_value(v),
                        ("valueCount", Value::Union(1, v)) => {
                            if let Value::Long(n) = *v {
                                out.value_count = n;
                            }
                        }
                        ("nullCount", Value::Union(1, v)) => {
                            if let Value::Long(n) = *v {
                                out.null_count = n;
                            }
                        }
                        ("totalSize", Value::Union(1, v)) => {
                            if let Value::Long(n) = *v {
                                out.total_size = n;
                            }
                        }
                        ("totalUncompressedSize", Value::Union(1, v)) => {
                            if let Value::Long(n) = *v {
                                out.total_uncompressed_size = n;
                            }
                        }
                        ("isDeleted", Value::Boolean(b)) => out.is_deleted = b,
                        ("isTightBound", Value::Boolean(b)) => out.is_tight_bound = b,
                        _ => {}
                    }
                }
                // V2 records carry logical types in valueType over primitive
                // wrappers — lift them back to typed stat values.
                if let Some(ordinal) = value_type_ordinal {
                    let info = value_type_info.as_deref();
                    out.min_value = out.min_value.map(|v| lift_stat_value(v, ordinal, info));
                    out.max_value = out.max_value.map(|v| lift_stat_value(v, ordinal, info));
                    out.decoded_value_type_ordinal = Some(ordinal);
                }
                return Ok(Some(out));
            }
            _ => {}
        }
    }
    Ok(None)
}

/// Lift a V2 primitive-wrapped value to its logical type per the Java
/// `ValueType` ordinal carried in `valueType`.
///
/// Millisecond types (Spark writes them for `*-millis` Avro columns) are
/// lifted to the micros variants footer extraction produces, so stats of one
/// column compare by value whichever writer produced them.
fn lift_stat_value(value: ColumnStatValue, ordinal: i32, info: Option<&str>) -> ColumnStatValue {
    let millis_to_micros = |v: i64| v.checked_mul(1_000);
    match (value, ordinal) {
        // DECIMAL carries "precision,scale" in additionalInfo.
        (ColumnStatValue::Bytes(bytes), 10) => {
            let decimal = info.and_then(|info| {
                let (precision, scale) = info.split_once(',')?;
                Some(ColumnStatValue::Decimal {
                    unscaled: i128_from_be_bytes(&bytes)?,
                    precision: precision.trim().parse().ok()?,
                    scale: scale.trim().parse().ok()?,
                })
            });
            decimal.unwrap_or(ColumnStatValue::Bytes(bytes))
        }
        (ColumnStatValue::Int(v), 12) => ColumnStatValue::Date(v),
        (ColumnStatValue::Int(v), 13) => ColumnStatValue::TimeMicros(i64::from(v) * 1_000),
        (ColumnStatValue::Long(v), 14) => ColumnStatValue::TimeMicros(v),
        (ColumnStatValue::Long(v), 15) => match millis_to_micros(v) {
            Some(micros) => ColumnStatValue::TimestampMicros(micros),
            None => ColumnStatValue::Long(v),
        },
        (ColumnStatValue::Long(v), 16) => ColumnStatValue::TimestampMicros(v),
        (ColumnStatValue::Long(v), 18) => match millis_to_micros(v) {
            Some(micros) => ColumnStatValue::LocalTimestampMicros(micros),
            None => ColumnStatValue::Long(v),
        },
        (ColumnStatValue::Long(v), 19) => ColumnStatValue::LocalTimestampMicros(v),
        (value, _) => value,
    }
}

/// The millisecond `ValueType` ordinal a decoded record carried, when its
/// values were lifted from it to micros by [`lift_stat_value`]. Java's merge
/// keeps the newer record's value type, so a re-encoded record writes it back,
/// but only while every bound is a whole millisecond: a bound merged in from a
/// micros record would otherwise round, and a max rounded down prunes files
/// that hold matching rows.
fn millis_value_type(
    decoded: Option<i32>,
    min: Option<&ColumnStatValue>,
    max: Option<&ColumnStatValue>,
) -> Option<i32> {
    let whole_millis = |value: &ColumnStatValue| match value {
        ColumnStatValue::TimeMicros(v)
        | ColumnStatValue::TimestampMicros(v)
        | ColumnStatValue::LocalTimestampMicros(v) => v.rem_euclid(1_000) == 0,
        _ => false,
    };
    let ordinal = match (decoded?, min.or(max)?) {
        (13, ColumnStatValue::TimeMicros(_))
        | (15, ColumnStatValue::TimestampMicros(_))
        | (18, ColumnStatValue::LocalTimestampMicros(_)) => decoded,
        _ => None,
    };
    ordinal.filter(|_| min.into_iter().chain(max).all(whole_millis))
}

/// Inverse of the millisecond lifts in [`lift_stat_value`]: `TIME_MILLIS` is
/// an int, the timestamp types a long. Values are whole milliseconds here.
fn micros_to_millis(value: &ColumnStatValue) -> Result<ColumnStatValue> {
    Ok(match value {
        ColumnStatValue::TimeMicros(v) => {
            ColumnStatValue::Int(i32::try_from(v / 1_000).map_err(|_| {
                CoreError::MetadataTable(format!("time {v} micros does not fit TIME_MILLIS"))
            })?)
        }
        ColumnStatValue::TimestampMicros(v) | ColumnStatValue::LocalTimestampMicros(v) => {
            ColumnStatValue::Long(v / 1_000)
        }
        other => other.clone(),
    })
}

/// Inverse of [`wrap_stat_value`]: union branch → typed stat value.
fn unwrap_stat_value(value: Value) -> Option<ColumnStatValue> {
    let Value::Union(branch, inner) = value else {
        return None;
    };
    let Value::Record(fields) = *inner else {
        return None;
    };
    let (_, inner_value) = fields.into_iter().find(|(name, _)| name == "value")?;
    match (branch, inner_value) {
        (1, Value::Boolean(v)) => Some(ColumnStatValue::Boolean(v)),
        (2, Value::Int(v)) => Some(ColumnStatValue::Int(v)),
        (3, Value::Long(v)) => Some(ColumnStatValue::Long(v)),
        (4, Value::Float(v)) => Some(ColumnStatValue::Float(v)),
        (5, Value::Double(v)) => Some(ColumnStatValue::Double(v)),
        (6, Value::Bytes(v)) => Some(ColumnStatValue::Bytes(v)),
        (7, Value::String(v)) => Some(ColumnStatValue::String(v)),
        // DateWrapper and LocalDateWrapper both carry epoch days.
        (8 | 12, Value::Int(v) | Value::Date(v)) => Some(ColumnStatValue::Date(v)),
        (10, Value::Long(v) | Value::TimeMicros(v)) => Some(ColumnStatValue::TimeMicros(v)),
        (11, Value::Long(v) | Value::TimestampMicros(v)) => {
            Some(ColumnStatValue::TimestampMicros(v))
        }
        (9, Value::Decimal(v)) => Some(ColumnStatValue::Decimal {
            unscaled: i128_from_be_bytes(&Vec::<u8>::try_from(&v).ok()?)?,
            precision: V1_DECIMAL_PRECISION,
            scale: V1_DECIMAL_SCALE,
        }),
        (9, Value::Bytes(v)) => Some(ColumnStatValue::Decimal {
            unscaled: i128_from_be_bytes(&v)?,
            precision: V1_DECIMAL_PRECISION,
            scale: V1_DECIMAL_SCALE,
        }),
        _ => None,
    }
}

/// Precision and scale of the V1 `DecimalWrapper` value (`decimal(30,15)`).
pub(crate) const V1_DECIMAL_PRECISION: u8 = 30;
pub(crate) const V1_DECIMAL_SCALE: i8 = 15;

/// Java `BigInteger.toByteArray`: minimal big-endian two's complement.
pub(crate) fn i128_to_be_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start < bytes.len() - 1 {
        let (lead, next) = (bytes[start], bytes[start + 1]);
        if (lead == 0x00 && next & 0x80 == 0) || (lead == 0xff && next & 0x80 != 0) {
            start += 1;
        } else {
            break;
        }
    }
    bytes[start..].to_vec()
}

/// Big-endian two's complement bytes as an `i128`; `None` beyond 16 bytes.
pub(crate) fn i128_from_be_bytes(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xff } else { 0x00 };
    let mut buf = [fill; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(buf))
}

/// `unscaled * 10^(to - from)`; `None` on overflow or when lowering the scale
/// would drop non-zero digits.
pub(crate) fn rescale_decimal(unscaled: i128, from: i8, to: i8) -> Option<i128> {
    let diff = i32::from(to) - i32::from(from);
    let factor = 10_i128.checked_pow(diff.unsigned_abs())?;
    if diff >= 0 {
        unscaled.checked_mul(factor)
    } else {
        (unscaled % factor == 0).then(|| unscaled / factor)
    }
}

fn uuid_from_u64_pair(high: u64, low: u64) -> String {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&high.to_be_bytes());
    bytes[8..].copy_from_slice(&low.to_be_bytes());
    let (a, b, c, d, e) = (
        u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
        u16::from_be_bytes([bytes[4], bytes[5]]),
        u16::from_be_bytes([bytes[6], bytes[7]]),
        u16::from_be_bytes([bytes[8], bytes[9]]),
        &bytes[10..16],
    );
    format!(
        "{a:08x}-{b:04x}-{c:04x}-{d:04x}-{}",
        e.iter().map(|x| format!("{x:02x}")).collect::<String>()
    )
}

/// Encode a column_stats metadata record (type = 3).
pub fn encode_column_stats(
    metadata: &ColumnStatsMetadata,
    version: StatsIndexVersion,
) -> Result<Vec<u8>> {
    encode_column_stats_record(metadata, MetadataRecordType::ColumnStats, version)
}

/// Encode a partition_stats metadata record (type = 6).
///
/// Uses the same `ColumnStatsMetadata` Avro shape as column_stats.
pub fn encode_partition_stats(
    metadata: &ColumnStatsMetadata,
    version: StatsIndexVersion,
) -> Result<Vec<u8>> {
    encode_column_stats_record(metadata, MetadataRecordType::PartitionStats, version)
}

fn encode_column_stats_record(
    metadata: &ColumnStatsMetadata,
    record_type: MetadataRecordType,
    version: StatsIndexVersion,
) -> Result<Vec<u8>> {
    let sample = metadata.min_value.as_ref().or(metadata.max_value.as_ref());
    let millis_ordinal = match version {
        StatsIndexVersion::V1 => None,
        StatsIndexVersion::V2 => millis_value_type(
            metadata.decoded_value_type_ordinal,
            metadata.min_value.as_ref(),
            metadata.max_value.as_ref(),
        ),
    };
    let bound = |value: Option<&ColumnStatValue>| -> Result<Value> {
        match (millis_ordinal, value) {
            (Some(_), Some(value)) => wrap_stat_value(Some(&micros_to_millis(value)?), version),
            _ => wrap_stat_value(value, version),
        }
    };
    let payload = Value::Union(
        1,
        Box::new(Value::Record(vec![
            (
                "fileName".to_string(),
                Value::Union(1, Box::new(Value::String(metadata.file_name.clone()))),
            ),
            (
                "columnName".to_string(),
                Value::Union(1, Box::new(Value::String(metadata.column_name.clone()))),
            ),
            ("minValue".to_string(), bound(metadata.min_value.as_ref())?),
            ("maxValue".to_string(), bound(metadata.max_value.as_ref())?),
            (
                "valueCount".to_string(),
                Value::Union(1, Box::new(Value::Long(metadata.value_count))),
            ),
            (
                "nullCount".to_string(),
                Value::Union(1, Box::new(Value::Long(metadata.null_count))),
            ),
            (
                "totalSize".to_string(),
                Value::Union(1, Box::new(Value::Long(metadata.total_size))),
            ),
            (
                "totalUncompressedSize".to_string(),
                Value::Union(1, Box::new(Value::Long(metadata.total_uncompressed_size))),
            ),
            ("isDeleted".to_string(), Value::Boolean(metadata.is_deleted)),
            (
                "isTightBound".to_string(),
                Value::Boolean(metadata.is_tight_bound),
            ),
            // V1 leaves valueType null (Java ValueMetadata.V1EmptyMetadata);
            // V2 (tv9+) carries HoodieValueTypeInfo. Ordinal derives from the
            // stat values, or is the millisecond type they were decoded from;
            // all-null columns fall back to NULL (ordinal 1).
            (
                "valueType".to_string(),
                match version {
                    StatsIndexVersion::V1 => null_union(),
                    StatsIndexVersion::V2 => {
                        let ordinal = millis_ordinal.unwrap_or_else(|| {
                            sample.map(ColumnStatValue::value_type_ordinal).unwrap_or(1)
                        });
                        let additional_info = match sample {
                            Some(ColumnStatValue::Decimal {
                                precision, scale, ..
                            }) => Value::Union(
                                1,
                                Box::new(Value::String(format!("{precision},{scale}"))),
                            ),
                            _ => null_union(),
                        };
                        Value::Union(
                            1,
                            Box::new(Value::Record(vec![
                                ("typeOrdinal".to_string(), Value::Int(ordinal)),
                                ("additionalInfo".to_string(), additional_info),
                            ])),
                        )
                    }
                },
            ),
        ])),
    );
    encode_metadata_record(vec![
        ("key".to_string(), Value::String(String::new())),
        ("type".to_string(), Value::Int(record_type as i32)),
        ("filesystemMetadata".to_string(), null_union()),
        ("BloomFilterMetadata".to_string(), null_union()),
        ("ColumnStatsMetadata".to_string(), payload),
        ("recordIndexMetadata".to_string(), null_union()),
        ("SecondaryIndexMetadata".to_string(), null_union()),
    ])
}

/// Avro union branch indices for minValue/maxValue wrappers (null = 0).
///
/// V2 (tv9+) writes logical types via PRIMITIVE wrappers — the logical type
/// lives in `valueType` instead (Java `ValueType.primitiveWrapperType`):
/// Date → IntWrapper; TimeMicros / TimestampMicros / LocalTimestampMicros →
/// LongWrapper.
fn wrap_stat_value(value: Option<&ColumnStatValue>, version: StatsIndexVersion) -> Result<Value> {
    let Some(value) = value else {
        return Ok(null_union());
    };
    if version == StatsIndexVersion::V2 {
        let (branch, inner) = match value {
            ColumnStatValue::Boolean(v) => (1, Value::Boolean(*v)),
            ColumnStatValue::Int(v) | ColumnStatValue::Date(v) => (2, Value::Int(*v)),
            ColumnStatValue::Long(v)
            | ColumnStatValue::TimeMicros(v)
            | ColumnStatValue::TimestampMicros(v)
            | ColumnStatValue::LocalTimestampMicros(v) => (3, Value::Long(*v)),
            ColumnStatValue::Float(v) => (4, Value::Float(*v)),
            ColumnStatValue::Double(v) => (5, Value::Double(*v)),
            ColumnStatValue::Bytes(v) => (6, Value::Bytes(v.clone())),
            ColumnStatValue::String(v) => (7, Value::String(v.clone())),
            ColumnStatValue::Decimal { unscaled, .. } => {
                (6, Value::Bytes(i128_to_be_bytes(*unscaled)))
            }
        };
        return Ok(Value::Union(
            branch,
            Box::new(Value::Record(vec![("value".to_string(), inner)])),
        ));
    }
    let (branch, inner) = match value {
        ColumnStatValue::Boolean(v) => (
            1,
            Value::Record(vec![("value".to_string(), Value::Boolean(*v))]),
        ),
        ColumnStatValue::Int(v) => (
            2,
            Value::Record(vec![("value".to_string(), Value::Int(*v))]),
        ),
        ColumnStatValue::Long(v) => (
            3,
            Value::Record(vec![("value".to_string(), Value::Long(*v))]),
        ),
        ColumnStatValue::Float(v) => (
            4,
            Value::Record(vec![("value".to_string(), Value::Float(*v))]),
        ),
        ColumnStatValue::Double(v) => (
            5,
            Value::Record(vec![("value".to_string(), Value::Double(*v))]),
        ),
        ColumnStatValue::Bytes(v) => (
            6,
            Value::Record(vec![("value".to_string(), Value::Bytes(v.clone()))]),
        ),
        ColumnStatValue::String(v) => (
            7,
            Value::Record(vec![("value".to_string(), Value::String(v.clone()))]),
        ),
        ColumnStatValue::Date(v) => (
            8,
            Value::Record(vec![("value".to_string(), Value::Int(*v))]),
        ),
        // DecimalWrapper holds decimal(30,15): Java upcasts every value to
        // that scale (HoodieTableMetadataUtil.tryUpcastDecimal).
        ColumnStatValue::Decimal {
            unscaled, scale, ..
        } => {
            let upcast = rescale_decimal(*unscaled, *scale, V1_DECIMAL_SCALE).ok_or_else(|| {
                CoreError::MetadataTable(format!(
                    "decimal {unscaled} at scale {scale} does not fit the V1 DecimalWrapper"
                ))
            })?;
            (
                9,
                Value::Record(vec![(
                    "value".to_string(),
                    Value::Decimal(apache_avro::Decimal::from(i128_to_be_bytes(upcast))),
                )]),
            )
        }
        ColumnStatValue::TimeMicros(v) => (
            10,
            Value::Record(vec![("value".to_string(), Value::Long(*v))]),
        ),
        // V1 has no local-timestamp wrapper; both map to TimestampMicros.
        ColumnStatValue::TimestampMicros(v) | ColumnStatValue::LocalTimestampMicros(v) => (
            11,
            Value::Record(vec![("value".to_string(), Value::Long(*v))]),
        ),
    };
    Ok(Value::Union(branch, Box::new(inner)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_column_stats_v1_test(m: &ColumnStatsMetadata) -> Result<Vec<u8>> {
        encode_column_stats(m, StatsIndexVersion::V1)
    }

    fn encode_partition_stats_v1_test(m: &ColumnStatsMetadata) -> Result<Vec<u8>> {
        encode_partition_stats(m, StatsIndexVersion::V1)
    }

    fn avro_key_field(bytes: &[u8]) -> String {
        let value = apache_avro::from_avro_datum(metadata_schema().unwrap(), &mut &bytes[..], None)
            .unwrap();
        let Value::Record(fields) = value else {
            panic!("expected record");
        };
        for (name, field) in fields {
            if name == "key" {
                return match field {
                    Value::String(s) => s,
                    other => panic!("unexpected key value: {other:?}"),
                };
            }
        }
        panic!("missing key field");
    }

    #[test]
    fn embedded_metadata_schema_has_java_string_props() {
        let json = hoodie_metadata_schema_json().unwrap();
        assert!(
            json.contains("avro.java.string"),
            "HFile-embedded schema must request Java String decoding"
        );
        assert!(
            json.contains("\"type\":\"map\"") && json.contains("avro.java.string"),
            "map types need java.string for map-key typing: {json}"
        );
    }

    #[test]
    fn metadata_records_carry_null_meta_fields_like_java() {
        let schema: serde_json::Value =
            serde_json::from_str(hoodie_metadata_schema_json().unwrap()).unwrap();
        assert_eq!(schema["name"], "HoodieMetadataRecord");
        let fields = schema["fields"].as_array().unwrap();
        for (field, name) in fields.iter().zip(MetaField::field_names()) {
            assert_eq!(
                field,
                &serde_json::json!({"name": name, "type": ["null", "string"], "doc": "", "default": null})
            );
        }
        assert_eq!(fields[5]["name"], "key");

        // Byte for byte what Spark 1.1.1 writes for an empty `__all_partitions__`:
        // five null meta fields, empty key, type 1, empty map, four null indexes.
        assert_eq!(
            encode_all_partitions(Vec::new()).unwrap(),
            [0, 0, 0, 0, 0, 0, 2, 2, 0, 0, 0, 0, 0]
        );
    }

    #[test]
    fn encode_files_record_clears_avro_key_for_hfile_interop() {
        let bytes = encode_files_record(
            "city=sf",
            MetadataRecordType::Files,
            [FilesMetadataEntry {
                name: "f.parquet".to_string(),
                size: 10,
                is_deleted: false,
            }],
        )
        .unwrap();
        assert_eq!(avro_key_field(&bytes), "");
    }

    fn sample_record_index_entries() -> [RecordIndexEntry; 4] {
        [
            RecordIndexEntry {
                record_key: "k".to_string(),
                partition_path: String::new(),
                file_id: "3f2504e0-4f89-11d3-9a0c-0305e82c3301-0".to_string(),
                instant_time_millis: 1_700_000_000_123,
                is_deleted: false,
            },
            RecordIndexEntry {
                record_key: "k".to_string(),
                partition_path: "city=san_francisco".to_string(),
                file_id: "3f2504e0-4f89-11d3-9a0c-0305e82c3301".to_string(),
                instant_time_millis: 0,
                is_deleted: false,
            },
            RecordIndexEntry {
                record_key: "k".to_string(),
                partition_path: format!("city={}", "x".repeat(200)),
                file_id: "3f2504e0-4f89-11d3-9a0c-0305e82c3301-7".to_string(),
                instant_time_millis: i64::MIN,
                is_deleted: false,
            },
            RecordIndexEntry {
                record_key: "k".to_string(),
                partition_path: "p=\u{e9}t\u{e9}".to_string(),
                file_id: "not-a-uuid-file-id".to_string(),
                instant_time_millis: -1,
                is_deleted: false,
            },
        ]
    }

    /// Every value survives a JSON round trip, also through
    /// `serde_json::Value` as a checkpointed `WriteStatus` does, including
    /// the floats and decimals a JSON number cannot hold.
    #[test]
    fn column_stat_value_json_round_trip() {
        let values = [
            ColumnStatValue::Boolean(true),
            ColumnStatValue::Int(-7),
            ColumnStatValue::Long(i64::MIN),
            ColumnStatValue::Float(0.1),
            ColumnStatValue::Float(-0.0),
            ColumnStatValue::Float(f32::MAX),
            ColumnStatValue::Float(f32::MIN_POSITIVE),
            ColumnStatValue::Float(f32::from_bits(1)),
            ColumnStatValue::Float(16_777_215.0),
            ColumnStatValue::Float(f32::INFINITY),
            ColumnStatValue::Float(f32::NAN),
            ColumnStatValue::Double(f64::MIN_POSITIVE),
            ColumnStatValue::Double(f64::from_bits(1)),
            ColumnStatValue::Double(f64::MAX),
            ColumnStatValue::Double(1.1234567890123461),
            ColumnStatValue::Double(0.1 + 0.2),
            ColumnStatValue::Double(f64::NEG_INFINITY),
            ColumnStatValue::Double(f64::NAN),
            ColumnStatValue::Bytes(vec![0, 255]),
            ColumnStatValue::String("é".to_string()),
            ColumnStatValue::Date(-1),
            ColumnStatValue::TimeMicros(1),
            ColumnStatValue::TimestampMicros(2),
            ColumnStatValue::LocalTimestampMicros(3),
            ColumnStatValue::Decimal {
                unscaled: i128::MIN,
                precision: 38,
                scale: -2,
            },
        ];
        for value in values {
            let json = serde_json::to_string(&value).unwrap();
            let back: ColumnStatValue = serde_json::from_str(&json).unwrap();
            let tree = serde_json::from_str::<serde_json::Value>(&json).unwrap();
            let via_tree: ColumnStatValue = serde_json::from_value(tree).unwrap();
            // Debug output tells NaN from NaN and -0.0 from 0.0.
            for back in [back, via_tree] {
                assert_eq!(format!("{back:?}"), format!("{value:?}"), "{json}");
            }
        }
        for (value, json) in [
            (
                ColumnStatValue::Double(f64::INFINITY),
                r#"{"double":"Infinity"}"#,
            ),
            (
                ColumnStatValue::Double(1.1234567890123461),
                r#"{"double":"1.1234567890123461"}"#,
            ),
            (ColumnStatValue::Float(0.1), r#"{"float":"0.1"}"#),
        ] {
            assert_eq!(serde_json::to_string(&value).unwrap(), json);
        }
        // Other spellings `str::parse` accepts, and JSON numbers, which do
        // not parse exactly, are refused.
        for json in [
            r#"{"float":"inf"}"#,
            r#"{"double":"nan"}"#,
            r#"{"double":"1e999"}"#,
            r#"{"double":1.5}"#,
            r#"{"float":1}"#,
        ] {
            assert!(
                serde_json::from_str::<ColumnStatValue>(json).is_err(),
                "{json}"
            );
        }
    }

    #[test]
    fn encode_record_index_matches_generic_avro_encoding() {
        for entry in &sample_record_index_entries() {
            let fast = encode_record_index_entry(entry).unwrap();
            let generic = encode_record_index_entry_generic(entry).unwrap();
            assert_eq!(fast, generic, "entry {entry:?}");
            let decoded = decode_record_index_entry("k", &fast, None)
                .unwrap()
                .unwrap();
            assert_eq!(decoded.file_id, entry.file_id);
            assert_eq!(decoded.partition_path, entry.partition_path);
            assert_eq!(decoded.instant_time_millis, entry.instant_time_millis);
        }
    }

    #[test]
    fn encode_record_index_clears_avro_key_for_hfile_interop() {
        let bytes = encode_record_index_entry(&RecordIndexEntry {
            record_key: "id-1".to_string(),
            partition_path: String::new(),
            file_id: "fg-0".to_string(),
            instant_time_millis: 1,
            is_deleted: false,
        })
        .unwrap();
        assert_eq!(avro_key_field(&bytes), "");
    }

    #[test]
    fn encode_column_stats_clears_avro_key_and_sets_type() {
        let bytes = encode_column_stats_v1_test(&ColumnStatsMetadata {
            file_name: "f.parquet".to_string(),
            column_name: "id".to_string(),
            min_value: Some(ColumnStatValue::Long(1)),
            max_value: Some(ColumnStatValue::Long(10)),
            value_count: 10,
            null_count: 0,
            total_size: 100,
            total_uncompressed_size: 200,
            is_deleted: false,
            is_tight_bound: false,
            decoded_value_type_ordinal: None,
        })
        .unwrap();
        assert_eq!(avro_key_field(&bytes), "");
        let value = apache_avro::from_avro_datum(metadata_schema().unwrap(), &mut &bytes[..], None)
            .unwrap();
        let Value::Record(fields) = value else {
            panic!("expected record");
        };
        let mut saw_type = false;
        let mut saw_payload = false;
        for (name, field) in fields {
            match (name.as_str(), field) {
                ("type", Value::Int(3)) => saw_type = true,
                ("ColumnStatsMetadata", Value::Union(1, _)) => saw_payload = true,
                _ => {}
            }
        }
        assert!(saw_type && saw_payload);
    }

    #[test]
    fn encode_partition_stats_uses_type_six() {
        let bytes = encode_partition_stats_v1_test(&ColumnStatsMetadata {
            file_name: ".".to_string(),
            column_name: "id".to_string(),
            min_value: Some(ColumnStatValue::Int(1)),
            max_value: Some(ColumnStatValue::Int(2)),
            value_count: 2,
            null_count: 0,
            total_size: 10,
            total_uncompressed_size: 20,
            is_deleted: false,
            is_tight_bound: true,
            decoded_value_type_ordinal: None,
        })
        .unwrap();
        let value = apache_avro::from_avro_datum(metadata_schema().unwrap(), &mut &bytes[..], None)
            .unwrap();
        let Value::Record(fields) = value else {
            panic!("expected record");
        };
        assert!(
            fields
                .iter()
                .any(|(n, v)| n == "type" && matches!(v, Value::Int(6)))
        );
    }

    #[test]
    fn encode_record_index_uses_uuid_bits_when_file_id_is_uuid() {
        let file_id = "184e0720-0b37-4e8b-b23a-5646f6c2fe94-0";
        let bytes = encode_record_index_entry(&RecordIndexEntry {
            record_key: "id-1".to_string(),
            partition_path: "city=sf".to_string(),
            file_id: file_id.to_string(),
            instant_time_millis: 1,
            is_deleted: false,
        })
        .unwrap();
        let decoded = decode_record_index_entry("id-1", &bytes, None)
            .unwrap()
            .unwrap();
        assert_eq!(decoded.file_id, file_id);
    }

    /// The info read straight from `bytes`, which must be what the generic
    /// decoder reads from them.
    fn direct_record_index_info(schema: &Schema, bytes: &[u8]) -> Option<RecordIndexInfo> {
        let layout = RecordIndexLayout::of(schema).expect("the schema should have a layout");
        let direct = layout
            .read(bytes)
            .expect("the payload should read directly");
        assert_eq!(direct, read_record_index_info(schema, bytes).unwrap());
        direct
    }

    #[test]
    fn test_record_index_layout_reads_what_the_generic_decoder_reads() {
        let schema = metadata_schema().unwrap();
        let file_ids = [
            "3f2504e0-4f89-11d3-9a0c-0305e82c3301-7",
            "3f2504e0-4f89-11d3-9a0c-0305e82c3301",
            "not-a-uuid-file-id",
        ];
        let partitions = ["", "city=sf", "p=\u{e9}t\u{e9}"];
        for file_id in file_ids {
            for partition in partitions {
                for instant_time_millis in [0, -1, 1_780_000_000_000, i64::MIN, i64::MAX] {
                    let bytes =
                        encode_record_index_location(partition, file_id, instant_time_millis);
                    let entry = direct_record_index_info(schema, &bytes)
                        .expect("an entry")
                        .into_location();
                    assert_eq!(entry.record_key, "");
                    assert_eq!(entry.file_id, file_id);
                    assert_eq!(entry.partition_path, partition);
                    assert_eq!(entry.instant_time_millis, instant_time_millis);
                }
            }
        }
    }

    #[test]
    fn test_record_index_layout_reads_other_partitions_payloads_as_no_entry() {
        let schema = metadata_schema().unwrap();
        let files = encode_files_record(
            "city=sf",
            MetadataRecordType::Files,
            [FilesMetadataEntry {
                name: "f.parquet".to_string(),
                size: 100,
                is_deleted: false,
            }],
        )
        .unwrap();
        let stats = encode_column_stats_v1_test(&ColumnStatsMetadata {
            file_name: "f.parquet".to_string(),
            column_name: "id".to_string(),
            min_value: Some(ColumnStatValue::Long(1)),
            max_value: Some(ColumnStatValue::String("z".to_string())),
            value_count: 10,
            null_count: 0,
            total_size: 100,
            total_uncompressed_size: 200,
            is_deleted: false,
            is_tight_bound: false,
            decoded_value_type_ordinal: None,
        })
        .unwrap();
        for bytes in [files, stats] {
            assert_eq!(direct_record_index_info(schema, &bytes), None);
            assert!(
                decode_record_index_entry("k", &bytes, None)
                    .unwrap()
                    .is_none()
            );
        }
    }

    /// A writer schema that orders the info fields differently and puts every
    /// kind of value ahead of them.
    const REORDERED_RECORD_INDEX_SCHEMA: &str = r#"{
        "type": "record", "name": "HoodieMetadataRecord",
        "namespace": "org.apache.hudi.avro.model",
        "fields": [
            {"name": "key", "type": "string"},
            {"name": "tags", "type": {"type": "array", "items": "long"}},
            {"name": "props", "type": {"type": "map", "values": ["null", "double"]}},
            {"name": "kind", "type": {"type": "enum", "name": "Kind", "symbols": ["A", "B"]}},
            {"name": "digest", "type": {"type": "fixed", "name": "Digest", "size": 4}},
            {"name": "flag", "type": "boolean"},
            {"name": "ratio", "type": "float"},
            {"name": "nested", "type": {"type": "record", "name": "Nested", "fields": [
                {"name": "x", "type": "int"},
                {"name": "y", "type": "bytes"}
            ]}},
            {"name": "again", "type": "Nested"},
            {"name": "recordIndexMetadata", "type": ["null", {
                "type": "record", "name": "HoodieRecordIndexInfo", "fields": [
                    {"name": "instantTime", "type": ["null", "long"]},
                    {"name": "extra", "type": ["null", "Nested"]},
                    {"name": "partitionName", "type": ["null", "string"]},
                    {"name": "fileId", "type": ["null", "string"]},
                    {"name": "fileIdEncoding", "type": "int"},
                    {"name": "fileIndex", "type": ["null", "int"]}
                ]
            }]},
            {"name": "trailing", "type": "string"}
        ]
    }"#;

    fn reordered_record_index_payload(schema: &Schema, info: Value) -> Vec<u8> {
        let nested = |x: i32| {
            Value::Record(vec![
                ("x".to_string(), Value::Int(x)),
                ("y".to_string(), Value::Bytes(vec![1, 2, 3])),
            ])
        };
        let record = Value::Record(vec![
            ("key".to_string(), Value::String("k".to_string())),
            (
                "tags".to_string(),
                Value::Array(vec![Value::Long(1), Value::Long(-300)]),
            ),
            (
                "props".to_string(),
                Value::Map(HashMap::from([
                    (
                        "a".to_string(),
                        Value::Union(1, Box::new(Value::Double(1.5))),
                    ),
                    ("b".to_string(), Value::Union(0, Box::new(Value::Null))),
                ])),
            ),
            ("kind".to_string(), Value::Enum(1, "B".to_string())),
            ("digest".to_string(), Value::Fixed(4, vec![9, 8, 7, 6])),
            ("flag".to_string(), Value::Boolean(true)),
            ("ratio".to_string(), Value::Float(0.25)),
            ("nested".to_string(), nested(7)),
            ("again".to_string(), nested(-7)),
            ("recordIndexMetadata".to_string(), info),
            ("trailing".to_string(), Value::String("t".to_string())),
        ]);
        apache_avro::to_avro_datum(schema, record).unwrap()
    }

    #[test]
    fn test_record_index_layout_follows_the_writer_schema() {
        let schema = Schema::parse_str(REORDERED_RECORD_INDEX_SCHEMA).unwrap();
        let some = |value: Value| Value::Union(1, Box::new(value));
        let info = some(Value::Record(vec![
            ("instantTime".to_string(), some(Value::Long(42))),
            (
                "extra".to_string(),
                some(Value::Record(vec![
                    ("x".to_string(), Value::Int(1)),
                    ("y".to_string(), Value::Bytes(vec![])),
                ])),
            ),
            (
                "partitionName".to_string(),
                some(Value::String("city=sf".to_string())),
            ),
            ("fileId".to_string(), Value::Union(0, Box::new(Value::Null))),
            ("fileIdEncoding".to_string(), Value::Int(1)),
            ("fileIndex".to_string(), some(Value::Int(3))),
        ]));
        let bytes = reordered_record_index_payload(&schema, info);
        let info = direct_record_index_info(&schema, &bytes).expect("an entry");
        assert_eq!(
            info,
            RecordIndexInfo {
                partition_path: "city=sf".to_string(),
                file_index: Some(3),
                file_id_encoding: 1,
                instant_time_millis: 42,
                ..Default::default()
            }
        );

        let delete =
            reordered_record_index_payload(&schema, Value::Union(0, Box::new(Value::Null)));
        assert_eq!(direct_record_index_info(&schema, &delete), None);
    }

    /// `bytes` cut short anywhere decodes, or fails, as it does through the
    /// generic decoder.
    fn assert_cut_payload_reads_as_the_generic_decoder_does(schema: &Schema, bytes: &[u8]) {
        let decoder = RecordIndexDecoder::new(Some(schema)).unwrap();
        for len in 0..bytes.len() {
            let cut = &bytes[..len];
            let generic = if cut.is_empty() {
                Ok(None)
            } else {
                read_record_index_info(schema, cut)
            };
            match (decoder.decode("k", cut), generic) {
                (Ok(decoded), Ok(generic)) => {
                    let generic = generic.map(|info| RecordIndexEntry {
                        record_key: "k".to_string(),
                        ..info.into_location()
                    });
                    assert_eq!(decoded, generic, "{len}")
                }
                (Err(_), Err(_)) => {}
                (decoded, generic) => panic!("at {len}: {decoded:?} but generic {generic:?}"),
            }
        }
    }

    #[test]
    fn test_record_index_decoder_reads_a_cut_payload_as_the_generic_decoder_does() {
        let bytes = encode_record_index_location(
            "city=sf",
            "3f2504e0-4f89-11d3-9a0c-0305e82c3301-0",
            1_780_000_000_000,
        );
        assert_cut_payload_reads_as_the_generic_decoder_does(metadata_schema().unwrap(), &bytes);

        // The fields after the info, on an entry and on a delete.
        let schema = Schema::parse_str(REORDERED_RECORD_INDEX_SCHEMA).unwrap();
        let some = |value: Value| Value::Union(1, Box::new(value));
        let info = some(Value::Record(vec![
            ("instantTime".to_string(), some(Value::Long(42))),
            ("extra".to_string(), Value::Union(0, Box::new(Value::Null))),
            (
                "partitionName".to_string(),
                some(Value::String("city=sf".to_string())),
            ),
            ("fileId".to_string(), some(Value::String("f-0".to_string()))),
            ("fileIdEncoding".to_string(), Value::Int(0)),
            (
                "fileIndex".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ]));
        for info in [info, Value::Union(0, Box::new(Value::Null))] {
            let bytes = reordered_record_index_payload(&schema, info);
            assert_cut_payload_reads_as_the_generic_decoder_does(&schema, &bytes);
        }
    }

    #[test]
    fn test_record_index_decoder_reads_a_non_null_first_branch_as_the_generic_decoder_does() {
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieMetadataRecord", "fields": [
                {"name": "recordIndexMetadata", "type": ["string", {
                    "type": "record", "name": "HoodieRecordIndexInfo", "fields": [
                        {"name": "partitionName", "type": ["null", "string"]}
                    ]
                }]},
                {"name": "trailing", "type": "string"}
            ]}"#,
        )
        .unwrap();
        let bytes = apache_avro::to_avro_datum(
            &schema,
            Value::Record(vec![
                (
                    "recordIndexMetadata".to_string(),
                    Value::Union(0, Box::new(Value::String("x".to_string()))),
                ),
                ("trailing".to_string(), Value::String("t".to_string())),
            ]),
        )
        .unwrap();
        // A datum cut right after the branch value fails rather than reading as a delete.
        assert_cut_payload_reads_as_the_generic_decoder_does(&schema, &bytes);
        assert_eq!(
            decode_record_index_entry("k", &bytes, Some(&schema)).unwrap(),
            None
        );
    }

    #[test]
    fn test_record_index_decoder_leaves_an_unexpected_schema_to_the_generic_decoder() {
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieMetadataRecord", "fields": [
                {"name": "recordIndexMetadata", "type": {
                    "type": "record", "name": "HoodieRecordIndexInfo", "fields": [
                        {"name": "partitionName", "type": ["null", "string"]}
                    ]
                }}
            ]}"#,
        )
        .unwrap();
        assert!(RecordIndexLayout::of(&schema).is_none());
        let bytes = apache_avro::to_avro_datum(
            &schema,
            Value::Record(vec![(
                "recordIndexMetadata".to_string(),
                Value::Record(vec![(
                    "partitionName".to_string(),
                    Value::Union(1, Box::new(Value::String("city=sf".to_string()))),
                )]),
            )]),
        )
        .unwrap();
        // Only a union's second branch is read as the info record.
        assert_eq!(
            decode_record_index_entry("k", &bytes, Some(&schema)).unwrap(),
            None
        );
    }

    // High/low bits of the RFC 4122 example UUID 3f2504e0-4f89-11d3-9a0c-0305e82c3301.
    const RFC4122_HIGH: i64 = 0x3f2504e04f8911d3_u64 as i64;
    const RFC4122_LOW: i64 = 0x9a0c0305e82c3301_u64 as i64;
    const RFC4122_FILE_ID: &str = "3f2504e0-4f89-11d3-9a0c-0305e82c3301-0";

    fn present(value: Value) -> Value {
        Value::Union(1, Box::new(value))
    }

    fn decode_record_index_with_from_avro_datum(
        key: &str,
        bytes: &[u8],
        schema: &Schema,
    ) -> Result<Option<RecordIndexEntry>> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let value = apache_avro::from_avro_datum(schema, &mut &bytes[..], None)?;
        let info = decode_record_index_value(value)?;
        Ok(info.map(|info| RecordIndexEntry {
            record_key: key.to_string(),
            ..info.into_location()
        }))
    }

    /// The entry the generic decoder, which the direct read falls back to,
    /// reads from `bytes`.
    fn decode_record_index_generic(
        key: &str,
        bytes: &[u8],
        schema: &Schema,
    ) -> Result<Option<RecordIndexEntry>> {
        let info = read_record_index_info(schema, bytes)?;
        Ok(info.map(|info| RecordIndexEntry {
            record_key: key.to_string(),
            ..info.into_location()
        }))
    }

    fn assert_empty_schemata_hits_ref(bytes: &[u8], schema: &Schema) {
        let err = apache_avro::from_avro_datum_schemata(schema, Vec::new(), &mut &bytes[..], None)
            .expect_err("empty schemata must fail when decoding a Schema::Ref");
        assert!(
            matches!(
                err.details(),
                apache_avro::error::Details::SchemaResolutionError(_)
            ),
            "expected SchemaResolutionError, got {err:?}"
        );
    }

    fn rli_info_value(partition: &str, instant: i64) -> Value {
        present(Value::Record(vec![
            (
                "partitionName".to_string(),
                present(Value::String(partition.to_string())),
            ),
            (
                "fileIdHighBits".to_string(),
                present(Value::Long(RFC4122_HIGH)),
            ),
            (
                "fileIdLowBits".to_string(),
                present(Value::Long(RFC4122_LOW)),
            ),
            ("fileIndex".to_string(), present(Value::Int(0))),
            ("fileId".to_string(), null_union()),
            ("instantTime".to_string(), present(Value::Long(instant))),
            ("fileIdEncoding".to_string(), Value::Int(0)),
            ("position".to_string(), null_union()),
        ]))
    }

    fn parse_mutated_metadata_schema(mutate: impl FnOnce(&mut serde_json::Value)) -> Schema {
        let mut json: serde_json::Value =
            serde_json::from_str(hoodie_metadata_schema_json().unwrap()).unwrap();
        mutate(&mut json);
        Schema::parse_str(&json.to_string()).unwrap()
    }

    fn schema_with_rli_ref() -> Schema {
        parse_mutated_metadata_schema(|json| {
            let fields = json["fields"].as_array_mut().unwrap();
            let idx = fields
                .iter()
                .position(|f| f["name"] == "recordIndexMetadata")
                .unwrap();
            let rli_record = fields[idx]["type"][1].clone();
            fields[idx]["type"] =
                serde_json::json!(["null", "org.apache.hudi.avro.model.HoodieRecordIndexInfo"]);
            fields.insert(
                idx,
                serde_json::json!({
                    "name": "rliDefinition",
                    "type": ["null", rli_record],
                    "default": null
                }),
            );
        })
    }

    /// Regression test for the empty-schemata fast path: when an unvisited
    /// branch (`ColumnStatsMetadata`) holds an external `Schema::Ref`,
    /// `from_avro_datum` fails while building `ResolvedSchema`, whereas
    /// `decode_record_index_entry` succeeds without resolving the full schema.
    #[test]
    fn decode_record_index_skips_schema_resolution_on_fast_path() {
        let external_stats = r#"{
            "namespace": "org.apache.hudi.avro.model",
            "type": "record",
            "name": "ExternalColumnStats",
            "fields": [{"name": "unused", "type": "boolean"}]
        }"#;
        let mut json: serde_json::Value =
            serde_json::from_str(hoodie_metadata_schema_json().unwrap()).unwrap();
        json["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|f| f["name"] == "ColumnStatsMetadata")
            .unwrap()["type"] =
            serde_json::json!(["null", "org.apache.hudi.avro.model.ExternalColumnStats"]);
        let schemas = Schema::parse_list([external_stats, &json.to_string()]).unwrap();
        let schema_with_external_ref = &schemas[1];

        let entry = &sample_record_index_entries()[0];
        let bytes = encode_record_index_entry(entry).unwrap();

        let err = apache_avro::from_avro_datum(schema_with_external_ref, &mut &bytes[..], None)
            .expect_err("from_avro_datum must fail resolving external Schema::Ref");
        assert!(
            matches!(
                err.details(),
                apache_avro::error::Details::SchemaResolutionError(_)
            ),
            "expected SchemaResolutionError, got {err:?}"
        );

        let got = decode_record_index_entry("k", &bytes, Some(schema_with_external_ref)).unwrap();
        assert_eq!(got.as_ref(), Some(entry));
    }

    /// Standard record-index shapes and tombstones decode on the empty-schemata
    /// path and match `from_avro_datum`.
    #[test]
    fn decode_record_index_matches_from_avro_datum_on_standard_and_tombstone_entries() {
        let schema = metadata_schema().unwrap();
        for entry in &sample_record_index_entries() {
            let bytes = encode_record_index_entry(entry).unwrap();
            assert!(
                apache_avro::from_avro_datum_schemata(schema, Vec::new(), &mut &bytes[..], None)
                    .is_ok(),
                "standard record-index payload should not hit Schema::Ref"
            );
            let expected = decode_record_index_with_from_avro_datum("k", &bytes, schema).unwrap();
            assert_eq!(
                decode_record_index_entry("k", &bytes, Some(schema)).unwrap(),
                expected
            );
            assert_eq!(
                decode_record_index_entry("k", &bytes, None).unwrap(),
                expected
            );
        }

        assert_eq!(decode_record_index_entry("k", &[], None).unwrap(), None);
        assert_eq!(
            decode_record_index_entry("k", &[], Some(schema)).unwrap(),
            None
        );
        let null_rli = encode_metadata_record(vec![
            ("key".to_string(), Value::String(String::new())),
            (
                "type".to_string(),
                Value::Int(MetadataRecordType::RecordIndex as i32),
            ),
            ("filesystemMetadata".to_string(), null_union()),
            ("BloomFilterMetadata".to_string(), null_union()),
            ("ColumnStatsMetadata".to_string(), null_union()),
            ("recordIndexMetadata".to_string(), null_union()),
            ("SecondaryIndexMetadata".to_string(), null_union()),
        ])
        .unwrap();
        assert!(
            apache_avro::from_avro_datum_schemata(schema, Vec::new(), &mut &null_rli[..], None)
                .is_ok()
        );
        assert_eq!(
            decode_record_index_entry("k", &null_rli, Some(schema)).unwrap(),
            None
        );
    }

    /// An older writer schema omitting `position` and `SecondaryIndexMetadata`
    /// decodes on the empty-schemata path and matches `from_avro_datum`.
    #[test]
    fn decode_record_index_matches_from_avro_datum_on_older_writer_schema() {
        let older_schema = parse_mutated_metadata_schema(|json| {
            let fields = json["fields"].as_array_mut().unwrap();
            fields.retain(|f| f["name"] != "SecondaryIndexMetadata");
            let rli = fields
                .iter_mut()
                .find(|f| f["name"] == "recordIndexMetadata")
                .unwrap()["type"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|t| t["name"] == "HoodieRecordIndexInfo")
                .unwrap()["fields"]
                .as_array_mut()
                .unwrap();
            rli.retain(|f| f["name"] != "position");
        });
        let older_fields: Vec<(String, Value)> = MetaField::field_names()
            .into_iter()
            .map(|name| (name.to_string(), null_union()))
            .chain([
                ("key".to_string(), Value::String(String::new())),
                (
                    "type".to_string(),
                    Value::Int(MetadataRecordType::RecordIndex as i32),
                ),
                ("filesystemMetadata".to_string(), null_union()),
                ("BloomFilterMetadata".to_string(), null_union()),
                ("ColumnStatsMetadata".to_string(), null_union()),
                (
                    "recordIndexMetadata".to_string(),
                    present(Value::Record(vec![
                        (
                            "partitionName".to_string(),
                            present(Value::String("p=1".to_string())),
                        ),
                        (
                            "fileIdHighBits".to_string(),
                            present(Value::Long(RFC4122_HIGH)),
                        ),
                        (
                            "fileIdLowBits".to_string(),
                            present(Value::Long(RFC4122_LOW)),
                        ),
                        ("fileIndex".to_string(), present(Value::Int(0))),
                        ("fileId".to_string(), null_union()),
                        ("instantTime".to_string(), present(Value::Long(123))),
                        ("fileIdEncoding".to_string(), Value::Int(0)),
                    ])),
                ),
            ])
            .collect();
        let older_bytes =
            apache_avro::to_avro_datum(&older_schema, Value::Record(older_fields)).unwrap();
        assert!(
            apache_avro::from_avro_datum_schemata(
                &older_schema,
                Vec::new(),
                &mut &older_bytes[..],
                None,
            )
            .is_ok()
        );
        assert_eq!(
            decode_record_index_entry("k", &older_bytes, Some(&older_schema)).unwrap(),
            decode_record_index_with_from_avro_datum("k", &older_bytes, &older_schema).unwrap()
        );
    }

    /// A populated `ColumnStatsMetadata.maxValue` traverses a `Schema::Ref`
    /// wrapper (defined inline on `minValue`), so empty-schemata decode fails
    /// with `SchemaResolutionError` and the generic decoder must fall back to
    /// `from_avro_datum` from the start of the slice.
    #[test]
    fn decode_record_index_falls_back_on_populated_column_stats_max_value() {
        let schema = metadata_schema().unwrap();
        let stats_bytes = encode_column_stats(
            &ColumnStatsMetadata {
                file_name: "f.parquet".to_string(),
                column_name: "id".to_string(),
                min_value: Some(ColumnStatValue::Long(1)),
                max_value: Some(ColumnStatValue::Long(10)),
                value_count: 10,
                null_count: 0,
                total_size: 100,
                total_uncompressed_size: 200,
                is_deleted: false,
                is_tight_bound: false,
                decoded_value_type_ordinal: None,
            },
            StatsIndexVersion::V2,
        )
        .unwrap();
        assert_empty_schemata_hits_ref(&stats_bytes, schema);
        let expected = decode_record_index_with_from_avro_datum("k", &stats_bytes, schema).unwrap();
        assert_eq!(
            decode_record_index_generic("k", &stats_bytes, schema).unwrap(),
            expected
        );
        assert_eq!(
            decode_record_index_entry("k", &stats_bytes, Some(schema)).unwrap(),
            expected
        );
        assert_eq!(
            decode_record_index_entry("k", &stats_bytes, Some(schema)).unwrap(),
            None
        );

        // Also carry a populated recordIndexMetadata after ColumnStatsMetadata
        // to prove the fallback rewinds the input slice and decodes the entry.
        let Value::Record(mut mixed_fields) =
            apache_avro::from_avro_datum(schema, &mut &stats_bytes[..], None).unwrap()
        else {
            panic!("expected record");
        };
        for (name, val) in &mut mixed_fields {
            if name == "recordIndexMetadata" {
                *val = rli_info_value("city=sf", 12_345);
            }
        }
        let mixed_bytes = apache_avro::to_avro_datum(schema, Value::Record(mixed_fields)).unwrap();
        assert_empty_schemata_hits_ref(&mixed_bytes, schema);
        let expected = decode_record_index_with_from_avro_datum("k", &mixed_bytes, schema).unwrap();
        assert_eq!(
            decode_record_index_generic("k", &mixed_bytes, schema).unwrap(),
            expected
        );
        let got = decode_record_index_entry("k", &mixed_bytes, Some(schema)).unwrap();
        assert_eq!(got, expected);
        let entry = got.expect("mixed payload carries a recordIndexMetadata entry");
        assert_eq!(entry.file_id, RFC4122_FILE_ID);
        assert_eq!(entry.partition_path, "city=sf");
        assert_eq!(entry.instant_time_millis, 12_345);
    }

    /// When a container writer schema references `HoodieRecordIndexInfo` via an
    /// explicit `Schema::Ref`, empty-schemata decode returns
    /// `SchemaResolutionError` and the generic decoder must fall back to
    /// `from_avro_datum`.
    #[test]
    fn decode_record_index_falls_back_on_explicit_schema_ref() {
        let ref_schema = schema_with_rli_ref();
        let fields: Vec<(String, Value)> = MetaField::field_names()
            .into_iter()
            .map(|name| (name.to_string(), null_union()))
            .chain([
                ("key".to_string(), Value::String(String::new())),
                (
                    "type".to_string(),
                    Value::Int(MetadataRecordType::RecordIndex as i32),
                ),
                ("filesystemMetadata".to_string(), null_union()),
                ("BloomFilterMetadata".to_string(), null_union()),
                ("ColumnStatsMetadata".to_string(), null_union()),
                ("rliDefinition".to_string(), null_union()),
                (
                    "recordIndexMetadata".to_string(),
                    rli_info_value("city=nyc", 99),
                ),
                ("SecondaryIndexMetadata".to_string(), null_union()),
            ])
            .collect();
        let bytes = apache_avro::to_avro_datum(&ref_schema, Value::Record(fields)).unwrap();
        assert_empty_schemata_hits_ref(&bytes, &ref_schema);
        let expected = decode_record_index_with_from_avro_datum("k", &bytes, &ref_schema).unwrap();
        assert_eq!(
            decode_record_index_generic("k", &bytes, &ref_schema).unwrap(),
            expected
        );
        let got = decode_record_index_entry("k", &bytes, Some(&ref_schema)).unwrap();
        assert_eq!(got, expected);
        let entry = got.expect("ref writer schema payload carries a recordIndexMetadata entry");
        assert_eq!(entry.file_id, RFC4122_FILE_ID);
        assert_eq!(entry.partition_path, "city=nyc");
        assert_eq!(entry.instant_time_millis, 99);
    }

    /// Spark-compacted record-index HFile fixture: every record decodes via the
    /// empty-schemata path without fallback and matches `from_avro_datum`.
    #[test]
    fn decode_record_index_spark_hfile_matches_from_avro_datum() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
            "../test/data/metadata_multi_block_hfile/record-index-0009-0_10-71-248_20260830075534042.hfile",
        );
        let mut reader = crate::hfile::HFileReader::new(std::fs::read(&path).unwrap()).unwrap();
        let schema = reader
            .get_avro_schema()
            .unwrap()
            .expect("fixture HFile embeds a writer schema")
            .clone();
        let records = reader.collect_records().unwrap();
        assert!(!records.is_empty());
        for rec in &records {
            let key = rec.key_as_str().unwrap();
            let bytes = rec.value();
            assert!(
                apache_avro::from_avro_datum_schemata(&schema, Vec::new(), &mut &bytes[..], None)
                    .is_ok(),
                "Spark record-index entry {key} should decode on the empty-schemata path"
            );
            let expected = decode_record_index_with_from_avro_datum(key, bytes, &schema).unwrap();
            let got = decode_record_index_entry(key, bytes, Some(&schema)).unwrap();
            assert_eq!(got, expected, "key {key}");
        }
    }

    /// Decode errors are propagated rather than swallowed: both a direct
    /// non-`SchemaResolutionError` failure on the empty-schemata path and a
    /// truncated payload encountered after falling back on `Schema::Ref`.
    #[test]
    fn decode_record_index_propagates_decode_errors() {
        let schema = metadata_schema().unwrap();
        // Union branch 7 (zig-zag 14) is out of range for the first `[null, string]` meta field.
        let bad_branch = [14u8];
        let fast_err =
            apache_avro::from_avro_datum_schemata(schema, Vec::new(), &mut &bad_branch[..], None)
                .expect_err("illegal union branch must fail");
        assert!(!matches!(
            fast_err.details(),
            apache_avro::error::Details::SchemaResolutionError(_)
        ));
        assert!(matches!(
            decode_record_index_entry("k", &bad_branch, Some(schema)),
            Err(CoreError::AvroError(_))
        ));

        // Hits Schema::Ref on `recordIndexMetadata` (triggering fallback), then
        // fails inside `from_avro_datum` on a truncated varint for `fileIdHighBits`.
        let ref_schema = schema_with_rli_ref();
        let truncated_after_ref = [
            0u8, 0, 0, 0, 0,  // five null _hoodie_* meta fields
            0,  // empty key
            10, // type = 5 (zig-zag 10)
            0, 0, 0, 0,    // null fs/bloom/colstats/rliDefinition unions
            2,    // recordIndexMetadata union branch 1 (Schema::Ref)
            0,    // partitionName = null
            2,    // fileIdHighBits union branch 1
            0x80, // truncated varint
        ];
        assert_empty_schemata_hits_ref(&truncated_after_ref, &ref_schema);
        assert!(
            apache_avro::from_avro_datum(&ref_schema, &mut &truncated_after_ref[..], None).is_err()
        );
        assert!(matches!(
            decode_record_index_entry("k", &truncated_after_ref, Some(&ref_schema)),
            Err(CoreError::AvroError(_))
        ));
    }

    /// V1 (tv8) and V2 (tv9) encodings must both decode back to the same
    /// logical stat values for every wrapper variant.
    #[test]
    fn test_column_stats_encode_decode_roundtrip_all_variants() {
        let variants = vec![
            ColumnStatValue::Boolean(true),
            ColumnStatValue::Int(7),
            ColumnStatValue::Long(9),
            ColumnStatValue::Float(1.5),
            ColumnStatValue::Double(2.5),
            ColumnStatValue::Bytes(vec![1, 2, 3]),
            ColumnStatValue::String("s".to_string()),
            ColumnStatValue::Date(19000),
            ColumnStatValue::TimeMicros(11),
            ColumnStatValue::TimestampMicros(22),
            ColumnStatValue::LocalTimestampMicros(33),
            ColumnStatValue::Decimal {
                unscaled: -10_100,
                precision: 10,
                scale: 2,
            },
        ];
        for version in [StatsIndexVersion::V1, StatsIndexVersion::V2] {
            for value in &variants {
                let meta = ColumnStatsMetadata {
                    file_name: "f.parquet".to_string(),
                    column_name: "c".to_string(),
                    min_value: Some(value.clone()),
                    max_value: Some(value.clone()),
                    value_count: 3,
                    null_count: 1,
                    total_size: 100,
                    total_uncompressed_size: 200,
                    is_deleted: false,
                    is_tight_bound: true,
                    decoded_value_type_ordinal: None,
                };
                let bytes = encode_column_stats(&meta, version)
                    .unwrap_or_else(|e| panic!("{version:?} encode {value:?}: {e}"));
                let schema = metadata_schema().unwrap();
                let decoded = decode_column_stats_entry(&bytes, Some(schema))
                    .unwrap_or_else(|e| panic!("{version:?} decode {value:?}: {e}"))
                    .unwrap_or_else(|| panic!("{version:?} decode {value:?}: tombstone"));
                // V1 has no `valueType`, so a tz-less timestamp is
                // indistinguishable from a UTC one after decode — the reason
                // the V2 index exists.
                let expected = match (version, value) {
                    (StatsIndexVersion::V1, ColumnStatValue::LocalTimestampMicros(v)) => {
                        ColumnStatValue::TimestampMicros(*v)
                    }
                    // The V1 wrapper is decimal(30,15) whatever the column's type.
                    (StatsIndexVersion::V1, ColumnStatValue::Decimal { unscaled, .. }) => {
                        ColumnStatValue::Decimal {
                            unscaled: unscaled * 10_i128.pow(13),
                            precision: 30,
                            scale: 15,
                        }
                    }
                    _ => value.clone(),
                };
                assert_eq!(decoded.min_value.as_ref(), Some(&expected), "{version:?}");
                assert_eq!(decoded.max_value.as_ref(), Some(&expected), "{version:?}");
                assert_eq!(decoded.value_count, 3);
                assert_eq!(decoded.null_count, 1);
            }
        }
    }

    #[test]
    fn test_i128_be_bytes_match_java_big_integer() {
        let cases: [(i128, &[u8]); 7] = [
            (0, &[0x00]),
            (-1, &[0xff]),
            (127, &[0x7f]),
            (128, &[0x00, 0x80]),
            (-129, &[0xff, 0x7f]),
            (10_100, &[0x27, 0x74]),
            (
                i128::MIN,
                &[0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            ),
        ];
        for (value, bytes) in cases {
            assert_eq!(i128_to_be_bytes(value), bytes, "{value}");
            assert_eq!(i128_from_be_bytes(bytes), Some(value), "{value}");
        }
    }

    fn column_stats_payload_fields(bytes: &[u8]) -> Vec<(String, Value)> {
        let value = apache_avro::from_avro_datum(metadata_schema().unwrap(), &mut &bytes[..], None)
            .unwrap();
        let Value::Record(fields) = value else {
            panic!("expected record");
        };
        let (_, payload) = fields
            .into_iter()
            .find(|(name, _)| name == "ColumnStatsMetadata")
            .unwrap();
        let Value::Union(1, payload) = payload else {
            panic!("expected stats payload");
        };
        let Value::Record(payload) = *payload else {
            panic!("expected stats record");
        };
        payload
    }

    /// Decimal stats are encoded the way Spark writes them: V2 as a
    /// `BytesWrapper` of the unscaled value with DECIMAL `valueType` and
    /// "precision,scale"; V1 as a `DecimalWrapper` at scale 15.
    #[test]
    fn test_decimal_stats_match_spark_encoding() {
        let meta = ColumnStatsMetadata {
            file_name: "f.parquet".to_string(),
            column_name: "amount".to_string(),
            // 101.00 as decimal(10,2).
            min_value: Some(ColumnStatValue::Decimal {
                unscaled: 10_100,
                precision: 10,
                scale: 2,
            }),
            max_value: Some(ColumnStatValue::Decimal {
                unscaled: 10_300,
                precision: 10,
                scale: 2,
            }),
            value_count: 2,
            null_count: 0,
            total_size: 1,
            total_uncompressed_size: 1,
            is_deleted: false,
            is_tight_bound: false,
            decoded_value_type_ordinal: None,
        };
        let v2 = column_stats_payload_fields(
            &encode_column_stats(&meta, StatsIndexVersion::V2).unwrap(),
        );
        let field = |fields: &[(String, Value)], name: &str| {
            fields.iter().find(|(n, _)| n == name).unwrap().1.clone()
        };
        assert_eq!(
            field(&v2, "minValue"),
            Value::Union(
                6,
                Box::new(Value::Record(vec![(
                    "value".to_string(),
                    Value::Bytes(vec![0x27, 0x74])
                )]))
            )
        );
        assert_eq!(
            field(&v2, "valueType"),
            Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("typeOrdinal".to_string(), Value::Int(10)),
                    (
                        "additionalInfo".to_string(),
                        Value::Union(1, Box::new(Value::String("10,2".to_string())))
                    ),
                ]))
            )
        );

        let v1 = column_stats_payload_fields(
            &encode_column_stats(&meta, StatsIndexVersion::V1).unwrap(),
        );
        let Value::Union(9, wrapper) = field(&v1, "minValue") else {
            panic!("V1 decimal must use DecimalWrapper");
        };
        let Value::Record(wrapper) = *wrapper else {
            panic!("expected wrapper record");
        };
        let Value::Decimal(decimal) = wrapper[0].1.clone() else {
            panic!("expected decimal value");
        };
        // Spark reads this back as 101.000000000000000.
        assert_eq!(
            Vec::<u8>::try_from(&decimal).unwrap(),
            i128_to_be_bytes(101 * 10_i128.pow(15))
        );
    }

    /// Tombstones round-trip as deletes for both index versions.
    #[test]
    fn test_column_stats_tombstone_roundtrip() {
        for version in [StatsIndexVersion::V1, StatsIndexVersion::V2] {
            let meta = ColumnStatsMetadata {
                file_name: "f.parquet".to_string(),
                column_name: "c".to_string(),
                min_value: None,
                max_value: None,
                value_count: 0,
                null_count: 0,
                total_size: 0,
                total_uncompressed_size: 0,
                is_deleted: true,
                is_tight_bound: false,
                decoded_value_type_ordinal: None,
            };
            let bytes = encode_column_stats(&meta, version).unwrap();
            let schema = metadata_schema().unwrap();
            let decoded = decode_column_stats_entry(&bytes, Some(schema))
                .unwrap()
                .expect("tombstone still decodes to a record");
            assert!(decoded.is_deleted, "{version:?}");
        }
    }

    /// A V2 record decoded from a millisecond type is re-encoded with that
    /// type and its millisecond values, so a decode and encode leaves its
    /// bytes as they were.
    #[test]
    fn test_v2_millis_value_type_survives_reencoding() {
        let schema = metadata_schema().unwrap();
        for (ordinal, min, max) in [
            (
                13,
                ColumnStatValue::TimeMicros(1_000),
                ColumnStatValue::TimeMicros(86_399_999_000),
            ),
            (
                15,
                ColumnStatValue::TimestampMicros(-1_000),
                ColumnStatValue::TimestampMicros(1_700_000_000_000_000),
            ),
            (
                18,
                ColumnStatValue::LocalTimestampMicros(0),
                ColumnStatValue::LocalTimestampMicros(2_000),
            ),
        ] {
            let meta = ColumnStatsMetadata {
                file_name: "f.parquet".to_string(),
                column_name: "c".to_string(),
                min_value: Some(min),
                max_value: Some(max),
                value_count: 2,
                null_count: 0,
                total_size: 10,
                total_uncompressed_size: 10,
                is_deleted: false,
                is_tight_bound: false,
                decoded_value_type_ordinal: Some(ordinal),
            };
            let bytes = encode_column_stats(&meta, StatsIndexVersion::V2).unwrap();
            let decoded = decode_column_stats_entry(&bytes, Some(schema))
                .unwrap()
                .unwrap();
            assert_eq!(decoded, meta, "ordinal {ordinal}");
            assert_eq!(
                encode_column_stats(&decoded, StatsIndexVersion::V2).unwrap(),
                bytes,
                "ordinal {ordinal}"
            );
        }
    }

    /// A bound that is not a whole millisecond (merged in from a micros
    /// record) keeps the micros type instead of rounding.
    #[test]
    fn test_v2_millis_value_type_yields_to_sub_millisecond_bounds() {
        let meta = ColumnStatsMetadata {
            file_name: "f.parquet".to_string(),
            column_name: "c".to_string(),
            min_value: Some(ColumnStatValue::TimestampMicros(1_000)),
            max_value: Some(ColumnStatValue::TimestampMicros(1_500)),
            value_count: 2,
            null_count: 0,
            total_size: 10,
            total_uncompressed_size: 10,
            is_deleted: false,
            is_tight_bound: false,
            decoded_value_type_ordinal: Some(15),
        };
        let bytes = encode_column_stats(&meta, StatsIndexVersion::V2).unwrap();
        let decoded = decode_column_stats_entry(&bytes, Some(metadata_schema().unwrap()))
            .unwrap()
            .unwrap();
        assert_eq!(decoded.decoded_value_type_ordinal, Some(16));
        assert_eq!(
            decoded.max_value,
            Some(ColumnStatValue::TimestampMicros(1_500))
        );
    }
}
