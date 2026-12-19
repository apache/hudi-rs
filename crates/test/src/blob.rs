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
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, BooleanBuilder, Int64Builder, StringBuilder};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};

/// Path to a pinned Spark-produced BLOB table fixture.
pub fn blob_table_path(name: &str) -> PathBuf {
    let zip = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("data/blob/{name}.zip"));
    crate::extract_test_table(&zip).join(name)
}

/// Byte `i` of the fixtures' shared out-of-line container file.
pub fn container_bytes(offset: usize, length: usize) -> Vec<u8> {
    (offset..offset + length).map(|i| (i % 251) as u8).collect()
}

/// The whole content of the fixtures' whole-file out-of-line blob.
pub const WHOLE_FILE_BYTES: &[u8] = b"whole-file blob";

/// A BLOB value to write: null, inline bytes, a range of the container file, or the
/// whole-file blob. See [`write_blob_files`].
#[derive(Clone, Copy, Debug)]
pub enum BlobValue {
    Null,
    Inline(&'static [u8]),
    Range(i64, i64),
    Whole,
}

const CONTAINER: &str = ".hoodie_blobs/container.bin";
const WHOLE: &str = ".hoodie_blobs/whole.bin";

/// Writes the container file and the whole-file blob under `base`, with the content
/// [`container_bytes`] and [`WHOLE_FILE_BYTES`] describe.
pub fn write_blob_files(base: &Path) {
    std::fs::create_dir_all(base.join(".hoodie_blobs")).unwrap();
    std::fs::write(base.join(CONTAINER), container_bytes(0, 4096)).unwrap();
    std::fs::write(base.join(WHOLE), WHOLE_FILE_BYTES).unwrap();
}

/// `field` named `name` and marked as a Hudi BLOB.
pub fn tagged(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true).with_metadata(HashMap::from([(
        "hudi_type".to_string(),
        "BLOB".to_string(),
    )]))
}

fn blob_fields() -> Fields {
    let reference = Fields::from(vec![
        Field::new("external_path", DataType::Utf8, true),
        Field::new("offset", DataType::Int64, true),
        Field::new("length", DataType::Int64, true),
        Field::new("managed", DataType::Boolean, true),
    ]);
    Fields::from(vec![
        Field::new("type", DataType::Utf8, true),
        Field::new("data", DataType::Binary, true),
        Field::new("reference", DataType::Struct(reference), true),
    ])
}

/// A BLOB column whose out-of-line references are `prefix` followed by the
/// table-relative path of the file written by [`write_blob_files`].
fn blob_array(prefix: &str, values: &[BlobValue]) -> StructArray {
    let (mut types, mut data) = (StringBuilder::new(), BinaryBuilder::new());
    let (mut paths, mut offsets, mut lengths, mut managed) = (
        StringBuilder::new(),
        Int64Builder::new(),
        Int64Builder::new(),
        BooleanBuilder::new(),
    );
    let (mut valid, mut referenced) = (Vec::new(), Vec::new());
    for value in values {
        let (t, d, r) = match *value {
            BlobValue::Null => (None, None, None),
            BlobValue::Inline(bytes) => (Some("INLINE"), Some(bytes), None),
            BlobValue::Range(o, l) => (
                Some("OUT_OF_LINE"),
                None,
                Some((CONTAINER, Some(o), Some(l))),
            ),
            BlobValue::Whole => (Some("OUT_OF_LINE"), None, Some((WHOLE, None, None))),
        };
        valid.push(!matches!(value, BlobValue::Null));
        referenced.push(r.is_some());
        types.append_option(t);
        data.append_option(d);
        let (p, o, l) = r.unwrap_or(("", None, None));
        paths.append_value(format!("{prefix}{p}"));
        offsets.append_option(o);
        lengths.append_option(l);
        managed.append_value(prefix.is_empty());
    }
    let DataType::Struct(reference_fields) = blob_fields()[2].data_type().clone() else {
        unreachable!()
    };
    let reference = StructArray::new(
        reference_fields,
        vec![
            Arc::new(paths.finish()) as ArrayRef,
            Arc::new(offsets.finish()),
            Arc::new(lengths.finish()),
            Arc::new(managed.finish()),
        ],
        Some(referenced.into()),
    );
    StructArray::new(
        blob_fields(),
        vec![
            Arc::new(types.finish()) as ArrayRef,
            Arc::new(data.finish()),
            Arc::new(reference),
        ],
        Some(valid.into()),
    )
}

/// A batch of `id`, `ts`, a BLOB `payload` and an `attachment` struct holding a BLOB
/// `thumb`: the layout of the Spark-written fixtures. Out-of-line references start
/// with `prefix`, empty for paths relative to the table base path.
pub fn blob_batch(
    prefix: &str,
    ids: &[&str],
    ts: i64,
    payload: &[BlobValue],
    thumb: &[BlobValue],
) -> RecordBatch {
    let attachment = StructArray::new(
        Fields::from(vec![
            Field::new("name", DataType::Utf8, true),
            tagged("thumb", DataType::Struct(blob_fields())),
        ]),
        vec![
            Arc::new(StringArray::from(vec![Some("a"); ids.len()])) as ArrayRef,
            Arc::new(blob_array(prefix, thumb)),
        ],
        None,
    );
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        tagged("payload", DataType::Struct(blob_fields())),
        Field::new("attachment", attachment.data_type().clone(), true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(Int64Array::from(vec![ts; ids.len()])),
            Arc::new(blob_array(prefix, payload)),
            Arc::new(attachment),
        ],
    )
    .unwrap()
}
