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

//! Decoding of the `RECORD_POSITIONS` log block header, and access to the row-position
//! column of a base batch, for position-based merge.

use arrow_array::{Array, Int64Array, RecordBatch};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use roaring::RoaringTreemap;

use crate::Result;
use crate::error::CoreError;

/// Internal column with each base row's position in the file; it never reaches the output.
/// Mirrors Java's `PositionBasedFileGroupRecordBuffer.ROW_INDEX_TEMPORARY_COLUMN_NAME`.
pub const ROW_INDEX_TEMPORARY_COLUMN_NAME: &str = "_tmp_metadata_row_index";

/// Decodes a `RECORD_POSITIONS` header (Base64 of a portable Roaring64 bitmap) into
/// ascending positions. Malformed input is a [`CoreError::LogBlockError`].
pub fn decode_record_positions(encoded: &str) -> Result<Vec<u64>> {
    let bytes = STANDARD.decode(encoded.trim()).map_err(|e| {
        CoreError::LogBlockError(format!("RECORD_POSITIONS header is not valid base64: {e}"))
    })?;
    let bitmap = RoaringTreemap::deserialize_from(bytes.as_slice()).map_err(|e| {
        CoreError::LogBlockError(format!(
            "RECORD_POSITIONS header is not a valid portable Roaring64 bitmap: {e}"
        ))
    })?;
    Ok(bitmap.iter().collect())
}

/// Returns the row-position column of a base batch, or an error when it is absent or not
/// `Int64`.
pub(super) fn base_row_position_array(batch: &RecordBatch) -> Result<&Int64Array> {
    let col = batch
        .column_by_name(ROW_INDEX_TEMPORARY_COLUMN_NAME)
        .ok_or_else(|| {
            CoreError::ReadFileSliceError(format!(
                "position-based merge: base batch is missing the '{ROW_INDEX_TEMPORARY_COLUMN_NAME}' \
                 column (the parquet virtual row-number column was not attached)"
            ))
        })?;
    col.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
        CoreError::ReadFileSliceError(format!(
            "position-based merge: '{ROW_INDEX_TEMPORARY_COLUMN_NAME}' column has type {:?}, expected Int64",
            col.data_type()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use roaring::RoaringBitmap;

    /// Encode positions the way Hudi's Java writer does (portable Roaring64 +
    /// standard base64), so the decode test exercises the real wire format.
    fn encode_positions(positions: &[u64]) -> String {
        let mut bitmap = RoaringTreemap::new();
        for &p in positions {
            bitmap.insert(p);
        }
        let mut buf = Vec::with_capacity(bitmap.serialized_size());
        bitmap.serialize_into(&mut buf).unwrap();
        STANDARD.encode(buf)
    }

    #[test]
    fn round_trips_sparse_positions() {
        let positions = vec![0u64, 3, 7, 42, 1000, 65_537];
        let encoded = encode_positions(&positions);
        let decoded = decode_record_positions(&encoded).unwrap();
        assert_eq!(decoded, positions);
    }

    #[test]
    fn round_trips_empty() {
        let encoded = encode_positions(&[]);
        let decoded = decode_record_positions(&encoded).unwrap();
        assert_eq!(decoded, Vec::<u64>::new());
    }

    #[test]
    fn decodes_ascending_regardless_of_insert_order() {
        let encoded = encode_positions(&[100, 5, 5, 1, 50]);
        let decoded = decode_record_positions(&encoded).unwrap();
        assert_eq!(decoded, vec![1, 5, 50, 100]);
    }

    /// Java calls `runOptimize()` before it writes, so a contiguous range is a RUN container.
    #[test]
    fn decodes_run_container_from_contiguous_range() {
        let range: Vec<u64> = (0..5000).collect();

        let mut low = RoaringBitmap::new();
        low.insert_range(0..5000);
        // Java calls runOptimize() before serializing; do the same so the block
        // is serialized with a RUN container (as it would be on the wire).
        low.optimize();
        let mut low_bytes = Vec::with_capacity(low.serialized_size());
        low.serialize_into(&mut low_bytes).unwrap();

        // Portable Roaring64 envelope: u64 LE bucket count, then per bucket a
        // u32 LE high key followed by the portable 32-bit bitmap bytes.
        let mut payload = Vec::new();
        payload.extend_from_slice(&1u64.to_le_bytes());
        payload.extend_from_slice(&0u32.to_le_bytes());
        payload.extend_from_slice(&low_bytes);

        let encoded = STANDARD.encode(payload);
        let decoded = decode_record_positions(&encoded).unwrap();
        assert_eq!(decoded, range);
    }

    #[test]
    fn rejects_invalid_base64() {
        let err = decode_record_positions("not valid base64!!!").unwrap_err();
        assert!(matches!(err, CoreError::LogBlockError(_)));
    }

    #[test]
    fn rejects_valid_base64_that_is_not_a_bitmap() {
        let encoded = STANDARD.encode([0xDE, 0xAD, 0xBE, 0xEF]);
        let err = decode_record_positions(&encoded).unwrap_err();
        assert!(matches!(err, CoreError::LogBlockError(_)));
    }
}

#[cfg(test)]
mod position_column_tests {
    use super::*;
    use arrow_array::{ArrayRef, Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    /// Falling back to key merge is not possible here: the records are keyed by position.
    #[test]
    fn test_base_row_position_array_missing_column_is_an_error() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["a"])) as ArrayRef],
        )
        .unwrap();
        let err = base_row_position_array(&batch)
            .expect_err("a base batch without the row-index column must be an error");
        assert!(
            err.to_string().contains(ROW_INDEX_TEMPORARY_COLUMN_NAME),
            "the error must name the missing column, got: {err}"
        );
    }

    /// A narrower type could not hold every row position of a large base file.
    #[test]
    fn test_base_row_position_array_wrong_type_is_an_error() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                ROW_INDEX_TEMPORARY_COLUMN_NAME,
                DataType::Int32,
                false,
            )])),
            vec![Arc::new(Int32Array::from(vec![0])) as ArrayRef],
        )
        .unwrap();
        let err = base_row_position_array(&batch)
            .expect_err("a non-Int64 row-index column must be an error");
        assert!(
            err.to_string().contains("expected Int64"),
            "the error must say what it expected, got: {err}"
        );
    }
}
