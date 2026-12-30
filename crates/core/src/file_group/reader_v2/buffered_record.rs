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

//! The record that the merge map holds: its key, payload and ordering value.
//! Mirrors `org.apache.hudi.common.table.read.BufferedRecord`.

use std::sync::Arc;

use crate::metadata::meta_field::Operation;
use arrow_array::RecordBatch;
use arrow_buffer::i256;

/// In-memory payload of a record. It has no binary form, since only the spill map serializes.
#[derive(Debug, Clone)]
pub enum RecordPayload {
    /// One row of a shared source batch, without a copy. It keeps that whole batch in memory.
    BatchRef {
        /// Every decoded batch has exactly one `Arc`: compaction groups records by `Arc::as_ptr`.
        batch: Arc<RecordBatch>,
        /// Row index of this record within `batch`.
        row_idx: usize,
    },
    /// A one-row batch of its own, for a record without a shared source batch.
    Owned(RecordBatch),
    /// Tombstone — the record represents a deletion and carries no payload.
    Delete,
    /// Delete with an original row image, retained for changelog reads.
    DeleteWithImage(RecordBatch),
}

impl RecordPayload {
    /// The payload as a one-row batch, or `None` for a delete.
    pub fn get_record(&self) -> Option<RecordBatch> {
        match self {
            RecordPayload::BatchRef { batch, row_idx } => Some(batch.slice(*row_idx, 1)),
            RecordPayload::Owned(batch) => Some(batch.clone()),
            RecordPayload::Delete | RecordPayload::DeleteWithImage(_) => None,
        }
    }

    /// Returns true if this payload is a delete tombstone.
    pub fn is_delete(&self) -> bool {
        matches!(
            self,
            RecordPayload::Delete | RecordPayload::DeleteWithImage(_)
        )
    }
}

/// A record in the merge pipeline. The merge map holds one per live key.
#[derive(Debug, Clone)]
pub struct BufferedRecord {
    /// The record key extracted from the record.
    pub record_key: String,

    /// The in-memory record payload (zero-copy batch ref, owned batch, or delete).
    pub payload: RecordPayload,

    /// Output operation assigned by the update processor after merging.
    pub(crate) operation: Option<Operation>,

    /// The ordering value used for merge conflict resolution.
    /// Higher ordering value wins during delta merge.
    pub ordering_value: Option<OrderingValue>,
}

impl BufferedRecord {
    /// A data record that points into a shared batch. `batch` must be the one `Arc` made for the
    /// decoded batch.
    pub fn new_batch_ref(
        record_key: String,
        batch: Arc<RecordBatch>,
        row_idx: usize,
        ordering_value: Option<OrderingValue>,
    ) -> Self {
        Self {
            record_key,
            payload: RecordPayload::BatchRef { batch, row_idx },
            operation: None,
            ordering_value,
        }
    }

    /// A data record that owns its one-row batch, such as a merged row.
    pub fn new_data(
        record_key: String,
        data: RecordBatch,
        ordering_value: Option<OrderingValue>,
    ) -> Self {
        Self {
            record_key,
            payload: RecordPayload::Owned(data),
            operation: None,
            ordering_value,
        }
    }

    /// Create a new delete record (tombstone).
    pub fn new_delete(record_key: String, ordering_value: Option<OrderingValue>) -> Self {
        Self {
            record_key,
            payload: RecordPayload::Delete,
            operation: None,
            ordering_value,
        }
    }

    pub(crate) fn with_delete_image(mut self, image: RecordBatch) -> Self {
        self.payload = RecordPayload::DeleteWithImage(image);
        self
    }

    pub(crate) fn delete_image(&self) -> Option<&RecordBatch> {
        match &self.payload {
            RecordPayload::DeleteWithImage(image) => Some(image),
            _ => None,
        }
    }

    /// Returns true if this record represents a deletion.
    pub fn is_delete(&self) -> bool {
        self.payload.is_delete()
    }

    /// The record as a one-row batch, or `None` for a delete. See [`RecordPayload::get_record`].
    pub fn get_record(&self) -> Option<RecordBatch> {
        self.payload.get_record()
    }

    /// The schema of the record's data, without slicing the record out of its
    /// batch. `None` for a delete.
    pub fn schema(&self) -> Option<arrow_schema::SchemaRef> {
        match &self.payload {
            RecordPayload::BatchRef { batch, .. } => Some(batch.schema()),
            RecordPayload::Owned(batch) => Some(batch.schema()),
            RecordPayload::Delete | RecordPayload::DeleteWithImage(_) => None,
        }
    }
}

/// The value that decides which record wins. Java uses a `Comparable<?>`.
#[derive(Debug, Clone)]
pub enum OrderingValue {
    Long(i64),
    /// A delete between two ticks of a second or millisecond column. A whole tick is a `Long`.
    FractionalTimestamp {
        ticks: i64,
        extra_micros: u32,
    },
    /// A `double`, or a `float` widened to one. Compared with `f64::total_cmp`.
    Double(f64),
    /// A decimal, compared by value, so that `1.0` equals `1.00`.
    Decimal {
        unscaled: i128,
        scale: i8,
    },
    String(String),
    /// Java's default ordering value `Integer(0)`, for a null field or an `int` zero. It compares
    /// equal to `Long(0)`, a real zero: only [`Self::is_default`] tells the two apart.
    Default,
    /// One value per ordering field, compared field by field.
    Composite(Vec<OrderingValue>),
}

impl OrderingValue {
    /// Whole and fractional timestamps compare in the column's native units.
    /// A null ordering field has the integer value zero for comparisons.
    fn tick_parts(&self) -> Option<(i64, u32)> {
        match self {
            Self::Long(value) => Some((*value, 0)),
            Self::FractionalTimestamp {
                ticks,
                extra_micros,
            } => Some((*ticks, *extra_micros)),
            Self::Default => Some((0, 0)),
            _ => None,
        }
    }

    /// Stable total-order fallback across incomparable classes.
    fn class_rank(&self) -> u8 {
        match self {
            OrderingValue::Long(_)
            | OrderingValue::FractionalTimestamp { .. }
            | OrderingValue::Default => 0,
            OrderingValue::String(_) => 1,
            OrderingValue::Composite(_) => 2,
            OrderingValue::Double(_) => 3,
            OrderingValue::Decimal { .. } => 4,
        }
    }

    /// A default-order delete always applies. The epoch and a genuine
    /// `Long(0)` are ordinary values even though they compare equal to zero.
    pub fn is_default(&self) -> bool {
        matches!(self, OrderingValue::Default)
    }

    /// Mirrors Java's `OrderingValues.isSameClass`. A delete can lose to a
    /// base row only when their ordering values share a comparison domain.
    pub fn is_same_class(&self, other: &OrderingValue) -> bool {
        self.class_rank() == other.class_rank()
    }
}

impl PartialOrd for OrderingValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Equality has to agree with [`Ord`]. A derived one would not, for `Decimal` and `Double`.
impl PartialEq for OrderingValue {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for OrderingValue {}

impl Ord for OrderingValue {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (OrderingValue::Long(a), OrderingValue::Long(b)) => a.cmp(b),
            // f64 is not `Ord` (NaN); `total_cmp` gives the IEEE-754 total order
            // so two `Double`s always compare consistently with the manual `Eq`.
            (OrderingValue::Double(a), OrderingValue::Double(b)) => a.total_cmp(b),
            (OrderingValue::String(a), OrderingValue::String(b)) => a.cmp(b),
            // A base column and a delete wrapper often have different scales for the same field.
            (
                OrderingValue::Decimal {
                    unscaled: a,
                    scale: a_scale,
                },
                OrderingValue::Decimal {
                    unscaled: b,
                    scale: b_scale,
                },
            ) => cmp_decimal(*a, *a_scale, *b, *b_scale),
            // Element-wise lexicographic comparison (Vec<OrderingValue>: Ord).
            (OrderingValue::Composite(a), OrderingValue::Composite(b)) => a.cmp(b),
            _ => match (self.tick_parts(), other.tick_parts()) {
                (Some(a), Some(b)) => a.cmp(&b),
                _ => self.class_rank().cmp(&other.class_rank()),
            },
        }
    }
}

/// Compares two decimals by value, as Java's `BigDecimal.compareTo` does. The arithmetic is in
/// `i256`, because a rescaled 38-digit value overflows `i128`.
fn cmp_decimal(a_unscaled: i128, a_scale: i8, b_unscaled: i128, b_scale: i8) -> std::cmp::Ordering {
    if a_scale == b_scale {
        // Same scale (the common case, incl. every base-vs-log read-path compare):
        // the unscaled integers are directly comparable.
        return a_unscaled.cmp(&b_unscaled);
    }
    // Rescale the smaller-scale operand up so both are expressed at the same scale.
    // `scale_diff` is computed in i32 to avoid any i8 subtraction overflow.
    let (a256, b256) = if a_scale < b_scale {
        let scale_diff = (b_scale as i32 - a_scale as i32) as u32;
        (
            i256::from_i128(a_unscaled).wrapping_mul(pow10_i256(scale_diff)),
            i256::from_i128(b_unscaled),
        )
    } else {
        let scale_diff = (a_scale as i32 - b_scale as i32) as u32;
        (
            i256::from_i128(a_unscaled),
            i256::from_i128(b_unscaled).wrapping_mul(pow10_i256(scale_diff)),
        )
    };
    a256.cmp(&b256)
}

/// `10^exp`, exact for the supported `exp <= 38`. A larger `exp` wraps and does not panic.
fn pow10_i256(exp: u32) -> i256 {
    let ten = i256::from_i128(10);
    let mut acc = i256::ONE;
    for _ in 0..exp {
        acc = acc.wrapping_mul(ten);
    }
    acc
}

/// A record of a delete block. Mirrors `org.apache.hudi.common.model.DeleteRecord`.
#[derive(Debug, Clone)]
pub struct DeleteRecord {
    /// The record key to delete.
    pub record_key: String,

    /// Ordering value for merge conflict resolution with existing records.
    pub ordering_value: Option<OrderingValue>,
}

/// Mirrors `org.apache.hudi.common.table.read.BufferedRecords`.
pub struct BufferedRecords;

impl BufferedRecords {
    /// The delete tombstone of a [`DeleteRecord`].
    pub fn from_delete_record(delete_record: &DeleteRecord) -> BufferedRecord {
        BufferedRecord::new_delete(
            delete_record.record_key.clone(),
            delete_record.ordering_value.clone(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("v", DataType::Int32, false),
        ]))
    }

    fn batch(keys: &[&str], vs: &[i32]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(keys.to_vec())) as _,
                Arc::new(Int32Array::from(vs.to_vec())) as _,
            ],
        )
        .unwrap()
    }

    fn row_tuple(b: &RecordBatch, row: usize) -> (String, i32) {
        let keys = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let vs = b.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        (keys.value(row).to_string(), vs.value(row))
    }

    /// A `Double` compares only with a `Double`, and its zero is not the default.
    #[test]
    fn double_ordering_compares_by_total_order_and_is_never_default() {
        // Total order via total_cmp: higher weight is greater (drives the
        // EVENT_TIME winner pick), and same-class compares only against Double.
        assert!(OrderingValue::Double(2.0) > OrderingValue::Double(1.0));
        assert!(OrderingValue::Double(2.0).is_same_class(&OrderingValue::Double(-1.0)));
        assert!(!OrderingValue::Double(2.0).is_same_class(&OrderingValue::Long(2)));
        // A double is never the integer natural-order default sentinel.
        assert!(!OrderingValue::Double(0.0).is_default());
    }

    /// A base column and a delete wrapper carry the same value at different scales.
    #[test]
    fn decimal_ordering_compares_value_based_across_scales() {
        use std::cmp::Ordering;
        // A `DECIMAL(20,4)` column against a `DecimalWrapper`, whose scale is 15.
        let base_4 = OrderingValue::Decimal {
            unscaled: 40_000,
            scale: 4,
        };
        let del_4 = OrderingValue::Decimal {
            unscaled: 4_000_000_000_000_000,
            scale: 15,
        };
        assert_eq!(
            base_4.cmp(&del_4),
            Ordering::Equal,
            "4.0000 == 4.000000000000000 (value-based)"
        );
        // `==` has to agree with `cmp`, which a derived `PartialEq` would not do here.
        assert_eq!(base_4, del_4, "value-equal decimals must be == (Ord⇔Eq)");
        // Ordering across scales: 4.0000 < 5.0 < ... — a raw-unscaled compare would
        // be WRONG (40000 > 50), so this is discriminating for the scale-aware path.
        let five = OrderingValue::Decimal {
            unscaled: 50,
            scale: 1,
        };
        assert_ne!(base_4, five, "4.0000 != 5.0 (Ord⇔Eq)");
        assert!(base_4 < five, "4.0000 < 5.0");
        assert!(five > del_4, "5.0 > 4.000000000000000");
        // Negative + cross-scale: -0.5 < 0.25.
        let neg_half = OrderingValue::Decimal {
            unscaled: -5,
            scale: 1,
        };
        let quarter = OrderingValue::Decimal {
            unscaled: 25,
            scale: 2,
        };
        assert!(neg_half < quarter, "-0.5 < 0.25");
        // Class + default predicates (Decimal is its own class; never the default).
        assert!(base_4.is_same_class(&del_4));
        assert!(!base_4.is_same_class(&OrderingValue::Long(4)));
        assert!(!base_4.is_default());
        // The difference of these scales overflows an `i8`, and the comparison must not panic.
        let wide_lo = OrderingValue::Decimal {
            unscaled: 7,
            scale: -120,
        };
        let wide_hi = OrderingValue::Decimal {
            unscaled: 7,
            scale: 120,
        };
        let _ = wide_lo.cmp(&wide_hi); // must not panic
    }

    /// `Default` is the only default value. It shares a class with the integer values.
    #[test]
    fn ordering_value_default_and_same_class_predicates() {
        use OrderingValue::*;
        // is_default: only the Default sentinel (NOT a genuine Long(0)).
        assert!(Default.is_default());
        assert!(!Long(0).is_default());
        assert!(!Long(1).is_default());
        assert!(!Long(-1).is_default());
        assert!(!String("0".to_string()).is_default());
        assert!(!Composite(vec![Long(0)]).is_default());

        // is_same_class: same variant ⇒ true (regardless of inner value).
        assert!(Long(0).is_same_class(&Long(999)));
        assert!(String("a".to_string()).is_same_class(&String("b".to_string())));
        assert!(Composite(vec![Long(1)]).is_same_class(&Composite(vec![String("x".to_string())])));
        // Default is in the integer domain: same-class with Long and itself.
        assert!(Default.is_same_class(&Long(5)));
        assert!(Long(5).is_same_class(&Default));
        assert!(Default.is_same_class(&Default));
        // Default vs a non-integer type ⇒ different class (Java would throw).
        assert!(!Default.is_same_class(&String("0".to_string())));
        assert!(!Default.is_same_class(&Double(0.0)));
        // Default compares as the integer 0 against Long, and is EQUAL to Long(0).
        assert_eq!(Default.cmp(&Long(0)), std::cmp::Ordering::Equal);
        assert!(Default < Long(100));
        assert!(Long(100) > Default);
        assert!(Default > Long(-1));
        // cross-class ⇒ false.
        assert!(!Long(0).is_same_class(&String("0".to_string())));
        assert!(!Long(0).is_same_class(&Composite(vec![Long(0)])));
        assert!(!String("x".to_string()).is_same_class(&Composite(vec![])));
    }

    /// The schema answers without slicing, and says the same as the slice would.
    #[test]
    fn schema_matches_the_sliced_records_schema() {
        let schema = schema();
        let b = Arc::new(batch(&["a", "b"], &[1, 2]));
        let by_ref = BufferedRecord::new_batch_ref("b".to_string(), b.clone(), 1, None);
        assert_eq!(
            by_ref.schema().unwrap(),
            by_ref.get_record().unwrap().schema()
        );
        let owned = BufferedRecord::new_data("a".to_string(), b.slice(0, 1), None);
        assert_eq!(owned.schema().unwrap(), schema);
        assert!(
            BufferedRecord::new_delete("a".to_string(), None)
                .schema()
                .is_none()
        );
    }

    /// The slice is the addressed row, and taking it does not consume the payload.
    #[test]
    fn batch_ref_get_record_slices_correct_row() {
        let src = Arc::new(batch(&["a", "b", "c"], &[10, 20, 30]));
        let payload = RecordPayload::BatchRef {
            batch: src.clone(),
            row_idx: 1,
        };
        let got = payload.get_record().expect("batch ref yields a row");
        assert_eq!(got.num_rows(), 1, "slice is exactly one row");
        assert_eq!(
            row_tuple(&got, 0),
            ("b".to_string(), 20),
            "must slice row 1 (b,20), not row 0 or 2"
        );
        // get_record must not consume the payload — a second call returns the
        // same row.
        assert_eq!(
            row_tuple(&payload.get_record().unwrap(), 0),
            ("b".into(), 20)
        );
    }

    /// `Owned::get_record` returns a clone of the held batch's data exactly.
    #[test]
    fn owned_get_record_returns_data() {
        let payload = RecordPayload::Owned(batch(&["only"], &[42]));
        let got = payload.get_record().unwrap();
        assert_eq!(row_tuple(&got, 0), ("only".to_string(), 42));
    }

    /// `Delete` payloads are deletes and carry no record.
    #[test]
    fn delete_payload_is_delete_and_has_no_record() {
        let payload = RecordPayload::Delete;
        assert!(payload.is_delete());
        assert!(payload.get_record().is_none());
    }

    /// `BufferedRecord` delegates `is_delete` / `get_record` to its payload.
    #[test]
    fn buffered_record_delegates_to_payload() {
        let src = Arc::new(batch(&["k"], &[7]));
        let data = BufferedRecord::new_batch_ref("k".to_string(), src, 0, None);
        assert!(!data.is_delete());
        assert_eq!(
            row_tuple(&data.get_record().unwrap(), 0),
            ("k".to_string(), 7)
        );

        let del = BufferedRecord::new_delete("d".to_string(), None);
        assert!(del.is_delete());
        assert!(del.get_record().is_none());
    }
}
