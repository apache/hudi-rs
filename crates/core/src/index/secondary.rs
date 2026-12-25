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
//! Lookups in the metadata table's secondary indexes.
//!
//! A secondary index maps the values of one column to the record keys that hold
//! them. Its keys are `{value}${record key}`, so the entries of a value are the
//! keys with the prefix `{value}$`, and the values only tell a live entry from
//! a deleted one.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use apache_avro::Schema as AvroSchema;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::base_file::reader::{KeyMatcher, KeyPredicate};
use crate::hfile::HFileRecord;
use crate::index::record::{
    IndexEntries, IndexShard, index_slices, locate_file_groups_of_existing, read_index_shards,
};
use crate::metadata::table::encode::SecondaryIndexDecoder;
use crate::table::Table;
use crate::write::metadata::{
    map_record_key_to_file_group_index, read_index_definitions, shard_count_from_slices,
};

/// Prefix of a secondary index's metadata table partition.
const PARTITION_PREFIX: &str = "secondary_index_";
/// Separates the value from the record key (Java
/// `SecondaryIndexKeyUtils.SECONDARY_INDEX_RECORD_KEY_SEPARATOR`).
const SEPARATOR: char = '$';
const ESCAPE: char = '\\';
/// Stands for a null value; escaped when a value contains it.
const NULL: char = '\0';

/// How many record keys a lookup follows into the record index: at least
/// [`MIN_KEY_LIMIT`], and this many for each file slice a plan could skip.
/// Beyond it, a value spread over the table is in nearly every file group, so
/// finding its keys costs a read and saves none.
const KEYS_PER_FILE_SLICE: usize = 8;
const MIN_KEY_LIMIT: usize = 1024;

/// A secondary index on one column of the table.
#[derive(Debug, PartialEq)]
pub(crate) struct SecondaryIndex {
    /// The metadata table partition, `secondary_index_{name}`.
    partition: String,
    pub(crate) column: String,
    /// Whether the file group of an entry follows from its value alone. In
    /// other versions it depends on the record key as well, so the entries of a
    /// value are in any file group.
    sharded_by_value: bool,
}

/// The table's secondary indexes that are ready for reads.
pub(crate) async fn secondary_indexes(table: &Table) -> Result<Vec<SecondaryIndex>> {
    // A partition is listed there once it is built.
    let built: Vec<String> = table
        .get_metadata_table_partitions()
        .into_iter()
        .filter(|partition| partition.starts_with(PARTITION_PREFIX))
        .collect();
    // Hudi 1.1 to 1.2 keeps only one of several secondary indexes up to date with
    // the log files it writes: `SecondaryIndexStreamingTracker` reads a file
    // slice's old values for the second index with the new log files already in
    // it, and sees no change. Nothing in the table tells which indexes miss
    // entries.
    if built.is_empty() || (table.is_mor() && built.len() > 1) {
        return Ok(Vec::new());
    }
    let Some((_, Some(json))) = read_index_definitions(table).await? else {
        return Ok(Vec::new());
    };
    parse_secondary_indexes(&json, &built)
}

fn parse_secondary_indexes(json: &[u8], built: &[String]) -> Result<Vec<SecondaryIndex>> {
    let root: serde_json::Value = serde_json::from_slice(json)
        .map_err(|e| CoreError::MetadataTable(format!("invalid index definitions: {e}")))?;
    Ok(built
        .iter()
        .filter_map(|partition| {
            let definition = root.get("indexDefinitions")?.get(partition)?;
            let [column] = definition.get("sourceFields")?.as_array()?.as_slice() else {
                return None;
            };
            Some(SecondaryIndex {
                partition: partition.clone(),
                column: column.as_str()?.to_string(),
                sharded_by_value: definition.get("version").and_then(|v| v.as_str()) == Some("V2"),
            })
        })
        .collect())
}

/// The file groups that hold a row whose indexed columns have, for each of
/// `lookups`, one of its values, in the snapshot whose latest commit is
/// `as_of`. `None` when the indexes cannot answer for that snapshot, or when
/// more rows match than are worth looking up for a plan of `planned_slices`.
///
/// `snapshot_valid_instants` is as for [`crate::index::locate_file_groups`].
pub(crate) async fn locate_file_groups_by_value(
    table: &Table,
    lookups: &[(SecondaryIndex, HashSet<String>)],
    planned_slices: usize,
    as_of: &str,
    snapshot_valid_instants: Option<&HashSet<String>>,
) -> Result<Option<HashSet<(String, String)>>> {
    let limit = planned_slices
        .saturating_mul(KEYS_PER_FILE_SLICE)
        .max(MIN_KEY_LIMIT);
    let mut keys: Option<HashSet<String>> = None;
    for (index, values) in lookups {
        // An index with too many matches does not narrow the plan, but another
        // one still can.
        let Some(found) =
            record_keys_of_values(table, index, values, limit, as_of, snapshot_valid_instants)
                .await?
        else {
            continue;
        };
        keys = Some(match keys {
            Some(prior) => prior.intersection(&found).cloned().collect(),
            None => found,
        });
    }
    let Some(keys) = keys else {
        return Ok(None);
    };
    if keys.is_empty() {
        return Ok(Some(HashSet::new()));
    }
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let located =
        locate_file_groups_of_existing(table, &keys, as_of, snapshot_valid_instants).await?;
    if located.is_none() {
        log::warn!(
            "the record index does not cover the secondary index for this snapshot; reading every file slice"
        );
    }
    Ok(located)
}

/// The record keys whose indexed column has one of `values`, or `None` when the
/// index cannot answer or more than `limit` match.
async fn record_keys_of_values(
    table: &Table,
    index: &SecondaryIndex,
    values: &HashSet<String>,
    limit: usize,
    as_of: &str,
    snapshot_valid_instants: Option<&HashSet<String>>,
) -> Result<Option<HashSet<String>>> {
    // Every record read is tested against every prefix.
    if values.len() > MIN_KEY_LIMIT {
        return Ok(None);
    }
    let storage = table.file_system_view.storage.clone();
    let Some((slices, file_sizes)) =
        index_slices(table, &storage, &index.partition, Some(as_of)).await?
    else {
        return Ok(None);
    };
    // `secondary_index_idx_city` has the file groups `secondary-index-idx-city-NNNN-0`.
    let file_id_prefix = format!("{}-", index.partition.replace('_', "-"));
    let shards = shard_count_from_slices(&slices, &file_id_prefix, 0)?;
    if shards != slices.len() {
        return Err(CoreError::MetadataTable(format!(
            "{} has file groups not named {file_id_prefix}NNNN-0",
            index.partition
        )));
    }
    let mut prefixes: Vec<String> = values.iter().map(|value| key_prefix(value)).collect();
    let touched: Vec<IndexShard> = if index.sharded_by_value {
        let mut prefixes_of_shard: HashMap<String, Vec<String>> = HashMap::new();
        for prefix in prefixes {
            let shard = map_record_key_to_file_group_index(&prefix, shards);
            prefixes_of_shard
                .entry(format!("{file_id_prefix}{shard:04}-0"))
                .or_default()
                .push(prefix);
        }
        let touched = slices
            .into_iter()
            .filter_map(|(file_id, base, logs)| {
                let prefixes = prefixes_of_shard.remove(&file_id)?;
                Some((Arc::new(KeyPredicate::Prefixes(prefixes)), base, logs))
            })
            .collect();
        // A file group id spelled another way would leave its values unread.
        if let Some(missing) = prefixes_of_shard.keys().next() {
            return Err(CoreError::MetadataTable(format!(
                "values route to file group {missing}, which is not in {}",
                index.partition
            )));
        }
        touched
    } else {
        // Hudi 1.0 wrote the null character of a value unescaped.
        let unescaped: Vec<String> = prefixes
            .iter()
            .filter(|prefix| prefix.contains(NULL))
            .map(|prefix| prefix.replace("\\\0", "\0"))
            .collect();
        prefixes.extend(unescaped);
        let predicate = Arc::new(KeyPredicate::Prefixes(prefixes));
        slices
            .into_iter()
            .map(|(_, base, logs)| (predicate.clone(), base, logs))
            .collect()
    };
    let per_shard = read_index_shards::<Entries>(
        table,
        &storage,
        touched,
        &file_sizes,
        Some(as_of),
        snapshot_valid_instants,
        limit,
    )
    .await?;
    if per_shard.iter().any(|shard| shard.full)
        || per_shard
            .iter()
            .map(|shard| shard.keys.len())
            .sum::<usize>()
            > limit
    {
        return Ok(None);
    }
    per_shard
        .iter()
        .flat_map(|shard| &shard.keys)
        .map(|key| record_key_of(key))
        .collect::<Result<_>>()
        .map(Some)
}

/// The live index keys of one file group.
#[derive(Default)]
struct Entries {
    keys: HashSet<String>,
    full: bool,
}

impl IndexEntries for Entries {
    fn apply(
        &mut self,
        records: &[HFileRecord],
        schema: Option<&AvroSchema>,
        matcher: &KeyMatcher<'_>,
    ) -> Result<()> {
        let decoder = SecondaryIndexDecoder::new(schema)?;
        for record in records {
            let Some(key) = record.key_as_str().filter(|key| matcher.admits(key)) else {
                continue;
            };
            if decoder.is_deleted(record.value())? {
                self.keys.remove(key);
            } else {
                self.keys.insert(key.to_string());
            }
        }
        Ok(())
    }

    fn stop_at(&mut self, limit: usize) -> bool {
        self.full |= self.keys.len() > limit;
        self.full
    }
}

/// The prefix shared by the index keys of `value` (Java
/// `SecondaryIndexKeyUtils.getEscapedSecondaryKeyPrefixFromSecondaryKey`). The
/// separator ends it, so no other value has a key with this prefix.
fn key_prefix(value: &str) -> String {
    let mut prefix = String::with_capacity(value.len() + 1);
    for c in value.chars() {
        if matches!(c, ESCAPE | SEPARATOR | NULL) {
            prefix.push(ESCAPE);
        }
        prefix.push(c);
    }
    prefix.push(SEPARATOR);
    prefix
}

/// The record key in an index key (Java
/// `SecondaryIndexKeyUtils.getRecordKeyFromSecondaryIndexKey`).
fn record_key_of(index_key: &str) -> Result<String> {
    let invalid = || CoreError::MetadataTable(format!("invalid secondary index key {index_key:?}"));
    let mut chars = index_key.chars();
    // Past the value: up to the first separator that is not escaped.
    loop {
        match chars.next().ok_or_else(invalid)? {
            ESCAPE => {
                chars.next();
            }
            SEPARATOR => break,
            _ => {}
        }
    }
    let mut record_key = String::with_capacity(chars.as_str().len());
    while let Some(c) = chars.next() {
        record_key.push(match c {
            ESCAPE => chars.next().ok_or_else(invalid)?,
            c => c,
        });
    }
    Ok(record_key)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index(partition: &str, column: &str, sharded_by_value: bool) -> SecondaryIndex {
        SecondaryIndex {
            partition: partition.to_string(),
            column: column.to_string(),
            sharded_by_value,
        }
    }

    async fn table(name: &str) -> Table {
        let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../test/data/secondary_index/{name}.zip"));
        let path = hudi_test::extract_test_table(&zip).join(name);
        Table::new(path.to_str().unwrap()).await.unwrap()
    }

    fn set(values: &[&str]) -> HashSet<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    #[test]
    fn test_key_prefix_escapes_as_java() {
        assert_eq!(key_prefix("oslo"), "oslo$");
        assert_eq!(key_prefix(""), "$");
        assert_eq!(key_prefix("a$b\\c\0d"), "a\\$b\\\\c\\\0d$");
        // Not the prefix of a null value, which is a bare null character.
        assert_eq!(key_prefix("\0"), "\\\0$");
    }

    #[test]
    fn test_record_key_of_unescapes_the_key_after_the_value() {
        for (index_key, record_key) in [
            ("oslo$k1", "k1"),
            ("$k1", "k1"),
            ("\0$k1", "k1"),
            ("a\\$b\\\\$k1", "k1"),
            ("oslo$id:1\\$2\\\\3,k2:x", "id:1$2\\3,k2:x"),
            ("oslo$", ""),
        ] {
            assert_eq!(record_key_of(index_key).unwrap(), record_key);
        }
        for invalid in ["", "oslo", "oslo\\$k1", "oslo\\", "oslo$k\\"] {
            assert!(record_key_of(invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn test_parse_takes_built_indexes_on_one_column() {
        let json = br#"{"indexDefinitions": {
            "secondary_index_a": {"sourceFields": ["city"], "version": "V2"},
            "secondary_index_b": {"sourceFields": ["note"], "version": "V1"},
            "secondary_index_c": {"sourceFields": ["zip"]},
            "secondary_index_two": {"sourceFields": ["x", "y"], "version": "V2"},
            "secondary_index_building": {"sourceFields": ["z"], "version": "V2"}
        }}"#;
        let built = ["a", "b", "c", "two", "undefined"].map(|n| format!("secondary_index_{n}"));
        assert_eq!(
            parse_secondary_indexes(json, &built).unwrap(),
            [
                index("secondary_index_a", "city", true),
                index("secondary_index_b", "note", false),
                index("secondary_index_c", "zip", false),
            ]
        );
        assert!(parse_secondary_indexes(b"{", &built).is_err());
    }

    #[tokio::test]
    async fn test_secondary_indexes_of_a_table() {
        let city = || index("secondary_index_idx_city", "city", true);
        let note = || index("secondary_index_idx_note", "note", true);
        assert_eq!(
            secondary_indexes(&table("cow").await).await.unwrap(),
            [city(), note()]
        );
        assert_eq!(
            secondary_indexes(&table("mor").await).await.unwrap(),
            [city()]
        );
        // Hudi 1.2.1 loses updates of the second one.
        assert!(
            secondary_indexes(&table("mor_two_indexes").await)
                .await
                .unwrap()
                .is_empty()
        );
        let v8 = secondary_indexes(&table("v8_cow").await).await.unwrap();
        assert_eq!(v8.len(), 2);
        assert!(v8.iter().all(|index| !index.sharded_by_value));
    }

    #[tokio::test]
    async fn test_more_matches_than_the_limit_are_no_answer() {
        for name in ["cow", "mor", "v8_cow"] {
            let table = table(name).await;
            let index = secondary_indexes(&table).await.unwrap().remove(0);
            let as_of = table.timeline.get_latest_commit_time_as_option().unwrap();
            // `b2`, `c2` and `d0`.
            let shared = set(&["shared"]);
            let found = async |limit| {
                record_keys_of_values(&table, &index, &shared, limit, as_of, None)
                    .await
                    .unwrap()
            };
            assert_eq!(found(3).await, Some(set(&["b2", "c2", "d0"])), "{name}");
            assert_eq!(found(2).await, None, "{name}");
            // Matches of several values, each within the limit.
            let two = set(&["rare", "new"]);
            let found = record_keys_of_values(&table, &index, &two, 1, as_of, None)
                .await
                .unwrap();
            assert_eq!(found, None, "{name}");
        }
    }
}
