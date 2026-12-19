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
//! Avro schemas parsed once per schema text.
//!
//! Every metadata table HFile, and every HFile block of its log files, embeds
//! the writer's schema as JSON, nearly always the same text. Parsing it walks
//! every index payload type, so readers share one parse per text instead.
//!
//! The cache is keyed by the exact text, and parsing depends on nothing else,
//! so an entry is valid for any table and never goes stale.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use apache_avro::{AvroResult, Schema};

/// The most schema text the cache holds, in bytes. It bounds the text only: a
/// parsed schema takes several times the memory of its text. Reaching it
/// empties the cache, so a process reading more distinct schemas than fit
/// parses again rather than growing.
const MAX_CACHED_TEXT_BYTES: usize = 1 << 20;

struct ParsedSchemas {
    by_text: HashMap<String, Arc<Schema>>,
    text_bytes: usize,
    max_text_bytes: usize,
}

impl ParsedSchemas {
    fn new(max_text_bytes: usize) -> Self {
        Self {
            by_text: HashMap::new(),
            text_bytes: 0,
            max_text_bytes,
        }
    }

    /// Keep `schema` as the parse of `json`, unless another parse of it is
    /// already kept, and return the kept one.
    fn keep(&mut self, json: &str, schema: Arc<Schema>) -> Arc<Schema> {
        if let Some(existing) = self.by_text.get(json) {
            return existing.clone();
        }
        if json.len() > self.max_text_bytes {
            return schema;
        }
        if self.text_bytes + json.len() > self.max_text_bytes {
            self.by_text.clear();
            self.text_bytes = 0;
        }
        self.text_bytes += json.len();
        self.by_text.insert(json.to_string(), schema.clone());
        schema
    }
}

static PARSED: LazyLock<Mutex<ParsedSchemas>> =
    LazyLock::new(|| Mutex::new(ParsedSchemas::new(MAX_CACHED_TEXT_BYTES)));

fn parsed() -> std::sync::MutexGuard<'static, ParsedSchemas> {
    PARSED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `json` parsed as an Avro schema, shared with every other caller that parsed
/// the same text.
pub(crate) fn parse_avro_schema(json: &str) -> AvroResult<Arc<Schema>> {
    if let Some(schema) = parsed().by_text.get(json) {
        return Ok(schema.clone());
    }
    // Parsed outside the lock, so two callers may both parse a new text; the
    // first to keep its parse wins.
    let schema = Arc::new(Schema::parse_str(json)?);
    Ok(parsed().keep(json, schema))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record_schema(name: &str, padding: usize) -> String {
        format!(
            r#"{{"type":"record","name":"{name}","doc":"{}","fields":[{{"name":"a","type":"long"}}]}}"#,
            "x".repeat(padding)
        )
    }

    #[test]
    fn test_parse_avro_schema_same_text_shares_one_parse() {
        let text = record_schema("shared_parse", 0);
        let first = parse_avro_schema(&text).unwrap();
        let second = parse_avro_schema(&text).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(*first, Schema::parse_str(&text).unwrap());
    }

    #[test]
    fn test_parse_avro_schema_invalid_text_fails_and_is_not_cached() {
        let text = r#"{"type":"record","name":"broken_parse","fields":[{"name":"a"}]}"#;
        assert!(parse_avro_schema(text).is_err());
        assert!(!parsed().by_text.contains_key(text));
    }

    #[test]
    fn test_parsed_schemas_stay_within_the_bound() {
        let parse = |text: &str| Arc::new(Schema::parse_str(text).unwrap());
        let (a, b) = (record_schema("a", 40), record_schema("b", 40));
        let mut cache = ParsedSchemas::new(a.len() + b.len());
        cache.keep(&a, parse(&a));
        let kept_b = cache.keep(&b, parse(&b));
        assert!(Arc::ptr_eq(&kept_b, &cache.keep(&b, parse(&b))));
        assert_eq!(cache.text_bytes, a.len() + b.len());

        // A text that does not fit beside the others empties the cache.
        let c = record_schema("c", 10);
        cache.keep(&c, parse(&c));
        assert_eq!(cache.by_text.keys().collect::<Vec<_>>(), [&c]);
        assert_eq!(cache.text_bytes, c.len());

        // A text larger than the whole bound is returned and not kept.
        let huge = record_schema("huge", a.len() + b.len());
        let schema = parse(&huge);
        assert!(Arc::ptr_eq(&schema, &cache.keep(&huge, schema.clone())));
        assert!(!cache.by_text.contains_key(&huge));
        assert_eq!(cache.text_bytes, c.len());
    }
}
