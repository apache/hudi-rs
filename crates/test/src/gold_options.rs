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
//! Reads a fixture's `gold_options/`: one gold directory per read-option case, and the
//! `manifest.json` that `gold_options.scala` writes. The set of cases differs per fixture.

use std::path::Path;

use serde::Deserialize;

/// One read-option case: the read options that produced its gold. A field left out is not set,
/// and [`read_option_manifest`] rejects a case that sets none.
#[derive(Debug, Clone, Deserialize)]
pub struct OptionCase {
    pub name: String,
    /// Columns to select, in the order the output must have them. `None` reads every column.
    #[serde(default)]
    pub projection: Option<Vec<String>>,
    /// Read base files only, skipping log merge.
    #[serde(default)]
    pub read_optimized: bool,
    /// Incremental window lower bound. Set together with [`Self::end_timestamp`].
    #[serde(default)]
    pub start_timestamp: Option<String>,
    /// Incremental window upper bound.
    #[serde(default)]
    pub end_timestamp: Option<String>,
}

impl OptionCase {
    /// Whether this case reads incrementally.
    pub fn is_incremental(&self) -> bool {
        self.start_timestamp.is_some() || self.end_timestamp.is_some()
    }

    /// Whether the case sets any read option at all.
    fn sets_any_option(&self) -> bool {
        self.projection.is_some() || self.read_optimized || self.is_incremental()
    }
}

/// Every case one fixture ships.
#[derive(Debug, Clone, Deserialize)]
pub struct OptionManifest {
    /// The fixture the manifest was generated for. Checked against the sibling table directory,
    /// so a manifest copied from another fixture is caught.
    pub fixture: String,
    pub cases: Vec<OptionCase>,
}

/// Whether `options_dir` holds a manifest. Not every fixture ships one.
pub fn has_option_manifest(options_dir: &str) -> bool {
    manifest_path(options_dir).is_file()
}

fn manifest_path(options_dir: &str) -> std::path::PathBuf {
    Path::new(options_dir).join("manifest.json")
}

/// Where one case's gold parquet lives.
pub fn case_gold_dir(options_dir: &str, case: &str) -> String {
    Path::new(options_dir)
        .join(case)
        .to_str()
        .unwrap_or_default()
        .to_string()
}

/// Reads a fixture's option manifest. Returns `Err` for anything malformed, since a dropped case
/// would make the fixture look covered while asserting nothing.
pub fn read_option_manifest(options_dir: &str) -> Result<OptionManifest, String> {
    let path = manifest_path(options_dir);
    let text = std::fs::read_to_string(&path)
        .map_err(|e| format!("read manifest '{}': {e}", path.display()))?;
    let manifest: OptionManifest = serde_json::from_str(&text)
        .map_err(|e| format!("parse manifest '{}': {e}", path.display()))?;

    // A manifest of another fixture would compare this table's output with another table's gold.
    let sibling = Path::new(options_dir)
        .parent()
        .map(|root| root.join(&manifest.fixture));
    if !sibling.is_some_and(|s| s.is_dir()) {
        return Err(format!(
            "manifest '{}' claims fixture '{}', but no table directory by that \
             name sits beside it",
            path.display(),
            manifest.fixture
        ));
    }

    if manifest.cases.is_empty() {
        return Err(format!(
            "manifest '{}' lists no cases; a fixture that ships gold_options must \
             exercise at least one",
            path.display()
        ));
    }

    let mut seen = std::collections::HashSet::new();
    for case in &manifest.cases {
        if !case.sets_any_option() {
            return Err(format!(
                "manifest '{}' case '{}' sets no read option; it would repeat the \
                 full read under another name",
                path.display(),
                case.name
            ));
        }
        if case.projection.as_ref().is_some_and(Vec::is_empty) {
            return Err(format!(
                "manifest '{}' case '{}' has an empty projection",
                path.display(),
                case.name
            ));
        }
        // With one bound the reader defaults the other, which the gold was not made with.
        if case.is_incremental() && (case.start_timestamp.is_none() || case.end_timestamp.is_none())
        {
            return Err(format!(
                "manifest '{}' case '{}' sets only one incremental bound; both are \
                 required",
                path.display(),
                case.name
            ));
        }
        if !seen.insert(case.name.as_str()) {
            return Err(format!(
                "manifest '{}' names case '{}' twice",
                path.display(),
                case.name
            ));
        }
        let dir = case_gold_dir(options_dir, &case.name);
        if !Path::new(&dir).is_dir() {
            return Err(format!(
                "manifest '{}' names case '{}' but '{dir}' does not exist",
                path.display(),
                case.name
            ));
        }
    }
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lays out an unpacked fixture and returns its `gold_options/` path. `case_dirs` is separate
    /// from the manifest, so a test can name a case whose directory is missing.
    fn write_options_dir(
        root: &Path,
        fixture: &str,
        manifest_json: &str,
        case_dirs: &[&str],
    ) -> String {
        std::fs::create_dir_all(root.join(fixture)).unwrap();
        let dir = root.join("gold_options");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("manifest.json"), manifest_json).unwrap();
        for case in case_dirs {
            std::fs::create_dir_all(dir.join(case)).unwrap();
        }
        dir.to_str().unwrap().to_string()
    }

    const VALID: &str = r#"{
        "fixture": "t",
        "cases": [
            { "name": "key_only", "projection": ["key"] },
            { "name": "drop_key", "projection": ["ts", "value"] }
        ]
    }"#;

    #[test]
    fn test_read_option_manifest_valid_round_trips() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = write_options_dir(tmp.path(), "t", VALID, &["key_only", "drop_key"]);

        let manifest = read_option_manifest(&dir).expect("a well-formed manifest must load");
        assert_eq!(manifest.fixture, "t");
        assert_eq!(manifest.cases.len(), 2);
        assert_eq!(manifest.cases[1].name, "drop_key");
        // Projection order is the contract with `with_projection`, so it must
        // survive the round trip exactly rather than as a set.
        assert_eq!(
            manifest.cases[1].projection.as_deref(),
            Some(["ts".to_string(), "value".to_string()].as_slice())
        );
        // Options a case does not mention stay unset.
        assert!(!manifest.cases[1].read_optimized);
        assert!(!manifest.cases[1].is_incremental());
    }

    /// The non-projection option kinds round trip, and a case may combine them.
    #[test]
    fn test_read_option_manifest_reads_every_option_kind() {
        let tmp = tempfile::tempdir().unwrap();
        let json = r#"{"fixture": "t", "cases": [
            {"name": "ro", "read_optimized": true},
            {"name": "incr", "start_timestamp": "0", "end_timestamp": "99"},
            {"name": "both", "projection": ["key"], "read_optimized": true}
        ]}"#;
        let dir = write_options_dir(tmp.path(), "t", json, &["ro", "incr", "both"]);

        let manifest = read_option_manifest(&dir).expect("every option kind must load");
        assert!(manifest.cases[0].read_optimized && !manifest.cases[0].is_incremental());
        assert!(manifest.cases[1].is_incremental());
        assert_eq!(manifest.cases[1].start_timestamp.as_deref(), Some("0"));
        assert_eq!(manifest.cases[1].end_timestamp.as_deref(), Some("99"));
        assert!(manifest.cases[2].read_optimized && manifest.cases[2].projection.is_some());
    }

    /// A case setting nothing would silently repeat the full read.
    #[test]
    fn test_read_option_manifest_optionless_case_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let json = r#"{"fixture": "t", "cases": [{"name": "c"}]}"#;
        let dir = write_options_dir(tmp.path(), "t", json, &["c"]);

        let err = read_option_manifest(&dir).expect_err("a case with no options must error");
        assert!(
            err.contains("sets no read option"),
            "unexpected error: {err}"
        );
    }

    /// Half a window would take the reader's default for the other bound, which
    /// is not what the generator asked Hudi for.
    #[test]
    fn test_read_option_manifest_half_open_window_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let json = r#"{"fixture": "t", "cases": [{"name": "c", "start_timestamp": "0"}]}"#;
        let dir = write_options_dir(tmp.path(), "t", json, &["c"]);

        let err = read_option_manifest(&dir).expect_err("a half-open window must error");
        assert!(
            err.contains("only one incremental bound"),
            "unexpected error: {err}"
        );
    }

    /// A case naming gold that isn't there must fail loudly. Skipping it would
    /// silently reduce coverage while still reporting the fixture as swept.
    #[test]
    fn test_read_option_manifest_missing_case_dir_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = write_options_dir(tmp.path(), "t", VALID, &["key_only"]);

        let err = read_option_manifest(&dir).expect_err("a missing case directory must error");
        assert!(err.contains("drop_key"), "error must name the case: {err}");
    }

    /// A manifest lifted from another fixture must not be read against this
    /// table's output — the gold it points at describes a different table.
    #[test]
    fn test_read_option_manifest_wrong_fixture_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = write_options_dir(tmp.path(), "other", VALID, &["key_only", "drop_key"]);

        let err = read_option_manifest(&dir).expect_err("a foreign manifest must error");
        assert!(
            err.contains("claims fixture 't'"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_read_option_manifest_empty_cases_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = write_options_dir(tmp.path(), "t", r#"{"fixture": "t", "cases": []}"#, &[]);

        let err = read_option_manifest(&dir).expect_err("an empty case list must error");
        assert!(err.contains("no cases"), "unexpected error: {err}");
    }

    #[test]
    fn test_read_option_manifest_empty_projection_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let json = r#"{"fixture": "t", "cases": [{"name": "c", "projection": []}]}"#;
        let dir = write_options_dir(tmp.path(), "t", json, &["c"]);

        let err = read_option_manifest(&dir).expect_err("an empty projection must error");
        assert!(err.contains("empty projection"), "unexpected error: {err}");
    }

    /// Two cases sharing a name would silently compare one case's output against
    /// the other's gold.
    #[test]
    fn test_read_option_manifest_duplicate_case_name_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let json = r#"{"fixture": "t", "cases": [
            {"name": "c", "projection": ["a"]},
            {"name": "c", "projection": ["b"]}
        ]}"#;
        let dir = write_options_dir(tmp.path(), "t", json, &["c"]);

        let err = read_option_manifest(&dir).expect_err("a duplicate case name must error");
        assert!(err.contains("twice"), "unexpected error: {err}");
    }

    #[test]
    fn test_has_option_manifest_reports_absence() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(!has_option_manifest(tmp.path().to_str().unwrap()));

        let dir = write_options_dir(tmp.path(), "t", VALID, &["key_only", "drop_key"]);
        assert!(has_option_manifest(&dir));
    }
}
