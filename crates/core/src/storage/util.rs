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

//! Utility functions for storage.
use std::path::{Component, Path, PathBuf};

use url::Url;

use crate::storage::Result;
use crate::storage::error::StorageError::{InvalidPath, UrlParseError};

/// Parses a URI string into a URL.
///
/// A string that is not a URL is taken as a local directory path. A relative one is resolved
/// against the current directory, and `.` and `..` are folded lexically without touching the
/// file system, so `lake/t`, `./lake/t` and `../lake/t` work like an absolute path. Folding is
/// lexical: `link/..` is the current directory even when `link` is a symbolic link. A string
/// with a scheme that fails to parse, such as `s3://bucket:bad/t`, is an error, not a path.
/// On Windows, a path that starts with a drive letter, such as `C:\lake\t`, is a local path.
pub fn parse_uri(uri: &str) -> Result<Url> {
    let mut url = match parse_url(uri) {
        Ok(url) => url,
        Err(e @ url::ParseError::RelativeUrlWithoutBase) => {
            local_directory_url(uri).ok_or(UrlParseError(e))?
        }
        Err(e) => return Err(UrlParseError(e)),
    };

    if url.path().ends_with('/') {
        let err = InvalidPath(format!("Url {url:?} cannot be a base"));
        url.path_segments_mut().map_err(|_| err)?.pop();
    }

    Ok(url)
}

/// Parses a URL, taking a Windows path that starts with a drive letter as no URL. No URL
/// scheme in use is a single letter, but `C:\lake\t` parses as a URL with the scheme `c`.
fn parse_url(uri: &str) -> std::result::Result<Url, url::ParseError> {
    match uri.as_bytes() {
        [drive, b':', ..] if cfg!(windows) && drive.is_ascii_alphabetic() => {
            Err(url::ParseError::RelativeUrlWithoutBase)
        }
        _ => Url::parse(uri),
    }
}

/// Returns a table base URI that does not depend on the current directory: a relative local
/// path becomes the `file://` URL [`parse_uri`] resolves it to, and anything else is returned
/// as given. On Windows, an absolute local path becomes a `file://` URL too, since callers that
/// parse the result as a URL would take the drive letter for a scheme.
///
/// A table resolves its base URI once, where it is created or opened, so changing the current
/// directory later does not move it. A path that cannot be resolved is returned as given, and
/// [`parse_uri`] reports the error when storage is built from it.
pub fn absolute_base_uri(uri: &str) -> String {
    if parse_url(uri).is_ok() || (cfg!(not(windows)) && Path::new(uri).is_absolute()) {
        return uri.to_string();
    }
    parse_uri(uri).map_or_else(|_| uri.to_string(), |url| url.to_string())
}

fn local_directory_url(path: &str) -> Option<Url> {
    let mut folded = PathBuf::new();
    for component in std::path::absolute(path).ok()?.components() {
        match component {
            Component::ParentDir => {
                folded.pop();
            }
            other => folded.push(other.as_os_str()),
        }
    }
    Url::from_directory_path(folded).ok()
}

/// Returns the scheme and authority of a URL in the form of `scheme://authority`.
pub fn get_scheme_authority(url: &Url) -> String {
    format!("{}://{}", url.scheme(), url.authority())
}

/// Joins a base relative path with a segment using forward slashes.
///
/// The result is a relative object-store path and must keep forward slashes
/// on every platform: on Windows, `PathBuf`-based joins introduce `\`,
/// which object-store paths and partition-value parsing cannot interpret.
pub fn join_path_segments(base: &str, segment: &str) -> String {
    let base = base.trim_matches('/');
    let segment = segment.trim_matches('/');
    match (base.is_empty(), segment.is_empty()) {
        (true, true) => String::new(),
        (true, false) => segment.to_string(),
        (false, true) => base.to_string(),
        (false, false) => format!("{base}/{segment}"),
    }
}

/// Joins a base URL with a list of segments.
pub fn join_url_segments(base_url: &Url, segments: &[&str]) -> Result<Url> {
    let mut url = base_url.clone();

    if url.path().ends_with('/') {
        url.path_segments_mut().unwrap().pop();
    }

    for &seg in segments {
        let segs: Vec<_> = seg.split('/').filter(|&s| !s.is_empty()).collect();
        let err = InvalidPath(format!("Url {url:?} cannot be a base"));
        url.path_segments_mut().map_err(|_| err)?.extend(segs);
    }

    Ok(url)
}

/// The table metadata directory under the base, upper-cased.
const HOODIE_DIR_UPPER: &str = ".HOODIE";

/// `relative`, a path a table service plan names under `base` for deletion,
/// normalized, refused unless storage resolves it strictly under the base and
/// outside `.hoodie`. Storage drops empty, `.` and `..` segments and the URL
/// parser strips tab and newline before folding dot segments, so `.`, `"\t"`
/// or `".\t."` would otherwise resolve to the base or above it.
pub(crate) fn safe_table_relative_path(base: &Url, relative: &str) -> Result<String> {
    safe_table_relative_path_for(base, relative, cfg!(windows) && base.scheme() == "file")
}

/// [`safe_table_relative_path`], with `windows_paths` when the path resolves
/// to a Win32 file path, which takes `\` as a separator, `:` as a stream
/// separator, drops trailing dots and spaces from a segment, and answers to
/// 8.3 short names such as `HOODIE~1`. Elsewhere those are literal names Java
/// may write in a partition value, since it escapes them only with
/// `hoodie.datasource.write.partitionpath.urlencode`. On every platform a
/// segment is compared to `.hoodie` upper-cased and without trailing dots,
/// spaces or default-ignorable code points, as case-insensitive, FAT, HFS+
/// and casefolded ext4 file systems resolve names.
pub(crate) fn safe_table_relative_path_for(
    base: &Url,
    relative: &str,
    windows_paths: bool,
) -> Result<String> {
    let refused = |why: &str| Err(InvalidPath(format!("{relative:?} {why}")));
    if relative.chars().any(char::is_control) {
        return refused("holds a control character");
    }
    if windows_paths && relative.contains(['\\', ':']) {
        return refused("holds a separator of a Windows path");
    }
    let segments: Vec<&str> = relative
        .split('/')
        .filter(|segment| !segment.is_empty() && *segment != ".")
        .collect();
    if segments.is_empty() {
        return refused("is the table base path");
    }
    if segments.contains(&"..") {
        return refused("is not under the table base path");
    }
    if windows_paths
        && segments
            .iter()
            .any(|segment| segment.trim_end_matches(['.', ' ']).is_empty())
    {
        return refused("has a segment that is empty in a Windows path");
    }
    if windows_paths && segments.iter().any(|segment| is_short_name(segment)) {
        return refused("has a segment that may be a Windows short name of table metadata");
    }
    if segments.iter().any(|segment| is_table_metadata(segment)) {
        return refused("is table metadata");
    }
    let normalized = segments.join("/");
    let resolved = join_url_segments(base, &[&normalized])?;
    let under_base = resolved
        .path()
        .strip_prefix(base.path().trim_end_matches('/'))
        .and_then(|rest| rest.strip_prefix('/'))
        .filter(|rest| !rest.is_empty());
    match under_base {
        Some(rest) if !rest.split('/').any(is_table_metadata) => Ok(normalized),
        Some(_) => refused("resolves to table metadata"),
        None => refused("does not resolve to a path under the table base path"),
    }
}

fn is_table_metadata(segment: &str) -> bool {
    let visible: String = segment
        .chars()
        .filter(|c| !is_default_ignorable(*c))
        .collect();
    visible.trim_end_matches(['.', ' ']).to_uppercase() == HOODIE_DIR_UPPER
}

/// An 8.3 short name without an extension, the shape Windows gives `.hoodie`:
/// at most eight characters of the 8.3 character set ending in `~` and
/// digits, such as `HOODIE~1` or the hashed `HO1A2B~1`.
fn is_short_name(segment: &str) -> bool {
    let segment = segment.trim_end_matches(['.', ' ']);
    segment.chars().count() <= 8
        && segment.rsplit_once('~').is_some_and(|(stem, digits)| {
            !stem.is_empty()
                && !stem.contains(['.', ' ', '=', '+', ',', ';', '[', ']'])
                && !digits.is_empty()
                && digits.chars().all(|c| c.is_ascii_digit())
        })
}

/// Unicode `Default_Ignorable_Code_Point`, which HFS+ and casefolded ext4
/// drop when they compare names.
fn is_default_ignorable(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{034F}'
            | '\u{061C}'
            | '\u{115F}'..='\u{1160}'
            | '\u{17B4}'..='\u{17B5}'
            | '\u{180B}'..='\u{180F}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{3164}'
            | '\u{FE00}'..='\u{FE0F}'
            | '\u{FEFF}'
            | '\u{FFA0}'
            | '\u{FFF0}'..='\u{FFF8}'
            | '\u{1BCA0}'..='\u{1BCA3}'
            | '\u{1D173}'..='\u{1D17A}'
            | '\u{E0000}'..='\u{E0FFF}'
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn parse_valid_uri_in_various_forms() {
        let urls = vec![
            parse_uri("file:/foo/").unwrap(),
            parse_uri("file:///foo/").unwrap(),
            parse_uri("hdfs://foo/").unwrap(),
            parse_uri("s3://foo").unwrap(),
            parse_uri("s3://foo/").unwrap(),
            parse_uri("s3a://foo/bar/").unwrap(),
            parse_uri("gs://foo/").unwrap(),
            parse_uri("wasb://foo/bar").unwrap(),
            parse_uri("wasbs://foo/").unwrap(),
        ];
        let schemes = vec![
            "file", "file", "hdfs", "s3", "s3", "s3a", "gs", "wasb", "wasbs",
        ];
        let paths = vec!["/foo", "/foo", "/", "", "/", "/bar", "/", "/bar", "/"];
        assert_eq!(urls.iter().map(|u| u.scheme()).collect::<Vec<_>>(), schemes);
        assert_eq!(urls.iter().map(|u| u.path()).collect::<Vec<_>>(), paths);
    }

    // A bare POSIX root-relative path (no scheme, no drive letter) is only a
    // valid directory path on Unix; on Windows `Url::from_directory_path`
    // rejects it, so this case is exercised only off-Windows.
    #[cfg(not(windows))]
    #[test]
    fn parse_bare_posix_root_relative_path() {
        let url = parse_uri("/foo/").unwrap();
        assert_eq!(url.scheme(), "file");
        assert_eq!(url.path(), "/foo");
    }

    #[cfg(not(windows))]
    #[test]
    fn parse_relative_path_against_current_dir() {
        let cwd = std::env::current_dir().unwrap();
        let parent = cwd.parent().unwrap().to_path_buf();
        for (relative, expected) in [
            ("lake/t", cwd.join("lake/t")),
            ("lake/t/", cwd.join("lake/t")),
            ("./lake/t", cwd.join("lake/t")),
            ("lake/./x/../t", cwd.join("lake/t")),
            ("../lake/t", parent.join("lake/t")),
        ] {
            let url = parse_uri(relative).unwrap();
            assert_eq!(url.scheme(), "file", "{relative}");
            assert_eq!(url.to_file_path().unwrap(), expected, "{relative}");
        }
    }

    #[cfg(not(windows))]
    #[test]
    fn parse_absolute_path_with_parent_dir() {
        let url = parse_uri("/lake/x/../t").unwrap();
        assert_eq!(url.as_str(), "file:///lake/t");
        assert_eq!(parse_uri("/../lake/t").unwrap().as_str(), "file:///lake/t");
    }

    #[test]
    fn parse_malformed_url_is_an_error_not_a_local_path() {
        for malformed in ["s3://bucket:bad/t", "http://[::1/t"] {
            assert!(parse_uri(malformed).is_err(), "{malformed}");
            assert_eq!(absolute_base_uri(malformed), malformed);
        }
    }

    #[cfg(not(windows))]
    #[test]
    fn parse_parent_dir_through_symlink_lexically() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("a/b")).unwrap();
        std::os::unix::fs::symlink(root.join("a/b"), root.join("link")).unwrap();
        let url = parse_uri(root.join("link/../t").to_str().unwrap()).unwrap();
        assert_eq!(url.to_file_path().unwrap(), root.join("t"));
    }

    #[cfg(not(windows))]
    #[test]
    fn absolute_base_uri_resolves_only_relative_paths() {
        let cwd = std::env::current_dir().unwrap();
        let expected = Url::from_directory_path(cwd.join("lake/t")).unwrap();
        assert_eq!(
            absolute_base_uri("./lake/t"),
            expected.as_str().trim_end_matches('/')
        );
        for unchanged in ["/lake/t", "file:///lake/t", "s3://bucket/lake/t", ""] {
            assert_eq!(absolute_base_uri(unchanged), unchanged);
        }
    }

    #[cfg(windows)]
    #[test]
    fn a_windows_path_is_a_local_path() {
        for (path, expected) in [
            (r"C:\lake\t", "file:///C:/lake/t"),
            ("C:/lake/t", "file:///C:/lake/t"),
            (r"c:\lake\t\", "file:///C:/lake/t"),
            (r"C:\lake\x\..\my t", "file:///C:/lake/my%20t"),
            (r"\\server\share\t", "file://server/share/t"),
        ] {
            assert_eq!(parse_uri(path).unwrap().as_str(), expected, "{path}");
            assert_eq!(absolute_base_uri(path), expected, "{path}");
        }
        for unchanged in ["file:///C:/lake/t", "s3://bucket/lake/t"] {
            assert_eq!(absolute_base_uri(unchanged), unchanged);
        }
    }

    #[test]
    fn join_base_url_with_segments() {
        let base_url = Url::from_str("file:///base").unwrap();

        assert_eq!(
            join_url_segments(&base_url, &["foo"]).unwrap(),
            Url::from_str("file:///base/foo").unwrap()
        );

        assert_eq!(
            join_url_segments(&base_url, &["/foo"]).unwrap(),
            Url::from_str("file:///base/foo").unwrap()
        );

        assert_eq!(
            join_url_segments(&base_url, &["/foo", "bar/", "/baz/"]).unwrap(),
            Url::from_str("file:///base/foo/bar/baz").unwrap()
        );

        assert_eq!(
            join_url_segments(&base_url, &["foo/", "", "bar/baz"]).unwrap(),
            Url::from_str("file:///base/foo/bar/baz").unwrap()
        );

        assert_eq!(
            join_url_segments(&base_url, &["foo1/bar1", "foo2/bar2"]).unwrap(),
            Url::from_str("file:///base/foo1/bar1/foo2/bar2").unwrap()
        );
    }

    #[test]
    fn join_failed_due_to_invalid_base() {
        let base_url = Url::from_str("foo:text/plain,bar").unwrap();
        let result = join_url_segments(&base_url, &["foo"]);
        assert!(result.is_err());
    }

    #[test]
    fn join_path_segments_uses_forward_slashes() {
        assert_eq!(join_path_segments("", "dt=2024"), "dt=2024");
        assert_eq!(
            join_path_segments("dt=2024", "month=01"),
            "dt=2024/month=01"
        );
        assert_eq!(
            join_path_segments("dt=2024/month=01", "day=01"),
            "dt=2024/month=01/day=01"
        );
        assert_eq!(
            join_path_segments("/dt=2024/", "/month=01/"),
            "dt=2024/month=01"
        );
        assert_eq!(join_path_segments("", ""), "");
        assert_eq!(
            join_path_segments(".hoodie", "20240101000000000.commit"),
            ".hoodie/20240101000000000.commit"
        );
        // A hive-style two-level partition must stay forward-slashed.
        assert_eq!(join_path_segments("a=1", "b=2"), "a=1/b=2");
        // Non-empty base with an empty segment returns the trimmed base.
        assert_eq!(join_path_segments("dt=2024", ""), "dt=2024");
        assert_eq!(join_path_segments("dt=2024/", ""), "dt=2024");
    }

    #[test]
    fn safe_table_relative_path_refuses_the_base_its_parents_and_metadata() {
        let base = Url::parse("file:///tmp/t/").unwrap();
        for windows_paths in [false, true] {
            for path in [
                "",
                ".",
                "./",
                "/",
                "..",
                "../t2/f.parquet",
                "city=sf/../../t2/f.parquet",
                ".\t.",
                ".\n./t2/f.parquet",
                "\t.hoodie/hoodie.properties",
                "city=sf\r",
                ".hoodie",
                ".hoodie/hoodie.properties",
                "./.hoodie/timeline",
                "city=sf/.hoodie/f",
                ".HOODIE/hoodie.properties",
                ".Hoodie",
                ".hoodie.",
                ".hoodie /timeline",
                ".hoodie. .",
                ".hoo\u{200c}die/hoodie.properties",
                "\u{feff}.hoodie",
                ".hoo\u{ad}die/hoodie.properties",
                ".hoodie\u{fe0f}/hoodie.properties",
                ".hood\u{131}e/hoodie.properties",
            ] {
                let refused = safe_table_relative_path_for(&base, path, windows_paths);
                assert!(
                    matches!(refused, Err(InvalidPath(_))),
                    "{path:?} windows={windows_paths}: {refused:?}"
                );
            }
        }
    }

    #[test]
    fn safe_table_relative_path_refuses_windows_spellings_only_on_windows_paths() {
        let base = Url::parse("file:///tmp/t/").unwrap();
        for path in [
            "x\\..\\..",
            "city=sf\\..\\..\\t2\\f.parquet",
            "a\\b",
            ".hoodie::$INDEX_ALLOCATION",
            "city=sf/f.parquet:stream",
            " ",
            "city=sf/ ",
            "...",
            "city=sf/. ./f.parquet",
            "HOODIE~1/hoodie.properties",
            "hoodie~1",
            "HOODIE~2.",
            "HO1A2B~1/timeline",
            "HOME~2",
        ] {
            let refused = safe_table_relative_path_for(&base, path, true);
            assert!(
                matches!(refused, Err(InvalidPath(_))),
                "{path:?}: {refused:?}"
            );
        }
        for path in ["k=v~1", "a b~1", "x[1]~2"] {
            assert_eq!(
                safe_table_relative_path_for(&base, path, true).unwrap(),
                path,
                "{path:?}"
            );
        }
        for path in [
            "city=a.",
            "city=a ",
            "a\\b",
            "a:b",
            "...",
            "city=sf/ /f.parquet",
            "HOME~2",
            "HOODIE~1",
            "HO1A2B~1/f.parquet",
            "city=a~1/f.parquet",
        ] {
            assert_eq!(
                safe_table_relative_path_for(&base, path, false).unwrap(),
                path,
                "{path:?}"
            );
        }
    }

    #[test]
    fn safe_table_relative_path_keeps_partition_and_file_names() {
        for base in ["file:///tmp/t", "file:///tmp/t/", "s3://bucket/a%20b/t"] {
            let base = Url::parse(base).unwrap();
            for windows_paths in [false, true] {
                for (path, normalized) in [
                    ("f.parquet", "f.parquet"),
                    ("/city=sf//f.parquet", "city=sf/f.parquet"),
                    (
                        "./year=2024/month=01/day=02/f.parquet",
                        "year=2024/month=01/day=02/f.parquet",
                    ),
                    (
                        "city=san%20jose%2Fca/f.parquet",
                        "city=san%20jose%2Fca/f.parquet",
                    ),
                    ("%2e%2e/f.parquet", "%2e%2e/f.parquet"),
                    ("city=a b/f.parquet", "city=a b/f.parquet"),
                    (
                        "city=san jos\u{e9}/f.parquet",
                        "city=san jos\u{e9}/f.parquet",
                    ),
                    ("city=.hoodie/f.parquet", "city=.hoodie/f.parquet"),
                    (
                        "hoodie/.hoodie_partition_metadata",
                        "hoodie/.hoodie_partition_metadata",
                    ),
                    (
                        "city=sf/.f1_20240101.log.1_0-1-1",
                        "city=sf/.f1_20240101.log.1_0-1-1",
                    ),
                    ("..f/f.parquet", "..f/f.parquet"),
                    ("home~2.parquet", "home~2.parquet"),
                ] {
                    assert_eq!(
                        safe_table_relative_path_for(&base, path, windows_paths).unwrap(),
                        normalized,
                        "{base} {path:?} windows={windows_paths}"
                    );
                }
            }
        }
    }
}
