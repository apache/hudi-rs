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

/// The table base URI `uri` as engines that take paths literally name it: a
/// URL percent-encodes its path, which Hadoop's `Path` and Java's
/// `StoragePath` do not decode. A plain path is returned as given.
pub(crate) fn literal_base_uri(uri: &str) -> String {
    if parse_url(uri).is_err() {
        return uri.to_string();
    }
    percent_encoding::percent_decode_str(uri)
        .decode_utf8()
        .map_or_else(|_| uri.to_string(), |decoded| decoded.into_owned())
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

    #[test]
    fn literal_base_uri_decodes_only_urls() {
        for (uri, expected) in [
            ("file:///my%20lake/t", "file:///my lake/t"),
            ("s3://bucket/a%25b/t", "s3://bucket/a%b/t"),
            ("s3://bucket/lake/t", "s3://bucket/lake/t"),
            ("s3://bucket/%FF/t", "s3://bucket/%FF/t"),
            ("/my%20lake/t", "/my%20lake/t"),
        ] {
            assert_eq!(literal_base_uri(uri), expected);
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
}
