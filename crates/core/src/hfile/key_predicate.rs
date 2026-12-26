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
/// Which record keys a read is interested in.
///
/// Mirrors the two shapes Hudi pushes into a metadata read: `Predicates.in` over
/// a full key set, and `startsWithAny` over prefixes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyPredicate {
    /// Exactly these record keys.
    Keys(Vec<String>),
    /// Keys beginning with any of these prefixes.
    Prefixes(Vec<String>),
}

impl KeyPredicate {
    /// A form of this predicate for testing many keys against.
    ///
    /// [`Self::admits`] scans the key list, which is fine for a handful and not
    /// for the thousands a record-index or bloom lookup names: the filter runs
    /// once per record read, so a linear scan makes it records times keys. Build
    /// this once per read and use it instead.
    pub fn matcher(&self) -> KeyMatcher<'_> {
        match self {
            Self::Keys(keys) => KeyMatcher::Keys(keys.iter().map(String::as_str).collect()),
            Self::Prefixes(prefixes) => KeyMatcher::Prefixes(prefixes),
        }
    }

    /// Whether `key` satisfies this predicate.
    ///
    /// Selection reads whole blocks and so returns keys outside the predicate;
    /// this is what the caller filters with. For a large key set, build a
    /// [`Self::matcher`] once rather than calling this per record.
    pub fn admits(&self, key: &str) -> bool {
        match self {
            Self::Keys(keys) => keys.iter().any(|k| k == key),
            Self::Prefixes(prefixes) => prefixes.iter().any(|p| key.starts_with(p.as_str())),
        }
    }
}

/// A [`KeyPredicate`] prepared for repeated tests, borrowing from it.
pub enum KeyMatcher<'a> {
    /// Exact keys, hashed, so a test is constant-time in the key count.
    Keys(std::collections::HashSet<&'a str>),
    /// Prefixes stay a list: there is no hash of "starts with", and a read
    /// carries few prefixes where it can carry very many keys.
    Prefixes(&'a [String]),
}

impl KeyMatcher<'_> {
    /// Whether `key` satisfies the predicate this was built from.
    pub fn admits(&self, key: &str) -> bool {
        match self {
            Self::Keys(keys) => keys.contains(key),
            Self::Prefixes(prefixes) => prefixes.iter().any(|p| key.starts_with(p.as_str())),
        }
    }
}
