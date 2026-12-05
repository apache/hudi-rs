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
//! Resolve Avro name references the way Java Avro does.
//!
//! The Avro spec resolves a reference without a dot in the namespace of the
//! enclosing definition, so a type defined in the null namespace cannot be
//! referred to from inside a named namespace. Java Avro looks a bare name up in
//! the null namespace when the enclosing one does not define it, and Hudi
//! relies on that: it writes a table's first Variant column as
//! `{"name": "variant", "namespace": "", ...}` and every later one as the
//! reference `"variant"`. apache-avro and arrow-avro follow the spec and reject
//! such a schema, so [`resolve_null_namespace_references`] rewrites it into one
//! they accept before either parses it.

use std::borrow::Cow;
use std::collections::HashSet;

use serde_json::Value;

/// The namespace null-namespace types move to when a schema is rewritten. A
/// type keeps its simple name, which is what Avro schema resolution compares.
const NULL_NAMESPACE_STAND_IN: &str = "hudi_rs_null_namespace";

const PRIMITIVES: [&str; 8] = [
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

/// `schema_json` unchanged when every reference in it resolves per the Avro spec,
/// or otherwise rewritten so that it does, keeping what each reference denotes
/// under Java's lookup. In the rewrite every named type declares its namespace,
/// null-namespace types move to a stand-in namespace, and every reference is a
/// full name. A string that is not JSON is returned as is for the parser to reject.
pub(crate) fn resolve_null_namespace_references(schema_json: &str) -> Cow<'_, str> {
    let Ok(mut schema) = serde_json::from_str::<Value>(schema_json) else {
        return Cow::Borrowed(schema_json);
    };
    if !has_null_namespace_fallback(&schema, None, &mut HashSet::new()) {
        return Cow::Borrowed(schema_json);
    }
    qualify(&mut schema, None, &mut HashSet::new());
    Cow::Owned(schema.to_string())
}

/// The namespace and full name of a named type definition `node`.
fn definition_name(node: &Value, enclosing: Option<&str>) -> Option<(Option<String>, String)> {
    let name = node.get("name")?.as_str()?;
    if let Some((ns, _)) = name.rsplit_once('.') {
        return Some((Some(ns.to_string()), name.to_string()));
    }
    let ns = match node.get("namespace").and_then(Value::as_str) {
        Some("") => None,
        Some(ns) => Some(ns.to_string()),
        None => enclosing.map(str::to_string),
    };
    let fullname = match &ns {
        Some(ns) => format!("{ns}.{name}"),
        None => name.to_string(),
    };
    Some((ns, fullname))
}

fn is_named_definition(node: &Value) -> bool {
    matches!(
        node.get("type").and_then(Value::as_str),
        Some("record" | "error" | "enum" | "fixed")
    )
}

/// What a name reference inside `enclosing` denotes under Java's lookup, and
/// whether reaching it took the null-namespace fallback.
fn resolve_reference(
    reference: &str,
    enclosing: Option<&str>,
    defined: &HashSet<String>,
) -> Option<(String, bool)> {
    if PRIMITIVES.contains(&reference) {
        return None;
    }
    if reference.contains('.') {
        return Some((reference.to_string(), false));
    }
    if let Some(ns) = enclosing {
        let qualified = format!("{ns}.{reference}");
        if defined.contains(&qualified) {
            return Some((qualified, false));
        }
        if defined.contains(reference) {
            return Some((reference.to_string(), true));
        }
        return None;
    }
    defined
        .contains(reference)
        .then(|| (reference.to_string(), false))
}

/// Calls `visit` on each schema node directly nested in `node`, with the
/// namespace that encloses it.
fn for_each_child<'a, 'b>(
    node: &'a Value,
    enclosing: Option<&'b str>,
    visit: &mut dyn FnMut(&'a Value, Option<&'b str>),
) {
    match node {
        Value::Array(branches) => branches.iter().for_each(|b| visit(b, enclosing)),
        Value::Object(map) => {
            if let Some(fields) = map.get("fields").and_then(Value::as_array) {
                for field in fields {
                    if let Some(t) = field.get("type") {
                        visit(t, enclosing);
                    }
                }
            }
            for key in ["items", "values"] {
                if let Some(child) = map.get(key) {
                    visit(child, enclosing);
                }
            }
            if let Some(t @ (Value::Object(_) | Value::Array(_))) = map.get("type") {
                visit(t, enclosing);
            }
        }
        _ => {}
    }
}

fn reference_of(node: &Value) -> Option<&str> {
    match node {
        Value::String(s) => Some(s),
        Value::Object(map) if !is_named_definition(node) => map.get("type").and_then(Value::as_str),
        _ => None,
    }
}

/// Whether a reference in `node` needs Java's null-namespace fallback. `defined`
/// holds the full names defined so far: like Java's parser, a reference only
/// sees the types defined before it, and a record sees itself.
fn has_null_namespace_fallback(
    node: &Value,
    enclosing: Option<&str>,
    defined: &mut HashSet<String>,
) -> bool {
    if let Some(reference) = reference_of(node)
        && let Some((_, true)) = resolve_reference(reference, enclosing, defined)
    {
        return true;
    }
    let ns = is_named_definition(node)
        .then(|| definition_name(node, enclosing))
        .flatten()
        .map(|(ns, fullname)| {
            defined.insert(fullname);
            ns
        });
    let inner = match &ns {
        Some(ns) => ns.as_deref(),
        None => enclosing,
    };
    let mut found = false;
    for_each_child(node, inner, &mut |child, enc| {
        found = found || has_null_namespace_fallback(child, enc, defined);
    });
    found
}

/// `fullname` with a null-namespace type moved to the stand-in namespace.
fn moved(fullname: &str) -> String {
    if fullname.contains('.') {
        fullname.to_string()
    } else {
        format!("{NULL_NAMESPACE_STAND_IN}.{fullname}")
    }
}

/// Rewrites `node` so every reference resolves per the spec; `defined` as in
/// [`has_null_namespace_fallback`].
fn qualify(node: &mut Value, enclosing: Option<&str>, defined: &mut HashSet<String>) {
    if let Value::String(reference) = node {
        if let Some((target, _)) = resolve_reference(reference, enclosing, defined) {
            *reference = moved(&target);
        }
        return;
    }
    if let Value::Array(branches) = node {
        branches
            .iter_mut()
            .for_each(|b| qualify(b, enclosing, defined));
        return;
    }
    let mut inner = enclosing.map(str::to_string);
    if is_named_definition(node) {
        if let Some((ns, fullname)) = definition_name(node, enclosing) {
            defined.insert(fullname.clone());
            let (new_ns, simple) = moved(&fullname)
                .rsplit_once('.')
                .map(|(n, s)| (n.to_string(), s.to_string()))
                .expect("a moved name has a namespace");
            node["name"] = Value::String(simple);
            node["namespace"] = Value::String(new_ns);
            inner = ns;
        }
    } else if let Some(Value::String(reference)) = node.get_mut("type")
        && let Some((target, _)) = resolve_reference(reference, enclosing, defined)
    {
        *reference = moved(&target);
    }
    let inner = inner.as_deref();
    let Value::Object(map) = node else { return };
    if let Some(Value::Array(fields)) = map.get_mut("fields") {
        for field in fields {
            if let Some(t) = field.get_mut("type") {
                qualify(t, inner, defined);
            }
        }
    }
    for key in ["items", "values"] {
        if let Some(child) = map.get_mut(key) {
            qualify(child, inner, defined);
        }
    }
    if let Some(t @ (Value::Object(_) | Value::Array(_))) = map.get_mut("type") {
        qualify(t, inner, defined);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::Schema;

    /// The shape Hudi 1.2 writes for a table with three Variant columns, one of
    /// them inside a struct and one inside an array.
    const HUDI_VARIANT_SCHEMA: &str = r#"{"type":"record","name":"t_record","namespace":"hoodie.t","fields":[
        {"name":"v","type":["null",{"type":"record","name":"variant","namespace":"","fields":[
            {"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}],"logicalType":"variant"}],"default":null},
        {"name":"w","type":["null","variant"],"default":null},
        {"name":"s","type":["null",{"type":"record","name":"s","namespace":"hoodie.t.t_record","fields":[
            {"name":"nv","type":["null","variant"],"default":null}]}],"default":null},
        {"name":"arr","type":["null",{"type":"array","items":["null","variant"]}],"default":null}]}"#;

    #[test]
    fn java_null_namespace_fallback_is_rewritten_to_parse() {
        assert!(Schema::parse_str(HUDI_VARIANT_SCHEMA).is_err());
        let rewritten = resolve_null_namespace_references(HUDI_VARIANT_SCHEMA);
        assert!(matches!(rewritten, Cow::Owned(_)));
        let schema = Schema::parse_str(&rewritten).unwrap();
        let canonical = schema.canonical_form();
        assert_eq!(
            canonical.matches("hudi_rs_null_namespace.variant").count(),
            4,
            "one definition and three references: {canonical}"
        );
        // Names other than the moved one keep their namespaces.
        assert!(canonical.contains("\"hoodie.t.t_record.s\""));
    }

    #[test]
    fn spec_resolvable_schema_is_left_alone() {
        let single = r#"{"type":"record","name":"t_record","namespace":"hoodie.t","fields":[
            {"name":"v","type":["null",{"type":"record","name":"variant","namespace":"","fields":[
                {"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}]}]},
            {"name":"e","type":{"type":"enum","name":"E","symbols":["A"]}},
            {"name":"f","type":"E"},
            {"name":"g","type":"hoodie.t.E"}]}"#;
        assert!(matches!(
            resolve_null_namespace_references(single),
            Cow::Borrowed(_)
        ));
        assert!(matches!(
            resolve_null_namespace_references("not json"),
            Cow::Borrowed("not json")
        ));
    }

    #[test]
    fn reference_resolves_against_earlier_definitions_only() {
        // `nv` comes before the record `hoodie.t.t_record.variant` is defined, so
        // Java resolves it to the null-namespace `variant`; `x` comes after it.
        let schema = r#"{"type":"record","name":"t_record","namespace":"hoodie.t","fields":[
            {"name":"v","type":{"type":"record","name":"variant","namespace":"","fields":[
                {"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}]}},
            {"name":"s","type":{"type":"record","name":"s","fields":[{"name":"nv","type":"variant"}]}},
            {"name":"variant","type":{"type":"record","name":"variant","fields":[{"name":"a","type":"int"}]}},
            {"name":"x","type":"variant"}]}"#;
        let rewritten = resolve_null_namespace_references(schema);
        let parsed: Value = serde_json::from_str(&rewritten).unwrap();
        assert_eq!(
            parsed["fields"][1]["type"]["fields"][0]["type"],
            "hudi_rs_null_namespace.variant"
        );
        assert_eq!(parsed["fields"][3]["type"], "hoodie.t.variant");
        Schema::parse_str(&rewritten).unwrap();
    }

    #[test]
    fn enclosing_namespace_definition_wins_over_fallback() {
        // `x` inside `ns` names `ns.x`, even though a null-namespace `x` exists too.
        let schema = r#"{"type":"record","name":"r","fields":[
            {"name":"a","type":{"type":"fixed","name":"x","size":1}},
            {"name":"b","type":{"type":"record","name":"in","namespace":"ns","fields":[
                {"name":"c","type":{"type":"fixed","name":"x","size":2}},
                {"name":"d","type":"x"},
                {"name":"e","type":{"type":"record","name":"deep","fields":[{"name":"f","type":"r"}]}}]}}]}"#;
        let rewritten = resolve_null_namespace_references(schema);
        let parsed: Value = serde_json::from_str(&rewritten).unwrap();
        let inner = &parsed["fields"][1]["type"]["fields"];
        assert_eq!(inner[1]["type"], "ns.x");
        assert_eq!(
            inner[2]["type"]["fields"][0]["type"],
            "hudi_rs_null_namespace.r"
        );
        Schema::parse_str(&rewritten).unwrap();
    }
}
