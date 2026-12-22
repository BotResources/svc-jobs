//! What Jobs keeps of a text it is given: never U+0000.
//!
//! A NUL is not text. A runner or a producer sends one when it copies a
//! process's binary output, nobody reading the text can see it, and no text
//! Jobs keeps — a log line, a label, a note, a runner's report — ever holds it.
//! It is dropped from display text and from the values of a report; a key of a
//! report keeps its identity instead, its NUL turned into U+FFFD so that two
//! keys stay two keys. A routing key or an identity is never repaired: it is
//! refused (see `keys`).

use std::borrow::Cow;

use serde_json::{Map, Value};

const NUL: char = '\u{0}';
const REPLACEMENT: char = '\u{FFFD}';

pub(crate) fn text(value: &str) -> Cow<'_, str> {
    if value.contains(NUL) {
        Cow::Owned(value.replace(NUL, ""))
    } else {
        Cow::Borrowed(value)
    }
}

/// The document without a NUL anywhere: dropped from every string value, turned
/// into U+FFFD in every key. Numbers, booleans, nulls, the shape and every
/// entry are kept — a repaired key that would meet another key takes one more
/// U+FFFD until it is a key of its own, so no value is lost to a merge.
pub(crate) fn json(value: Value) -> Value {
    match value {
        Value::String(string) => Value::String(owned_text(string)),
        Value::Array(items) => Value::Array(items.into_iter().map(json).collect()),
        Value::Object(entries) => Value::Object(object(entries)),
        other => other,
    }
}

fn object(entries: Map<String, Value>) -> Map<String, Value> {
    let mut kept = Map::new();
    let mut repaired = Vec::new();
    for (key, entry) in entries {
        if key.contains(NUL) {
            repaired.push((key, entry));
        } else {
            kept.insert(key, json(entry));
        }
    }
    for (key, entry) in repaired {
        let mut distinct = key.replace(NUL, &REPLACEMENT.to_string());
        while kept.contains_key(&distinct) {
            distinct.push(REPLACEMENT);
        }
        kept.insert(distinct, json(entry));
    }
    kept
}

fn owned_text(value: String) -> String {
    match text(&value) {
        Cow::Borrowed(_) => value,
        Cow::Owned(cleaned) => cleaned,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_text_without_nul_is_borrowed_as_given() {
        // Given: ordinary text, control characters included
        // When/Then: nothing is copied and nothing changes
        assert!(matches!(
            text("line\n\tnext"),
            Cow::Borrowed("line\n\tnext")
        ));
    }

    #[test]
    fn a_document_without_nul_is_kept_as_given() {
        // Given: a document holding no NUL
        let document = json!({ "a": [1, "b", { "c": null }], "d": true });
        // When/Then: it comes back equal
        assert_eq!(json(document.clone()), document);
    }

    #[test]
    fn a_key_holding_a_nul_keeps_its_identity_and_its_value() {
        // Given: two keys that differ only by a NUL
        let document = json!({ "ab": 1, "a\u{0}b": 2 });
        // When: the document is cleaned
        let cleaned = json(document);
        // Then: both entries are kept — the clean key as given, the other marked where its NUL was
        assert_eq!(cleaned, json!({ "ab": 1, "a\u{FFFD}b": 2 }));
    }

    #[test]
    fn a_repaired_key_never_lands_on_a_key_already_there() {
        // Given: a key with a NUL whose repair is the name of another key, nested in an array
        let document = json!([{ "a\u{FFFD}b": 1, "a\u{0}b": 2, "x": "y\u{0}" }]);
        // When: the document is cleaned
        let cleaned = json(document);
        // Then: three entries stay three, and the string value loses its NUL
        assert_eq!(
            cleaned,
            json!([{ "a\u{FFFD}b": 1, "a\u{FFFD}b\u{FFFD}": 2, "x": "y" }])
        );
    }
}
