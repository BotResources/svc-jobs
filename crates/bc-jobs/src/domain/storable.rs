//! What Jobs keeps of a text it is given: never U+0000.
//!
//! A NUL is not text. A runner or a producer sends one when it copies a
//! process's binary output, nobody reading the text can see it, and no text
//! Jobs keeps — a log line, a label, a note, a runner's report — ever holds it.
//! It is dropped from display text and from the values of a report; a key of a
//! report keeps its identity instead, its NUL turned into U+FFFD so that two
//! keys stay two keys. A routing key or an identity is never repaired: it is
//! refused (see `keys`), and the refusal names the value it refused in the
//! same marked form, so that the refusal itself can be kept and answered.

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

/// The value with every NUL turned into U+FFFD: where a NUL was stays visible.
/// For what must keep its identity (a key of a report) or show what was
/// refused (a refused routing key), where dropping the NUL would give another,
/// valid-looking value.
pub(crate) fn marked(value: &str) -> Cow<'_, str> {
    if value.contains(NUL) {
        Cow::Owned(value.replace(NUL, REPLACEMENT.encode_utf8(&mut [0; 4])))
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
        let mut distinct = marked(&key).into_owned();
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
    fn a_marked_value_shows_where_each_nul_was() {
        // Given: a value with a NUL inside and one at its end, and a value without one
        // When/Then: each NUL becomes U+FFFD in place; a value without one is borrowed as given
        assert_eq!(marked("nul\u{0}type\u{0}"), "nul\u{FFFD}type\u{FFFD}");
        assert!(matches!(marked("worker-a"), Cow::Borrowed("worker-a")));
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
