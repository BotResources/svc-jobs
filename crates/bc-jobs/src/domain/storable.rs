//! What the store can hold of a text Jobs is given.
//!
//! U+0000 is the one character PostgreSQL holds neither in a `text` value nor
//! in a `jsonb` string: a value carrying it is refused on every attempt, so it
//! must never reach the store. A runner sends it when it copies a process's
//! binary output, and nobody reading the text could see it. It is dropped where
//! display text and runner reports are built — never from a key or an
//! identity, which is refused instead of being turned into another one.

use std::borrow::Cow;

use serde_json::Value;

const NUL: char = '\u{0}';

pub(crate) fn text(value: &str) -> Cow<'_, str> {
    if value.contains(NUL) {
        Cow::Owned(value.replace(NUL, ""))
    } else {
        Cow::Borrowed(value)
    }
}

/// Every string of the document, keys included, without its NULs; numbers,
/// booleans, nulls and the shape are kept.
pub(crate) fn json(value: Value) -> Value {
    match value {
        Value::String(string) => Value::String(owned_text(string)),
        Value::Array(items) => Value::Array(items.into_iter().map(json).collect()),
        Value::Object(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(key, entry)| (owned_text(key), json(entry)))
                .collect(),
        ),
        other => other,
    }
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
}
