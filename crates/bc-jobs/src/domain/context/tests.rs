use std::collections::BTreeMap;

use super::*;

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn parent(pairs: &[(&str, &str)]) -> JobContext {
    JobContext::merged(&JobContext::empty(), Some(&map(pairs))).unwrap()
}

#[test]
fn a_first_job_without_a_context_has_an_empty_one() {
    let context = JobContext::merged(&JobContext::empty(), None).unwrap();
    assert!(context.is_empty());
}

#[test]
fn a_child_without_additions_starts_with_the_context_of_its_parent() {
    let parent = parent(&[("tenant_id", "t-1")]);
    assert_eq!(JobContext::merged(&parent, None).unwrap(), parent);
}

#[test]
fn a_creator_adds_keys_and_keeps_those_of_the_parent() {
    let parent = parent(&[("tenant_id", "t-1")]);
    let child = JobContext::merged(&parent, Some(&map(&[("case_id", "c-9")]))).unwrap();
    assert_eq!(
        child.entries(),
        &map(&[("tenant_id", "t-1"), ("case_id", "c-9")])
    );
}

#[test]
fn a_key_of_the_parent_given_again_is_accepted_with_the_same_value_and_refused_with_another() {
    let parent = parent(&[("tenant_id", "t-1")]);
    assert_eq!(
        JobContext::merged(&parent, Some(&map(&[("tenant_id", "t-1")]))).unwrap(),
        parent
    );
    let refused = JobContext::merged(&parent, Some(&map(&[("tenant_id", "t-2")])));
    assert_eq!(
        refused.unwrap_err().code(),
        "context_conflict",
        "another value for a key of the parent"
    );
}

#[test]
fn a_key_out_of_the_grammar_is_refused_invalid_context() {
    let long = format!("k{}", "a".repeat(CONTEXT_KEY_MAX_LEN));
    for key in [
        "",
        "Tenant",
        "1tenant",
        "_tenant",
        "tenant-id",
        "tenant.id",
        long.as_str(),
    ] {
        let refused = JobContext::merged(&JobContext::empty(), Some(&map(&[(key, "v")])));
        assert_eq!(
            refused.unwrap_err().code(),
            "invalid_context",
            "key {key:?}"
        );
    }
    let longest = "k".repeat(CONTEXT_KEY_MAX_LEN);
    assert!(JobContext::merged(&JobContext::empty(), Some(&map(&[(&longest, "v")]))).is_ok());
}

#[test]
fn an_empty_too_long_or_control_value_is_refused_invalid_context() {
    let long = "é".repeat(CONTEXT_VALUE_MAX_CHARS + 1);
    for value in ["", "a\nb", "a\tb", "\u{7f}", long.as_str()] {
        let refused = JobContext::merged(&JobContext::empty(), Some(&map(&[("k", value)])));
        assert_eq!(refused.unwrap_err().code(), "invalid_context");
    }
    let longest = "é".repeat(CONTEXT_VALUE_MAX_CHARS);
    assert!(JobContext::merged(&JobContext::empty(), Some(&map(&[("k", &longest)]))).is_ok());
}

#[test]
fn thirty_two_keys_are_accepted_and_a_thirty_third_counting_the_parent_is_too_large() {
    let keys: Vec<String> = (0..CONTEXT_MAX_KEYS).map(|n| format!("k{n}")).collect();
    let full: BTreeMap<String, String> = keys.iter().map(|k| (k.clone(), "v".into())).collect();
    let parent = JobContext::merged(&JobContext::empty(), Some(&full)).unwrap();
    let refused = JobContext::merged(&parent, Some(&map(&[("one_more", "v")])));
    assert_eq!(refused.unwrap_err().code(), "context_too_large");
}

#[test]
fn four_kibibytes_are_accepted_and_one_byte_more_is_too_large() {
    // 16 keys of 2 bytes ("a0".."p0") with values of 254 bytes: 16 * 256 = 4096.
    let exact: BTreeMap<String, String> = (b'a'..=b'p')
        .map(|c| (format!("{}0", c as char), "v".repeat(254)))
        .collect();
    let parent = JobContext::merged(&JobContext::empty(), Some(&exact)).unwrap();
    let refused = JobContext::merged(&parent, Some(&map(&[("z", "v")])));
    assert_eq!(refused.unwrap_err().code(), "context_too_large");
}

#[test]
fn a_repeat_holds_when_every_key_it_gives_is_held_with_the_same_value() {
    let stored = parent(&[("tenant_id", "t-1"), ("case_id", "c-9")]);
    assert!(stored.holds(&map(&[("case_id", "c-9")])));
    assert!(!stored.holds(&map(&[("case_id", "c-8")])));
    assert!(!stored.holds(&map(&[("other_id", "o-1")])));
}
