use std::collections::BTreeMap;

/// The context of a Job: a small map of texts that whoever asks for the Job
/// gives, ids only. A child Job starts with the context of its parent; its
/// creator may add keys and never change or remove one. The rules below are
/// those Jobs applies to the context once merged; this library does not check
/// them.
pub type Context = BTreeMap<String, String>;

/// A key starts with a lowercase letter and has at most this many lowercase
/// letters, digits and underscores.
pub const CONTEXT_KEY_MAX_LEN: usize = 64;

/// A value has 1 to this many characters and no control character.
pub const CONTEXT_VALUE_MAX_CHARS: usize = 256;

/// The most keys a context holds, the keys of the parent included.
pub const CONTEXT_MAX_KEYS: usize = 32;

/// The most bytes (UTF-8) of keys and values a context holds in all, the keys
/// of the parent included.
pub const CONTEXT_MAX_BYTES: usize = 4096;
