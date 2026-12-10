//! The context of a Job: a small map of texts given by whoever asks for the
//! Job, ids only. A child starts with the context of its parent; its creator
//! may add keys, never change or remove one. Jobs cannot tell an id from a
//! text: the rule of ids only binds the creators, and nothing here checks it.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::JobsError;

pub const CONTEXT_KEY_MAX_LEN: usize = 64;
pub const CONTEXT_VALUE_MAX_CHARS: usize = 256;
pub const CONTEXT_MAX_KEYS: usize = 32;
pub const CONTEXT_MAX_BYTES: usize = 4096;

/// Which rule a context breaks, named in the refusal without the offending
/// key or value: a context holds ids, but a refused one may hold anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextRule {
    Key,
    Value,
}

impl ContextRule {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Value => "value",
        }
    }
}

/// A context every key and value of which keeps the rules, within the limits.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobContext(BTreeMap<String, String>);

impl JobContext {
    pub fn empty() -> Self {
        Self::default()
    }

    /// The context a creation gives a Job below `parent` (the context of its
    /// parent, empty for a first Job) when it adds `additions`.
    pub fn merged(
        parent: &JobContext,
        additions: Option<&BTreeMap<String, String>>,
    ) -> Result<Self, JobsError> {
        let mut merged = parent.0.clone();
        for (key, value) in additions.into_iter().flatten() {
            guard_key(key)?;
            guard_value(value)?;
            match parent.0.get(key) {
                Some(kept) if kept == value => {}
                Some(_) => {
                    return Err(JobsError::ContextConflict { key: key.clone() });
                }
                None => {
                    merged.insert(key.clone(), value.clone());
                }
            }
        }
        let context = Self(merged);
        context.guard_within_limits()?;
        Ok(context)
    }

    /// A context read back from the store: trusted, as it was admitted.
    pub fn stored(entries: BTreeMap<String, String>) -> Self {
        Self(entries)
    }

    pub fn entries(&self) -> &BTreeMap<String, String> {
        &self.0
    }

    pub fn into_entries(self) -> BTreeMap<String, String> {
        self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether every key a repeated creation gives is held with the same value.
    pub fn holds(&self, additions: &BTreeMap<String, String>) -> bool {
        additions
            .iter()
            .all(|(key, value)| self.0.get(key) == Some(value))
    }

    fn bytes(&self) -> usize {
        self.0
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum()
    }

    fn guard_within_limits(&self) -> Result<(), JobsError> {
        let keys = self.0.len();
        let bytes = self.bytes();
        if keys > CONTEXT_MAX_KEYS || bytes > CONTEXT_MAX_BYTES {
            return Err(JobsError::ContextTooLarge {
                keys,
                bytes,
                max_keys: CONTEXT_MAX_KEYS,
                max_bytes: CONTEXT_MAX_BYTES,
            });
        }
        Ok(())
    }
}

fn guard_key(key: &str) -> Result<(), JobsError> {
    let mut chars = key.chars();
    let starts_well = chars.next().is_some_and(|first| first.is_ascii_lowercase());
    let rest_well = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if starts_well && rest_well && key.len() <= CONTEXT_KEY_MAX_LEN {
        Ok(())
    } else {
        Err(JobsError::InvalidContext {
            rule: ContextRule::Key,
        })
    }
}

fn guard_value(value: &str) -> Result<(), JobsError> {
    let chars = value.chars().count();
    if (1..=CONTEXT_VALUE_MAX_CHARS).contains(&chars) && !value.chars().any(char::is_control) {
        Ok(())
    } else {
        Err(JobsError::InvalidContext {
            rule: ContextRule::Value,
        })
    }
}

#[cfg(test)]
mod tests;
