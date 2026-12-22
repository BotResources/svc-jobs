use serde::{Deserialize, Serialize};

use super::storable;
use crate::error::JobsError;

const SEGMENT_MAXIMUM: usize = 64;
const TEXT_MAXIMUM: usize = 512;
const MESSAGE_MAXIMUM: usize = 8192;

fn segment(field: &'static str, value: &str) -> Result<String, JobsError> {
    if value.is_empty() {
        return Err(JobsError::BlankValue { field });
    }
    if value.len() > SEGMENT_MAXIMUM {
        return Err(JobsError::ValueTooLong {
            field,
            length: value.len(),
            maximum: SEGMENT_MAXIMUM,
        });
    }
    let head_is_alphanumeric = value
        .chars()
        .next()
        .is_some_and(|first| first.is_ascii_alphanumeric());
    let tail_is_clean = value
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || character == '_' || character == '-');
    if head_is_alphanumeric && tail_is_clean {
        Ok(value.to_owned())
    } else {
        Err(refused(field, value))
    }
}

/// The refusal names the value it refused, marked where a NUL was: a refusal is
/// kept and answered, so it holds no NUL either, and the marking shows the
/// reader what made the value a wrong key.
fn refused(field: &'static str, value: &str) -> JobsError {
    JobsError::InvalidSegment {
        field,
        value: storable::marked(value).into_owned(),
    }
}

fn lowercase_code(field: &'static str, value: &str) -> Result<String, JobsError> {
    let segment = segment(field, value)?;
    if segment.chars().all(|character| {
        character.is_ascii_lowercase() || character.is_ascii_digit() || character == '_'
    }) {
        Ok(segment)
    } else {
        Err(refused(field, value))
    }
}

/// Display text: without a NUL (see `storable`), trimmed, then bounded.
fn text(field: &'static str, value: &str, maximum: usize) -> Result<String, JobsError> {
    let storable = storable::text(value);
    let trimmed = storable.trim();
    if trimmed.is_empty() {
        return Err(JobsError::BlankValue { field });
    }
    if trimmed.len() > maximum {
        return Err(JobsError::ValueTooLong {
            field,
            length: trimmed.len(),
            maximum,
        });
    }
    Ok(trimmed.to_owned())
}

macro_rules! validated_string {
    ($name:ident, $field:literal, $constructor:expr) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl AsRef<str>) -> Result<Self, JobsError> {
                let build: fn(&'static str, &str) -> Result<String, JobsError> = $constructor;
                build($field, value.as_ref()).map(Self)
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = JobsError;

            fn try_from(value: String) -> Result<Self, JobsError> {
                Self::new(value)
            }
        }
    };
}

validated_string!(RunnerTypeKey, "runner_type", segment);
validated_string!(ProducerKey, "producer", segment);
validated_string!(InstanceKey, "instance_key", segment);
validated_string!(ReasonCode, "reason_code", lowercase_code);
validated_string!(DisplayName, "display_name", |field, value| text(
    field,
    value,
    TEXT_MAXIMUM
));
validated_string!(RunnerVersion, "runner_version", |field, value| text(
    field,
    value,
    TEXT_MAXIMUM
));
validated_string!(StepLabel, "step_label", |field, value| text(
    field,
    value,
    TEXT_MAXIMUM
));
validated_string!(LogMessage, "log_message", |field, value| text(
    field,
    value,
    MESSAGE_MAXIMUM
));

/// The free text a Requester gives with the failure it declares, passed on to
/// the owner as given, without a NUL (see `storable`). It is neither trimmed nor
/// bounded: the contract never bounded it, and it is the Requester's words.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResolutionNote(String);

impl ResolutionNote {
    pub fn new(value: impl AsRef<str>) -> Self {
        Self(storable::text(value.as_ref()).into_owned())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for ResolutionNote {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_runner_type_carrying_a_subject_separator_is_refused() {
        // Given: a runner type that would split the `jobs.trigger.{runner_type}` subject
        let candidate = "worker.python";
        // When: it is constructed
        let result = RunnerTypeKey::new(candidate);
        // Then: the key is refused before it can ever address a wrong subject
        assert_eq!(
            result,
            Err(JobsError::InvalidSegment {
                field: "runner_type",
                value: candidate.to_owned()
            })
        );
    }

    #[test]
    fn a_runner_type_carrying_a_wildcard_is_refused() {
        // Given: a NATS wildcard smuggled into a routing key
        // When/Then: both wildcard forms are refused
        assert!(RunnerTypeKey::new("worker-*").is_err());
        assert!(RunnerTypeKey::new(">").is_err());
    }

    #[test]
    fn a_reason_code_must_be_a_code_not_a_sentence() {
        // Given: a human-readable failure explanation
        // When: it is offered as a reason code
        // Then: it is refused — reasons travel as codes, never as language
        assert!(ReasonCode::new("The provider timed out").is_err());
        assert_eq!(
            ReasonCode::new("provider_timeout").unwrap().as_str(),
            "provider_timeout"
        );
    }

    #[test]
    fn a_step_label_is_display_text_and_keeps_its_words() {
        // Given: a runner-supplied progression label with surrounding whitespace
        // When: it becomes a step label
        let label = StepLabel::new("  Fetching source documents  ").unwrap();
        // Then: it is trimmed but otherwise untouched — it is content, not a key
        assert_eq!(label.as_str(), "Fetching source documents");
    }

    #[test]
    fn a_nul_inside_display_text_is_dropped_and_every_other_character_kept() {
        // Given: a runner log line copying a process's binary output, a NUL in its middle
        let copied = "segfault at 0x0\u{0}core dumped\n\tframe 1";
        // When: it becomes a log message
        let message = LogMessage::new(copied).unwrap();
        // Then: the NUL is gone — Jobs keeps no text holding one, no reader sees it — and the
        // rest is the runner's text, inner whitespace included
        assert_eq!(message.as_str(), "segfault at 0x0core dumped\n\tframe 1");
    }

    #[test]
    fn every_display_text_drops_the_nul() {
        // Given: one text holding a NUL
        let value = "Fetch\u{0}ing";
        // When/Then: each text value object keeps it without the NUL
        assert_eq!(DisplayName::new(value).unwrap().as_str(), "Fetching");
        assert_eq!(RunnerVersion::new(value).unwrap().as_str(), "Fetching");
        assert_eq!(StepLabel::new(value).unwrap().as_str(), "Fetching");
        assert_eq!(LogMessage::new(value).unwrap().as_str(), "Fetching");
    }

    #[test]
    fn a_nul_at_an_edge_does_not_shield_the_whitespace_from_the_trim() {
        // Given: whitespace hidden behind a NUL at both ends
        // When: it becomes a step label
        let label = StepLabel::new("\u{0}  Fetching  \u{0}").unwrap();
        // Then: the label is trimmed as if the NUL had never been there
        assert_eq!(label.as_str(), "Fetching");
    }

    #[test]
    fn text_made_of_nul_and_whitespace_only_is_blank() {
        // Given: nothing a reader could see
        // When/Then: it is refused as blank, like whitespace alone
        assert_eq!(
            LogMessage::new(" \u{0}\u{0} "),
            Err(JobsError::BlankValue {
                field: "log_message"
            })
        );
    }

    #[test]
    fn the_length_bound_weighs_the_text_that_is_kept() {
        // Given: a display name at its bound, plus NULs
        let kept = "a".repeat(TEXT_MAXIMUM);
        // When: it is constructed
        let name = DisplayName::new(format!("{kept}\u{0}\u{0}")).unwrap();
        // Then: the NULs weigh nothing, since they are not kept
        assert_eq!(name.as_str(), kept);
    }

    #[test]
    fn a_key_holding_a_nul_is_refused_not_cleaned() {
        // Given: a routing key with a NUL inside
        // When/Then: a key is an identity, never repaired into another one; the refusal names
        // the refused value marked where its NUL was, so the refusal can itself be kept
        assert_eq!(
            RunnerTypeKey::new("worker\u{0}a"),
            Err(JobsError::InvalidSegment {
                field: "runner_type",
                value: "worker\u{FFFD}a".to_owned()
            })
        );
    }

    #[test]
    fn every_refused_key_names_its_value_without_a_nul() {
        // Given: a value holding a NUL for each key, and a code whose NUL hides behind a capital
        // When/Then: each refusal carries the value marked, never the NUL itself
        for refusal in [
            ProducerKey::new("projects\u{0}").unwrap_err(),
            InstanceKey::new("\u{0}instance").unwrap_err(),
            ReasonCode::new("provider\u{0}timeout").unwrap_err(),
            ReasonCode::new("Provider\u{0}").unwrap_err(),
        ] {
            let JobsError::InvalidSegment { value, .. } = &refusal else {
                panic!("a malformed key is an invalid segment: {refusal:?}");
            };
            assert!(!value.contains('\u{0}'), "{refusal:?}");
            assert!(value.contains('\u{FFFD}'), "{refusal:?}");
        }
    }

    #[test]
    fn a_resolution_note_is_the_requesters_words_without_the_nul() {
        // Given: a note copying binary output, with whitespace at its edges
        let note = ResolutionNote::new("  the agent stopped\u{0} here \n");
        // When/Then: only the NUL is gone — the note is not trimmed, it is passed on as given
        assert_eq!(note.as_str(), "  the agent stopped here \n");
    }

    #[test]
    fn a_resolution_note_has_no_length_bound_and_may_be_empty() {
        // Given: a note far longer than any display text, and one that was only a NUL
        let long = "x".repeat(MESSAGE_MAXIMUM * 4);
        // When/Then: neither is refused — the contract never bounded the note
        assert_eq!(ResolutionNote::new(&long).as_str(), long);
        assert_eq!(ResolutionNote::new("\u{0}").as_str(), "");
    }

    #[test]
    fn blank_display_text_is_refused() {
        // Given: whitespace only
        // When/Then: every text value object refuses it
        assert_eq!(
            DisplayName::new("   "),
            Err(JobsError::BlankValue {
                field: "display_name"
            })
        );
    }
}
