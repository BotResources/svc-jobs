use std::collections::BTreeMap;

use super::*;
use crate::domain::context::JobContext;

fn entries(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn create(command: CreateJob, parent: Option<&Job>) -> Result<CreateOutcome, JobsError> {
    create_job(
        command,
        None,
        parent,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
}

fn parent_with(pairs: &[(&str, &str)]) -> Job {
    let context = JobContext::merged(&JobContext::empty(), Some(&entries(pairs))).unwrap();
    JobBuilder::new()
        .with_run(RunBuilder::new(1).build())
        .with_context(context)
        .build()
}

#[test]
fn a_first_job_holds_the_context_its_creation_gives_and_an_empty_one_without() {
    let given = CreateJob {
        context: Some(entries(&[("tenant_id", "t-1")])),
        ..command()
    };
    let fact = queued(create(given, None).unwrap());
    assert_eq!(fact.context.entries(), &entries(&[("tenant_id", "t-1")]));
    assert!(queued(create(command(), None).unwrap()).context.is_empty());
}

#[test]
fn a_child_without_a_context_starts_with_the_context_of_its_parent() {
    let parent = parent_with(&[("tenant_id", "t-1")]);
    let child = CreateJob {
        parent_job_id: Some(parent.id()),
        passport: None,
        ..command()
    };
    let fact = queued(create(child, Some(&parent)).unwrap());
    assert_eq!(fact.context, *parent.context());
}

#[test]
fn a_child_adds_keys_to_the_context_of_its_parent() {
    let parent = parent_with(&[("tenant_id", "t-1")]);
    let child = CreateJob {
        parent_job_id: Some(parent.id()),
        passport: None,
        context: Some(entries(&[("case_id", "c-9"), ("tenant_id", "t-1")])),
        ..command()
    };
    let fact = queued(create(child, Some(&parent)).unwrap());
    assert_eq!(
        fact.context.entries(),
        &entries(&[("tenant_id", "t-1"), ("case_id", "c-9")])
    );
}

#[test]
fn a_child_giving_another_value_to_a_key_of_its_parent_is_refused_context_conflict() {
    let parent = parent_with(&[("tenant_id", "t-1")]);
    let child = CreateJob {
        parent_job_id: Some(parent.id()),
        passport: None,
        context: Some(entries(&[("tenant_id", "t-2")])),
        ..command()
    };
    let refused = create(child, Some(&parent)).unwrap_err();
    assert_eq!(refused.code(), "context_conflict");
}

#[test]
fn a_repeat_with_another_value_or_a_new_key_is_a_conflict_and_one_with_held_keys_is_absorbed() {
    let stored = JobContext::merged(
        &JobContext::empty(),
        Some(&entries(&[("tenant_id", "t-1")])),
    )
    .unwrap();
    let existing = JobBuilder::new().with_context(stored).build();
    let repeat = |pairs: Option<&[(&str, &str)]>| CreateJob {
        id: existing.id(),
        context: pairs.map(entries),
        ..command()
    };
    let held = repeat(Some(&[("tenant_id", "t-1")]));
    let silent = repeat(None);
    let other = repeat(Some(&[("tenant_id", "t-2")]));
    let added = repeat(Some(&[("case_id", "c-9")]));
    assert!(held.is_the_same_declaration_as(&existing));
    assert!(silent.is_the_same_declaration_as(&existing));
    assert!(!other.is_the_same_declaration_as(&existing));
    assert!(!added.is_the_same_declaration_as(&existing));
}
