use br_core_integration::{Actor, IntegrationCommand, ServiceAccountId, UserId};
use serde_json::{Value, json};
use uuid::Uuid;

use super::producer::{JobDeclaration, Producer};
use super::wire;

pub fn person() -> Actor {
    Actor::Human(UserId::from(Uuid::now_v7()))
}

pub fn service_account() -> Actor {
    Actor::Service(ServiceAccountId::from(Uuid::now_v7()))
}

pub async fn send(
    producer: &Producer<'_>,
    actor: Actor,
    version: u8,
    verb: &str,
    payload: Value,
) -> IntegrationCommand<Value> {
    let mut command = wire::command_envelope_at(
        Uuid::now_v7(),
        verb,
        version,
        Uuid::now_v7(),
        actor.id(),
        payload,
    );
    command.metadata.actor = actor;
    producer.send_at(verb, version, &command).await;
    command
}

pub async fn create(producer: &Producer<'_>, actor: Actor, payload: Value) {
    send(
        producer,
        actor,
        wire::CONTRACT_V3,
        wire::VERB_CREATE,
        payload,
    )
    .await;
}

pub async fn declare(producer: &Producer<'_>, actor: Actor, runner_type: &str) -> Uuid {
    let declaration = JobDeclaration::new(runner_type);
    create(producer, actor, declaration.payload(&producer.bc)).await;
    declaration.job_id
}

pub async fn resolve(producer: &Producer<'_>, actor: Actor, version: u8, verb: &str, job: Uuid) {
    send(
        producer,
        actor,
        version,
        verb,
        json!({ "job_id": job.to_string() }),
    )
    .await;
}
