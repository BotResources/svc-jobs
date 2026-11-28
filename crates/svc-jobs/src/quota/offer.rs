//! The `jobs.quota_enforcement` offer: whether quota enforcement is on and its
//! mode, so the quota service and the users learn what happens at 100%.
//! Written once, at start.

use bc_jobs::domain::quota::{QuotaEnforcement, QuotaMode};
use br_util_nats_fabric::{Fabric, KvKey, PublishedLanguagePublisher};
use contract_jobs::quota::{
    QUOTA_ENFORCEMENT_KEY, QuotaEnforcement as Published, QuotaEnforcementMode,
};
use contract_jobs::runner::WIRE_VERSION;

use crate::error::ServiceError;

pub async fn publish(fabric: &Fabric, enforcement: QuotaEnforcement) -> Result<(), ServiceError> {
    let publisher = PublishedLanguagePublisher::<Published>::open(fabric).await?;
    let key = KvKey::new(QUOTA_ENFORCEMENT_KEY)
        .map_err(|error| ServiceError::Infra(error.to_string()))?;
    publisher.put(&key, &entry(enforcement)).await?;
    Ok(())
}

pub fn entry(enforcement: QuotaEnforcement) -> Published {
    Published {
        version: WIRE_VERSION,
        enabled: enforcement.is_enabled(),
        mode: match enforcement.mode() {
            QuotaMode::StopNewTopJobs => QuotaEnforcementMode::StopNewTopJobs,
            QuotaMode::StopNewJobs => QuotaEnforcementMode::StopNewJobs,
            QuotaMode::StopAndCancel => QuotaEnforcementMode::StopAndCancel,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_entry_says_whether_quota_is_on_and_names_the_published_mode() {
        for mode in QuotaMode::ALL {
            let on = serde_json::to_value(entry(QuotaEnforcement::on(mode))).unwrap();
            assert_eq!(
                on,
                serde_json::json!({ "version": 1, "enabled": true, "mode": mode.as_str() })
            );
            let off = serde_json::to_value(entry(QuotaEnforcement::off(mode))).unwrap();
            assert_eq!(off["enabled"], serde_json::json!(false));
            assert_eq!(off["mode"], serde_json::json!(mode.as_str()));
        }
    }
}
