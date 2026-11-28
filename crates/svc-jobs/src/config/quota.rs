use bc_jobs::domain::quota::{QuotaEnforcement, QuotaMode};

use super::env::parse;
use crate::error::ServiceError;

const ENABLED_KEY: &str = "JOBS_QUOTA_ENABLED";
const ENFORCEMENT_KEY: &str = "JOBS_QUOTA_ENFORCEMENT";

pub(super) fn quota_from_environment() -> Result<QuotaEnforcement, ServiceError> {
    quota_from(
        std::env::var(ENABLED_KEY).ok().as_deref(),
        std::env::var(ENFORCEMENT_KEY).ok().as_deref(),
    )
}

/// Quota enforcement as the deployment declares it. A mode outside the three
/// is refused whether quota is on or off: the mode is published either way.
pub(super) fn quota_from(
    enabled: Option<&str>,
    enforcement: Option<&str>,
) -> Result<QuotaEnforcement, ServiceError> {
    let enabled: bool = parse(ENABLED_KEY, enabled.filter(|raw| !raw.is_empty()), false)?;
    let mode = match enforcement.filter(|raw| !raw.is_empty()) {
        None => QuotaMode::DEFAULT,
        Some(raw) => QuotaMode::from_setting(raw).map_err(|_| ServiceError::Configuration {
            key: ENFORCEMENT_KEY,
            value: raw.to_owned(),
        })?,
    };
    Ok(if enabled {
        QuotaEnforcement::on(mode)
    } else {
        QuotaEnforcement::off(mode)
    })
}

#[cfg(test)]
mod tests;
