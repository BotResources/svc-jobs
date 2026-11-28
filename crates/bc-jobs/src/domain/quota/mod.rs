//! Quota enforcement: Jobs refuses, and may cancel, the work of a user that
//! the quota service of the deployment has blocked. The blocked users bucket
//! says who is blocked and until when ([`QuotaStanding`]); the deployment's
//! settings say what a block stops ([`QuotaEnforcement`]). One decision,
//! [`QuotaEnforcement::refused_places`], serves the creation of a Job, a
//! restart, a manual retry, the restart a mail would wake, the affordances
//! that show those gestures, and the cancel of the running work.

mod by_user;
mod cancel;
mod decision;
mod enforcement;
mod standing;

pub use by_user::RefusalsByUser;
pub use cancel::{QUOTA_CANCEL_REASON, StopCause};
pub use decision::{RefusedPlaces, TreePlace};
pub use enforcement::{QuotaEnforcement, QuotaMode};
pub use standing::QuotaStanding;

#[cfg(test)]
mod tests;
