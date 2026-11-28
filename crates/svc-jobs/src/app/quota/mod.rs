//! Quota enforcement in the use cases. The [`QuotaGate`] reads a user's entry
//! of the blocked users bucket through the `QuotaRegister` port, once per use
//! case, and hands the domain the fact it decides on (`RefusedPlaces`):
//! every decision that creates a Job, or shows that gesture, weighs it there.
//! Two use cases react to the entries themselves: the cancel of a blocked
//! user's work in `STOP_AND_CANCEL`, and the affordance changes a block, its
//! deletion or its end make on the user's FAILED Jobs.
//!
//! Quota off, the gate reads nothing and every fact it gives refuses nothing.

pub mod affordances;
pub mod cancel_blocked;
pub mod gate;

pub use gate::QuotaGate;
