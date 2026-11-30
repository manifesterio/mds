//! A check that a store behaves as the `CasStore` contract requires.
use pulicat_core::CasStore;

/// A way in which a store broke the `CasStore` contract.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContractViolation {
    pub what: String,
}

/// Runs the contract checks against `store`. It will run the same checks against every backend
/// and the in-memory fake, so that all of them are held to one definition of the contract.
pub async fn check_store_contract<S: CasStore>(_store: &S) -> Result<(), ContractViolation> {
    unimplemented!("the shared contract checks for stores, run against every backend")
}
