//! Running a core `StoreRequest` against any `CasStore`.
use pulicat_core::{CasStore, StoreRequest, StoreResponse};

/// Calls the store method that `request` names and wraps the result in the matching response.
pub async fn execute<S: CasStore>(_store: &S, _request: StoreRequest) -> StoreResponse {
    todo!()
}
