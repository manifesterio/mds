//! Running a core `StoreRequest` against any `CasStore`.
use pulicat_core::{CasStore, StoreRequest, StoreResponse};

/// Calls the store method that `request` names and wraps the result in the matching response.
pub async fn execute<S: CasStore>(store: &S, request: StoreRequest) -> StoreResponse {
    match request {
        StoreRequest::PutIfAbsent { key, value } => {
            StoreResponse::PutIfAbsent(store.put_if_absent(key, value).await)
        }
        StoreRequest::PutIfVersion {
            key,
            value,
            expected,
        } => StoreResponse::PutIfVersion(store.put_if_version(key, value, expected).await),
        StoreRequest::Get { key } => StoreResponse::Get(store.get(key).await),
        StoreRequest::ListFrom { from, limit } => {
            StoreResponse::ListFrom(store.list_from(from, limit).await)
        }
    }
}
