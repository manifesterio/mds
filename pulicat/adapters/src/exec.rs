//! Running a core `StoreRequest` against any `CasStore`.
use pulicat_core::{CasStore, StoreRequest, StoreResponse, Timed};

/// Calls the store method that `request` names and wraps the result in the matching response.
pub async fn execute<S: CasStore>(store: &S, request: StoreRequest) -> Timed<StoreResponse> {
    match request {
        StoreRequest::PutIfAbsent { key, value } => store
            .put_if_absent(key, value)
            .await
            .map(StoreResponse::PutIfAbsent),
        StoreRequest::PutIfVersion {
            key,
            value,
            expected,
        } => store
            .put_if_version(key, value, expected)
            .await
            .map(StoreResponse::PutIfVersion),
        StoreRequest::Get { key } => store.get(key).await.map(StoreResponse::Get),
        StoreRequest::ListFrom { from, limit } => store
            .list_from(from, limit)
            .await
            .map(StoreResponse::ListFrom),
    }
}
