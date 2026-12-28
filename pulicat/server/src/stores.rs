//! The stores behind a replica's log: the one backend client a process runs on, the meta store
//! that holds the chain record, and one store per loglet config, built the first time the config
//! is seen.
use crate::env::{DynStore, Injected};
use pulicat_adapters::{
    DynamoClient, DynamoStore, PostgresClient, PostgresStore, S3Endpoint, S3Store, connect_s3,
};
use pulicat_core::{
    Chain, LogletConfig, PutIfAbsentOutcome, ReadError, StoreKey, StoreRequest, StoreResponse,
    Timed, TrimError, TrimStore, WriteError, chain_create_request,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use tonic::Status;

/// One backend client. A new backend is a new variant, and the compiler then lists every
/// place to handle it.
#[derive(Clone, Debug)]
pub enum AnyStore {
    Dynamo(DynamoStore),
    Postgres(PostgresStore),
    S3(S3Store),
    /// A store the caller supplied.
    Injected(Arc<dyn DynStore>),
}

impl AnyStore {
    /// Runs `req` and wraps the result as the matching response, with the store's time.
    pub async fn execute(&self, req: StoreRequest) -> Timed<StoreResponse> {
        match self {
            Self::Dynamo(store) => pulicat_adapters::execute(store, req).await,
            Self::Postgres(store) => pulicat_adapters::execute(store, req).await,
            Self::S3(store) => pulicat_adapters::execute(store, req).await,
            Self::Injected(store) => store.execute(req).await,
        }
    }

    /// Deletes the slot keys of one loglet from `from` through `to`.
    pub async fn delete_run(&self, from: StoreKey, to: StoreKey) -> Result<(), TrimError> {
        match self {
            Self::Dynamo(store) => TrimStore::delete_run(store, from, to).await,
            Self::Postgres(store) => TrimStore::delete_run(store, from, to).await,
            Self::S3(store) => TrimStore::delete_run(store, from, to).await,
            Self::Injected(store) => store.delete_run(from, to).await,
        }
    }
}

/// The stores the replica's log talks to: the meta store, and one store per loglet config,
/// built the first time the config is seen.
#[derive(Debug)]
pub struct Stores {
    pub meta: Arc<AnyStore>,
    pub loglets: BTreeMap<LogletConfig, Arc<AnyStore>>,
    /// Builds the store for a config that is not in `loglets` yet.
    pub factory: StoreFactory,
}

/// The one backend client a process runs on.
#[derive(Clone, Debug)]
pub enum BackendClient {
    Dynamo(DynamoClient),
    Postgres(PostgresClient),
    /// S3 has one client per bucket; each is built when a loglet config first names its bucket.
    S3 {
        endpoint: S3Endpoint,
    },
    /// Stores the caller supplied.
    Injected(Injected),
}

/// Builds loglet stores that share one backend client and one virtual table.
#[derive(Clone, Debug)]
pub struct StoreFactory {
    pub client: BackendClient,
    pub virtual_table: pulicat_core::VirtualTableId,
}

impl BackendClient {
    /// The backend's name, as the configuration spells it.
    fn name(&self) -> &'static str {
        match self {
            Self::Dynamo(_) => "dynamo",
            Self::Postgres(_) => "postgres",
            Self::S3 { .. } => "s3",
            Self::Injected(_) => "injected",
        }
    }
}

/// The backend a loglet config names, as the configuration spells it.
fn loglet_backend_name(config: &LogletConfig) -> &'static str {
    match config {
        LogletConfig::Dynamo { .. } => "dynamo",
        LogletConfig::Postgres { .. } => "postgres",
        LogletConfig::S3 { .. } => "s3",
    }
}

impl StoreFactory {
    /// The store for the loglet `config` names, on the backend this process runs. The error says
    /// why there is none: `config` names another backend, or a table name or prefix the backend
    /// cannot hold, or an S3 bucket the endpoint cannot make a client for.
    pub fn build(&self, config: &LogletConfig) -> Result<AnyStore, String> {
        let virtual_table = self.virtual_table.clone();
        match (&self.client, config) {
            (BackendClient::Dynamo(client), LogletConfig::Dynamo { table }) => {
                DynamoStore::new(client.clone(), table.clone(), virtual_table)
                    .map(AnyStore::Dynamo)
                    .map_err(|e| format!("dynamo loglet table {table:?} cannot be used: {e}"))
            }
            (BackendClient::Postgres(client), LogletConfig::Postgres { table }) => {
                PostgresStore::new(client.clone(), table.clone(), virtual_table)
                    .map(AnyStore::Postgres)
                    .map_err(|e| format!("postgres loglet table {table:?} cannot be used: {e}"))
            }
            (BackendClient::S3 { endpoint }, LogletConfig::S3 { bucket, prefix }) => {
                let client = connect_s3(endpoint, bucket)
                    .map_err(|e| format!("s3 client for bucket {bucket:?} cannot be built: {e}"))?;
                S3Store::new(client, prefix.clone(), virtual_table)
                    .map(AnyStore::S3)
                    .map_err(|e| format!("s3 loglet prefix {prefix:?} cannot be used: {e}"))
            }
            (BackendClient::Injected(injected), config) => (injected.loglets)(config)
                .map(AnyStore::Injected)
                .ok_or_else(|| {
                    format!(
                        "loglet backend {} is not served by this process",
                        loglet_backend_name(config)
                    )
                }),
            (client, config) => Err(format!(
                "loglet backend {} is not served by this process, which runs {}",
                loglet_backend_name(config),
                client.name()
            )),
        }
    }

    /// Whether the loglet `config` names can be used: this process can build its store, and the
    /// store can be read. The read is a `get` of the slot of loglet 0, position 0, which no
    /// loglet uses; it finds nothing there, and fails when the table or bucket is missing or
    /// the backend cannot be reached. Nothing is written.
    pub async fn check(&self, config: &LogletConfig) -> Result<(), Status> {
        let store = self.build(config).map_err(Status::invalid_argument)?;
        let key = StoreKey::try_from(PROBE_KEY.to_vec())
            .map_err(|e| Status::internal(format!("the probe key is not a store key: {e:?}")))?;
        match store.execute(StoreRequest::Get { key }).await.value {
            StoreResponse::Get(Ok(_)) => Ok(()),
            _ => Err(Status::failed_precondition(format!(
                "the storage of the new {} loglet cannot be read (a missing bucket or table, or an \
                 unreachable backend); nothing was written",
                loglet_backend_name(config)
            ))),
        }
    }
}

/// `<loglet 0>/<position 0>`, a slot key no loglet uses: loglet ids start at 1.
const PROBE_KEY: &[u8] = b"00000000000000000000/00000000000000000000";

impl Stores {
    /// The store for `config`; `None` when this process cannot serve it: a loglet on the
    /// backend the process does not run, or with a name the backend cannot hold (under 3
    /// characters for DynamoDB, too long for PostgreSQL, a `.` or `..` segment in an S3 prefix),
    /// has no store.
    pub fn for_loglet(&mut self, config: &LogletConfig) -> Option<Arc<AnyStore>> {
        if let Some(store) = self.loglets.get(config) {
            return Some(Arc::clone(store));
        }
        let store = match self.factory.build(config) {
            Ok(store) => Arc::new(store),
            Err(reason) => {
                tracing::warn!(%reason, "loglet store cannot be built");
                return None;
            }
        };
        self.loglets.insert(config.clone(), Arc::clone(&store));
        Some(store)
    }
}

/// Creates the chain record, holding `first_loglet` as its one loglet, if it does not exist.
/// Run once before serving; when another process created it first, that record stands. Fails on a
/// store whose answers carry no time: a server there could never commit.
pub async fn bootstrap(meta: &AnyStore, first_loglet: LogletConfig) -> Result<(), Status> {
    let genesis = Chain::genesis(first_loglet);
    let create = chain_create_request(&genesis)
        .map_err(|e| Status::internal(format!("cannot encode the first chain: {e}")))?;
    let Timed { value, at } = meta.execute(create).await;
    match value {
        StoreResponse::PutIfAbsent(Ok(_)) if at.is_none() => Err(Status::failed_precondition(
            "the answers of the meta store carry no time, so this server could never commit",
        )),
        StoreResponse::PutIfAbsent(Ok(
            PutIfAbsentOutcome::Written(_) | PutIfAbsentOutcome::AlreadyExists,
        )) => Ok(()),
        StoreResponse::PutIfAbsent(Err(e)) => Err(Status::unavailable(format!(
            "cannot create the chain record: {e:?}"
        ))),
        other => Err(Status::internal(format!(
            "unexpected store answer: {other:?}"
        ))),
    }
}

/// The answer for a store call that cannot be made because no adapter exists for its backend.
pub(crate) fn backend_unavailable(req: &StoreRequest) -> Timed<StoreResponse> {
    let value = match req {
        StoreRequest::PutIfAbsent { .. } => {
            StoreResponse::PutIfAbsent(Err(WriteError::Unavailable))
        }
        StoreRequest::PutIfVersion { .. } => {
            StoreResponse::PutIfVersion(Err(WriteError::Unavailable))
        }
        StoreRequest::Get { .. } => StoreResponse::Get(Err(ReadError::Unavailable)),
        StoreRequest::ListFrom { .. } => StoreResponse::ListFrom(Err(ReadError::Unavailable)),
    };
    Timed { value, at: None }
}
