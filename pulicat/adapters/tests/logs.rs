//! A host that installs its own `tracing` subscriber receives the adapters' log events. This is
//! its own test binary because the subscriber is installed globally.
use pulicat_adapters::{PostgresEndpoint, PostgresTls, connect_postgres};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, SubscriberExt};

#[derive(Debug)]
struct Captured {
    level: Level,
    target: String,
    fields: Vec<(String, String)>,
}

#[derive(Debug, Default)]
struct Fields(Vec<(String, String)>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name().to_owned(), value.to_owned()));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let mut text = String::new();
        write!(text, "{value:?}").unwrap();
        self.0.push((field.name().to_owned(), text));
    }
}

#[derive(Debug)]
struct Recorder(Arc<Mutex<Vec<Captured>>>);

impl<S: Subscriber> Layer<S> for Recorder {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.0.lock().unwrap().push(Captured {
            level: *event.metadata().level(),
            target: event.metadata().target().to_owned(),
            fields: fields.0,
        });
    }
}

#[test]
fn host_subscriber_receives_not_built_warning() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(Recorder(Arc::clone(&events)));
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let endpoint = PostgresEndpoint {
        url: "postgres://postgres@localhost/postgres".to_owned(),
        request_timeout: Duration::from_secs(1),
        max_connections: 1,
        tls: PostgresTls::Required,
    };
    assert!(connect_postgres(&endpoint).is_err());

    let events = events.lock().unwrap();
    let found = events.iter().any(|e| {
        e.level == Level::WARN
            && e.target.starts_with("pulicat_adapters")
            && e.fields
                .iter()
                .any(|(k, v)| k == "what" && v == "TLS connections to PostgreSQL")
    });
    assert!(found, "no matching warning in {events:?}");
}
