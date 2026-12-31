//! `mds-inspect`: reads what MDS keeps in its metadata store, for debugging. It is not shipped
//! with MDS and changes nothing it reads.
//!
//! - `scan` lists the keys of a virtual table through a running pulicat server, as the broker
//!   sees them, with each value decoded by its record type (see [`records`]).
//! - `chain` and `log` read the store underneath, `DynamoDB`: the chain record, which says what
//!   loglets make up the log, and the log entries in them, each transaction's ops with the
//!   broker's records decoded.
//!
//! Credentials for `DynamoDB` come from the standard AWS chain, such as `AWS_ACCESS_KEY_ID` and
//! `AWS_SECRET_ACCESS_KEY`.
mod records;

use pulicat_adapters::{DynamoEndpoint, DynamoStore, connect};
use pulicat_core::{
    CasStore, Chain, ListLimit, LogPos, LogletConfig, LogletId, LogletLayout, TableName,
    VirtualTableId, chain_key, decode_chain, decode_entry,
};
use pulicat_proto::v1 as pb;
use serde_json::Value;
use std::num::NonZeroU32;
use std::process::ExitCode;
use std::time::Duration;
use tonic::transport::Endpoint;

const USAGE: &str = "usage: mds-inspect <command>
commands:
  scan <host:port> [prefix] [--limit N]
        the keys of the virtual table served at host:port (for example localhost:50051), read
        linearizably, with each value decoded; at most N keys (default 1000)
  chain --dynamo <url> --vt <virtual table> --table <meta table> [--region R]
        the chain record: the loglets that make up the log, the snapshot and the garbage
  log --dynamo <url> --vt <virtual table> --table <meta table> [--last N] [--region R]
        the last N log entries (default 20), oldest first, one line of JSON each, with the
        broker's records decoded
";

/// Keys asked for in one Scan page, the most the server allows.
const SCAN_PAGE: u32 = 1000;

/// Log positions asked for in one listing.
const LOG_PAGE: NonZeroU32 = NonZeroU32::new(100).unwrap();

/// The arguments after the command: plain values, and `--name value` options.
struct Args {
    plain: Vec<String>,
    options: Vec<(String, String)>,
}

impl Args {
    fn parse(args: &[String]) -> Result<Self, String> {
        let (mut plain, mut options) = (Vec::new(), Vec::new());
        let mut rest = args.iter();
        while let Some(arg) = rest.next() {
            if let Some(name) = arg.strip_prefix("--") {
                let value = rest
                    .next()
                    .ok_or_else(|| format!("--{name} needs a value"))?;
                options.push((name.to_owned(), value.clone()));
            } else {
                plain.push(arg.clone());
            }
        }
        Ok(Self { plain, options })
    }

    fn option(&self, name: &str) -> Option<&str> {
        self.options
            .iter()
            .rev()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    fn required(&self, name: &str) -> Result<&str, String> {
        self.option(name)
            .ok_or_else(|| format!("--{name} is required"))
    }

    fn number(&self, name: &str, default: usize) -> Result<usize, String> {
        self.option(name).map_or(Ok(default), |v| {
            v.parse().map_err(|_| format!("--{name} {v}: not a number"))
        })
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some((command, rest)) = args.split_first() else {
        eprint!("{USAGE}");
        return ExitCode::from(2);
    };
    let parsed = match Args::parse(rest) {
        Ok(parsed) => parsed,
        Err(e) => {
            eprintln!("mds-inspect: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let result = match command.as_str() {
        "scan" => scan(&parsed).await,
        "chain" => chain(&parsed).await,
        "log" => log(&parsed).await,
        _ => {
            eprint!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mds-inspect {command}: {e}");
            ExitCode::from(1)
        }
    }
}

async fn scan(args: &Args) -> Result<(), String> {
    let addr = args.plain.first().ok_or("scan needs <host:port>")?;
    let prefix = args.plain.get(1).map_or(&[][..], |p| p.as_bytes());
    let most = args.number("limit", 1000)?;
    let url = if addr.contains("://") {
        addr.clone()
    } else {
        format!("http://{addr}")
    };
    let channel = Endpoint::from_shared(url)
        .map_err(|e| format!("{addr}: {e}"))?
        .connect()
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    let mut client = pb::kv_client::KvClient::new(channel);
    let (mut after, mut shown) = (None, 0);
    loop {
        let linearizable = pb::read_consistency::Level::Linearizable(pb::Linearizable {});
        let request = pb::ScanRequest {
            prefix: prefix.to_vec(),
            start: after.take().map(pb::scan_request::Start::After),
            limit: SCAN_PAGE,
            consistency: Some(pb::ReadConsistency {
                level: Some(linearizable),
            }),
        };
        let page = client
            .scan(request)
            .await
            .map_err(|e| format!("{addr}: {}", e.message()))?
            .into_inner();
        if shown == 0 {
            println!("# read at log position {}", page.at);
        }
        for item in &page.items {
            if shown == most {
                println!("# more keys follow (--limit {most})");
                return Ok(());
            }
            let (what, value) = records::describe(&item.key, &item.value);
            let version = item
                .version
                .as_ref()
                .map_or_else(String::new, |v| format!("v{}.{}", v.pos, v.idx));
            let key = records::raw(&item.key);
            println!("{key:<40} {version:<9} {what:<24} {value}");
            shown += 1;
        }
        let Some(cursor) = page.cursor else {
            return Ok(());
        };
        after = Some(cursor);
    }
}

/// A `DynamoDB` table of one virtual table, from the `--dynamo`, `--vt` and `--region` options.
struct Dynamo {
    client: pulicat_adapters::DynamoClient,
    virtual_table: VirtualTableId,
}

impl Dynamo {
    async fn open(args: &Args) -> Result<Self, String> {
        let endpoint = DynamoEndpoint {
            endpoint_url: Some(args.required("dynamo")?.to_owned()),
            region: args.option("region").unwrap_or("us-east-1").to_owned(),
            request_timeout: Duration::from_secs(10),
            static_credentials: None,
        };
        let vt = args.required("vt")?;
        let virtual_table =
            VirtualTableId::try_from(vt.to_owned()).map_err(|e| format!("--vt {vt}: {e}"))?;
        Ok(Self {
            client: connect(&endpoint).await,
            virtual_table,
        })
    }

    fn store(&self, table: &str) -> Result<DynamoStore, String> {
        let name = TableName::try_from(table.to_owned()).map_err(|e| format!("{table}: {e}"))?;
        DynamoStore::new(self.client.clone(), name, self.virtual_table.clone())
            .map_err(|_| format!("{table}: too short for a DynamoDB table name"))
    }

    async fn chain(&self, meta_table: &str) -> Result<Chain, String> {
        let stored = self
            .store(meta_table)?
            .get(chain_key())
            .await
            .value
            .map_err(|e| format!("reading the chain from {meta_table}: {e:?}"))?
            .ok_or_else(|| format!("{meta_table} holds no chain for this virtual table"))?;
        decode_chain(stored.value().as_bytes())
            .map_err(|e| format!("the chain in {meta_table} does not decode: {e:?}"))
    }
}

async fn chain(args: &Args) -> Result<(), String> {
    let dynamo = Dynamo::open(args).await?;
    let chain = dynamo.chain(args.required("table")?).await?;
    let json = pulicat_decode::chain_json(&chain);
    println!(
        "{}",
        serde_json::to_string_pretty(&json).map_err(|e| e.to_string())?
    );
    Ok(())
}

/// One loglet of the chain: where it is, its first position and, once sealed, its seal's.
struct Segment {
    loglet: LogletId,
    config: LogletConfig,
    start: LogPos,
    end: Option<LogPos>,
}

fn segments(chain: &Chain) -> Vec<Segment> {
    let sealed = chain.sealed().iter().map(|s| Segment {
        loglet: s.loglet(),
        config: s.config().clone(),
        start: s.start(),
        end: Some(s.end()),
    });
    let tail = chain.tail();
    let open = Segment {
        loglet: tail.loglet(),
        config: tail.config().clone(),
        start: tail.start(),
        end: None,
    };
    sealed.chain(std::iter::once(open)).collect()
}

async fn log(args: &Args) -> Result<(), String> {
    let dynamo = Dynamo::open(args).await?;
    let last = args.number("last", 20)?;
    let chain = dynamo.chain(args.required("table")?).await?;
    let mut lines = Vec::new();
    for segment in segments(&chain) {
        let LogletConfig::Dynamo { table } = &segment.config else {
            lines.push(format!(
                "# loglet {} is not on DynamoDB: not read",
                segment.loglet.get()
            ));
            continue;
        };
        let store = dynamo.store(table.as_str())?;
        let layout = LogletLayout::new(segment.loglet, segment.start);
        let mut next = Some(segment.start);
        while let Some(from) = next.take() {
            let page = store
                .list_from(layout.slot_key(from), ListLimit::new(LOG_PAGE))
                .await
                .value
                .map_err(|e| format!("reading {}: {e:?}", table.as_str()))?;
            for item in page.items() {
                // Past the loglet's keys, or past its seal: the segment is read.
                let Some(pos) = layout.pos_of(item.key()) else {
                    next = None;
                    break;
                };
                if segment.end.is_some_and(|end| pos > end) {
                    next = None;
                    break;
                }
                lines.push(entry_line(segment.loglet, pos, item.value().as_bytes()));
                next = pos.next();
            }
            if page.exhausted() {
                next = None;
            }
        }
    }
    let skip = lines.len().saturating_sub(last);
    if skip > 0 {
        println!(
            "# {} entries, the last {last} shown (--last N for more)",
            lines.len()
        );
    }
    for line in &lines[skip..] {
        println!("{line}");
    }
    Ok(())
}

/// One log entry as a line: its loglet and position, then the entry as JSON with every op's
/// value decoded by the broker's record type.
fn entry_line(loglet: LogletId, pos: LogPos, bytes: &[u8]) -> String {
    let json = match decode_entry(bytes) {
        Ok(entry) => {
            let mut json = pulicat_decode::entry_json(&entry);
            decode_values(&mut json);
            json.to_string()
        }
        Err(e) => format!("{{\"error\":\"does not decode: {e:?}\"}}"),
    };
    format!("loglet {} pos {}  {json}", loglet.get(), pos.get())
}

/// Replaces the `value` of every op, and of every `put_if` of an append, by the record it holds.
fn decode_values(entry: &mut Value) {
    let Some(txns) = entry
        .pointer_mut("/data/txns")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    for op in txns
        .iter_mut()
        .filter_map(|t| t.get_mut("ops")?.as_array_mut())
        .flatten()
    {
        decode_value(op);
        if let Some(items) = op.get_mut("put_if").and_then(Value::as_array_mut) {
            items.iter_mut().for_each(decode_value);
        }
    }
}

fn decode_value(op: &mut Value) {
    let (Some(mut key), Some(value)) = (
        op.get("key").and_then(bytes),
        op.get("value").and_then(bytes),
    ) else {
        return;
    };
    // An append stores its value under `{key}/{counter}`, 20 digits, as the file records `i/…`.
    if op.get("kind").and_then(Value::as_str) == Some("append") {
        key.extend_from_slice(b"/00000000000000000001");
    }
    let (what, shown) = records::describe(&key, &value);
    op["record"] = Value::from(what);
    op["value"] = Value::from(shown);
}

/// The bytes of a string or of `{"hex":…}`, as `pulicat_decode::bytes_json` writes them.
fn bytes(value: &Value) -> Option<Vec<u8>> {
    match value {
        Value::String(text) => Some(text.as_bytes().to_vec()),
        Value::Object(hex) => pulicat_decode::parse_hex(hex.get("hex")?.as_str()?).ok(),
        _ => None,
    }
}
