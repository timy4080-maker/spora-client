use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;
use spora_cli::{
    http::{HttpTransport, serve, validate_endpoint},
    lab::*,
};
use spora_core::{
    relay::{LocalRelay, Relay, RelayConfig},
    *,
};
use spora_synthetic::SyntheticProvider;
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
};

#[derive(Parser)]
#[command(
    version,
    about = "Spora L0 — SYNTHETIC TEST DATA ONLY. Not encrypted messaging."
)]
struct Args {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Init {
        #[arg(long)]
        profile: PathBuf,
        #[arg(long)]
        label: String,
        #[arg(long)]
        owner: Option<String>,
        #[arg(long)]
        test_only: bool,
    },
    RelayInit {
        #[arg(long)]
        directory: PathBuf,
    },
    RelayServe {
        #[arg(long)]
        directory: PathBuf,
        #[arg(long, default_value = "127.0.0.1:7780")]
        listen: SocketAddr,
    },
    RelayStatus {
        #[arg(long)]
        directory: PathBuf,
    },
    Pair {
        #[arg(long)]
        sender: PathBuf,
        #[arg(long, required = true)]
        recipient: Vec<PathBuf>,
        #[arg(long)]
        sync: Vec<PathBuf>,
        #[arg(long)]
        relay_config: PathBuf,
        #[arg(long, default_value = "http://127.0.0.1:7780")]
        endpoint: String,
        #[arg(long)]
        conversation: Option<String>,
    },
    Send {
        #[arg(long)]
        profile: PathBuf,
        #[arg(long)]
        conversation: String,
        #[arg(long)]
        text: String,
        #[arg(long)]
        request_id: Option<String>,
        #[arg(long)]
        expires_at_ms: Option<i64>,
        #[arg(long)]
        now_ms: Option<i64>,
        #[arg(long)]
        crash_at: Option<String>,
    },
    Step {
        #[arg(long)]
        profile: PathBuf,
        #[arg(value_enum)]
        worker: Worker,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        now_ms: Option<i64>,
        #[arg(long)]
        relay_db: Option<PathBuf>,
        #[arg(long)]
        crash_at: Option<String>,
    },
    Status {
        #[arg(long)]
        profile: PathBuf,
    },
    Events {
        #[arg(long)]
        profile: PathBuf,
        #[arg(long, default_value_t = 0)]
        after: u64,
    },
    Cancel {
        #[arg(long)]
        profile: PathBuf,
        #[arg(long)]
        message: String,
    },
    RetryQuarantine {
        #[arg(long)]
        profile: PathBuf,
    },
    RetrySource {
        #[arg(long)]
        profile: PathBuf,
        #[arg(long)]
        source: String,
    },
    BlockRestore {
        #[arg(long)]
        profile: PathBuf,
    },
    Limits {
        #[arg(long)]
        profile: PathBuf,
        #[arg(long, default_value_t = 1024)]
        inbox_rows: usize,
        #[arg(long, default_value_t = 8_388_608)]
        inbox_bytes: usize,
        #[arg(long, default_value_t = 4096)]
        outbox_rows: usize,
        #[arg(long, default_value_t = 4096)]
        history_rows: usize,
        #[arg(long, default_value_t = 16_777_216)]
        history_bytes: usize,
    },
    Gc {
        #[arg(long)]
        profile: PathBuf,
        #[arg(long)]
        now_ms: Option<i64>,
    },
    Demo {
        #[arg(long, default_value = "demo-data")]
        directory: PathBuf,
    },
}
#[derive(Clone, ValueEnum)]
enum Worker {
    Dispatch,
    Fetch,
    Consume,
    Apply,
    Tick,
}
struct Crash(Option<String>);
impl Crash {
    fn new(name: Option<String>) -> Result<Self> {
        if name.as_deref().is_some_and(|s| {
            ![
                "before-send-commit",
                "after-send-commit",
                "before-inbox-commit",
                "after-inbox-commit",
                "after-put-ack",
                "after-consume-ack",
                "before-apply-commit",
                "after-apply-commit",
            ]
            .contains(&s)
        }) {
            return Err(Error::InvalidArgument("unknown crash point"));
        }
        Ok(Self(name))
    }
}
impl Faults for Crash {
    fn hit(&self, point: CrashPoint) -> Result<()> {
        if self.0.as_deref() == Some(point.name()) {
            eprintln!("TEST CRASH: {} (exit 86, no destructors)", point.name());
            std::process::exit(86);
        }
        Ok(())
    }
}
fn output(value: impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&value)?);
    Ok(())
}
fn main() {
    if let Err(error) = run(Args::parse()) {
        eprintln!(
            "{}",
            json!({"error":error.code(),"message":error.to_string()})
        );
        std::process::exit(1);
    }
}
fn run(args: Args) -> Result<()> {
    match args.command {
        Command::Init {
            profile,
            label,
            owner,
            test_only,
        } => {
            let client = Client::create(&profile, &label, owner.as_deref(), test_only)?;
            output(client.profile())
        }
        Command::RelayInit { directory } => {
            let config = init_relay(&directory)?;
            output(
                json!({"mode":config.mode,"service_id":config.service_id,"config_path":directory.join("relay.json")}),
            )
        }
        Command::RelayServe { directory, listen } => {
            Relay::open(&directory.join("relay.db"))?;
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(serve(directory.join("relay.db"), listen))
        }
        Command::RelayStatus { directory } => {
            output(Relay::open(&directory.join("relay.db"))?.stats()?)
        }
        Command::Pair {
            sender,
            recipient,
            sync,
            relay_config,
            endpoint,
            conversation,
        } => {
            validate_endpoint(&endpoint)?;
            let config: RelayConfig = serde_json::from_slice(&fs::read(relay_config)?)?;
            if config.mode != TEST_SUITE {
                return Err(Error::TestProfileRequired);
            }
            let http = HttpTransport::new()?;
            if http.service_id(&endpoint)? != config.service_id {
                return Err(Error::Binding);
            }
            let conversation = conversation.unwrap_or_else(new_id);
            if !valid_id(&conversation) {
                return Err(Error::InvalidArgument("conversation ID"));
            }
            let mut sender = Client::open(&sender)?;
            let sender_queue = queue_for(&mut sender, &config.service_id, &endpoint, |q| {
                http.provision(&endpoint, &config.provisioning_token, q)
            })?;
            let mut peer_owner = None;
            for (path, own) in recipient
                .iter()
                .map(|p| (p, false))
                .chain(sync.iter().map(|p| (p, true)))
            {
                let mut destination = Client::open(path)?;
                if !own {
                    if let Some(ref owner) = peer_owner {
                        if owner != &destination.profile().owner_id {
                            return Err(Error::InvalidArgument(
                                "recipient devices must share one owner",
                            ));
                        }
                    } else {
                        peer_owner = Some(destination.profile().owner_id.clone());
                    }
                }
                let queue = queue_for(&mut destination, &config.service_id, &endpoint, |q| {
                    http.provision(&endpoint, &config.provisioning_token, q)
                })?;
                install_pair(
                    &mut sender,
                    &mut destination,
                    &sender_queue,
                    &queue,
                    &conversation,
                    own,
                )?;
            }
            output(
                json!({"mode":TEST_SUITE,"conversation_id":conversation,"peer_devices":recipient.len(),"own_sync_devices":sync.len()}),
            )
        }
        Command::Send {
            profile,
            conversation,
            text,
            request_id,
            expires_at_ms,
            now_ms: now,
            crash_at,
        } => {
            let now = now.unwrap_or_else(now_ms);
            let expiry = expires_at_ms.unwrap_or(now + 3_600_000);
            let request = request_id.unwrap_or_else(new_id);
            let mut client = Client::open(&profile)?;
            let id = client.send_text(
                &SyntheticProvider,
                &request,
                &conversation,
                &text,
                expiry,
                now,
                &Crash::new(crash_at)?,
            )?;
            let snapshot = client.snapshot()?;
            let local_state = snapshot["messages"]
                .as_array()
                .and_then(|messages| {
                    messages
                        .iter()
                        .find(|m| m["message_id"] == id && m["direction"] == "outgoing")
                })
                .map(|m| m["local_state"].clone())
                .ok_or(Error::Internal)?;
            output(
                json!({"mode":TEST_SUITE,"message_id":id,"request_id":request,"expires_at_ms":expiry,"local_state":local_state}),
            )
        }
        Command::Step {
            profile,
            worker,
            limit,
            now_ms: now,
            relay_db,
            crash_at,
        } => {
            if limit == 0 || limit > 100 {
                return Err(Error::InvalidArgument("limit must be 1..100"));
            }
            let mut client = Client::open(&profile)?;
            let now = now.unwrap_or_else(now_ms);
            let faults = Crash::new(crash_at)?;
            let transport: Box<dyn Transport> = if let Some(path) = relay_db {
                Box::new(LocalRelay { path })
            } else {
                Box::new(HttpTransport::new()?)
            };
            output(step(
                &mut client,
                transport.as_ref(),
                worker,
                now,
                limit,
                &faults,
            )?)
        }
        Command::Status { profile } => output(Client::open(&profile)?.snapshot()?),
        Command::Events { profile, after } => output(Client::open(&profile)?.events(after)?),
        Command::Cancel { profile, message } => {
            Client::open(&profile)?.cancel_send(&message)?;
            output(json!({"cancelled":message}))
        }
        Command::RetryQuarantine { profile } => {
            output(json!({"retried":Client::open(&profile)?.retry_quarantine()?}))
        }
        Command::RetrySource { profile, source } => {
            Client::open(&profile)?.retry_source(&source)?;
            output(json!({"retried_source":source}))
        }
        Command::BlockRestore { profile } => {
            Client::open(&profile)?.lock_restore()?;
            output(json!({"state":"restore-blocked"}))
        }
        Command::Limits {
            profile,
            inbox_rows,
            inbox_bytes,
            outbox_rows,
            history_rows,
            history_bytes,
        } => {
            Client::open(&profile)?.set_limits(Limits {
                inbox_rows,
                inbox_bytes,
                outbox_rows,
                history_rows,
                history_bytes,
            })?;
            output(json!({"updated":true}))
        }
        Command::Gc {
            profile,
            now_ms: now,
        } => {
            Client::open(&profile)?.maintenance(now.unwrap_or_else(now_ms))?;
            output(json!({"completed":true}))
        }
        Command::Demo { directory } => demo(&directory),
    }
}
fn step(
    client: &mut Client,
    transport: &dyn Transport,
    worker: Worker,
    now: i64,
    limit: usize,
    faults: &dyn Faults,
) -> Result<serde_json::Value> {
    Ok(match worker {
        Worker::Dispatch => json!(client.dispatch(transport, now, limit, faults)?),
        Worker::Fetch => json!(client.fetch(transport, now, limit, faults)?),
        Worker::Consume => json!(client.consume(transport, now, limit, faults)?),
        Worker::Apply => json!(client.apply(&SyntheticProvider, now, limit, faults)?),
        Worker::Tick => {
            let sent = client.dispatch(transport, now, limit, faults)?;
            let fetched = client.fetch(transport, now, limit, faults)?;
            let consumed = client.consume(transport, now, limit, faults)?;
            let applied = client.apply(&SyntheticProvider, now, limit, faults)?;
            let receipts = client.dispatch(transport, now, limit, faults)?;
            json!({"sent":sent,"saved":fetched.saved,"fetch":fetched,"consumed":consumed,"applied":applied,"receipts":receipts})
        }
    })
}
fn demo(root: &Path) -> Result<()> {
    if root.exists() {
        return Err(Error::Conflict);
    }
    fs::create_dir_all(root)?;
    let config = init_relay(&root.join("relay"))?;
    let transport = LocalRelay {
        path: root.join("relay/relay.db"),
    };
    let alice_owner = new_id();
    let bob_owner = new_id();
    let mut alice = Client::create(&root.join("alice"), "Alice", Some(&alice_owner), true)?;
    let mut bob1 = Client::create(&root.join("bob-phone"), "Bob phone", Some(&bob_owner), true)?;
    let mut bob2 = Client::create(
        &root.join("bob-laptop"),
        "Bob laptop",
        Some(&bob_owner),
        true,
    )?;
    let mut sync = Client::create(
        &root.join("alice-sync"),
        "Alice sync",
        Some(&alice_owner),
        true,
    )?;
    let provision =
        |q: &QueueCreate| Relay::open(&transport.path)?.provision(&config.provisioning_token, q);
    let qa = queue_for(
        &mut alice,
        &config.service_id,
        "http://127.0.0.1:7780",
        provision,
    )?;
    let q1 = queue_for(
        &mut bob1,
        &config.service_id,
        "http://127.0.0.1:7780",
        provision,
    )?;
    let q2 = queue_for(
        &mut bob2,
        &config.service_id,
        "http://127.0.0.1:7780",
        provision,
    )?;
    let qs = queue_for(
        &mut sync,
        &config.service_id,
        "http://127.0.0.1:7780",
        provision,
    )?;
    let conversation = new_id();
    install_pair(&mut alice, &mut bob1, &qa, &q1, &conversation, false)?;
    install_pair(&mut alice, &mut bob2, &qa, &q2, &conversation, false)?;
    install_pair(&mut alice, &mut sync, &qa, &qs, &conversation, true)?;
    let now = now_ms();
    let request = new_id();
    let message = alice.send_text(
        &SyntheticProvider,
        &request,
        &conversation,
        "Synthetic hello — not encrypted",
        now + 3_600_000,
        now,
        &NoFaults,
    )?;
    alice.dispatch(&transport, now, 50, &NoFaults)?;
    let stored_only = alice.snapshot()?;
    bob1.fetch(&transport, now, 50, &NoFaults)?;
    bob1.consume(&transport, now, 50, &NoFaults)?;
    drop(bob1);
    let mut bob1 = Client::open(&root.join("bob-phone"))?;
    bob1.apply(&SyntheticProvider, now, 50, &NoFaults)?;
    bob1.dispatch(&transport, now, 50, &NoFaults)?;
    step(&mut alice, &transport, Worker::Tick, now, 50, &NoFaults)?;
    let first_device = alice.snapshot()?;
    step(&mut sync, &transport, Worker::Tick, now, 50, &NoFaults)?;
    step(&mut alice, &transport, Worker::Tick, now, 50, &NoFaults)?;
    step(&mut bob2, &transport, Worker::Tick, now, 50, &NoFaults)?;
    step(&mut alice, &transport, Worker::Tick, now, 50, &NoFaults)?;
    let final_state = alice.snapshot()?;
    output(
        json!({"mode":TEST_SUITE,"directory":root,"conversation_id":conversation,"message_id":message,"request_id":request,"after_relay_store":stored_only,"after_phone_restart_and_apply":first_device,"final":final_state,"relay":Relay::open(&transport.path)?.stats()?}),
    )
}
