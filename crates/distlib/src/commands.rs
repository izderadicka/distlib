//! What each subcommand actually does.

use std::{
    collections::{BTreeMap, HashMap},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use distlib_api::{
    Api, Client, ClientError, Server,
    answers::{
        Added, Approvals, Approved, BookmarkWritten, ChecksStatus, DownloadStarted, Expulsion,
        FoundBookmarks, Fulfilment, ItemAvailability, ItemBookmark, ItemHit, ItemPage, ItemRecord,
        ItemWritten, Member, MemberComment, MemberReview, Members, NodeStatus, Pending,
        PledgeChange, ProposalOutcome, ProtocolRaise, ProtocolStatus, Ratings, Reindexed,
        StorageStatus, TicketIssued, UnderPledged, WishFulfilled, WishRecord, WishState,
        WishWritten, Wishes, Withdrawal,
    },
    tasks::{Downloaded, Outcome, Source},
};
use distlib_consensus::{
    MemberProfile, MemberRecord, MembershipNode, MembershipState, RaftStopped, StateMachineStore,
    UpgradeRequired,
};
use distlib_core::{
    BookmarkId, Config, CoreMember, DataDir, FileRecord, GroupId, GroupSettings, ItemId, ItemKind,
    MemberId, NodeAddr, RelayMode, Series, Ticket, WishId,
    identity::{create_secret_key, load_or_create_secret_key, load_secret_key, member_id},
    token,
};
use distlib_custody::{CustodyStatus, MemberCoverage, PinCounts, RepairCounts};
use distlib_net::{AllowlistHooks, allowlist, build_endpoint, ping};
use distlib_store::ReadModelStatus;

use crate::{Runtime, StoreFailed, cli::Kind};
use iroh::{Endpoint, EndpointAddr, RelayUrl, SecretKey, TransportAddr, Watcher as _};
use secrecy::ExposeSecret as _;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

/// How long `status --online`, and founding, wait to reach a relay before
/// giving up.
const ONLINE_TIMEOUT: Duration = Duration::from_secs(5);

/// Everything a command needs to find this node's files.
///
/// Resolved before any configuration is read: the config file lives inside the
/// data directory, so the directory cannot come from it.
pub struct Paths {
    pub data_dir: DataDir,
    pub config_file: std::path::PathBuf,
}

impl Paths {
    pub fn secret_key_file(&self) -> std::path::PathBuf {
        self.data_dir.secret_key_file()
    }

    fn raft_db(&self) -> std::path::PathBuf {
        self.data_dir.raft_db()
    }
}

/// `distlib init`
pub fn init(paths: &Paths, force: bool) -> Result<()> {
    paths
        .data_dir
        .create()
        .context("could not create the data directory")?;

    let key_file = paths.secret_key_file();
    let existed = key_file.exists();

    let secret = if force {
        // Replacing the key discards the node's identity, and with it its
        // membership of any group. Say so plainly rather than in the logs.
        if existed {
            println!("replacing the existing identity; this node leaves any group it was in");
        }
        create_secret_key(&key_file, true)?
    } else {
        load_or_create_secret_key(&key_file)?
    };

    if !paths.config_file.exists() {
        std::fs::write(&paths.config_file, Config::default().to_starter_toml())
            .with_context(|| format!("could not write {}", paths.config_file.display()))?;
        println!("wrote       {}", paths.config_file.display());
    }

    println!(
        "identity    {} ({})",
        member_id(&secret),
        if existed && !force { "existing" } else { "new" }
    );
    println!("data dir    {}", paths.data_dir.root().display());
    Ok(())
}

/// `distlib run`
pub async fn run(paths: &Paths, found_group: bool) -> Result<()> {
    // First, so every line after it is read knowing which directory and
    // config file produced it.
    tracing::info!(
        data_dir = %paths.data_dir.root().display(),
        config = %display_path(&paths.config_file),
        "starting"
    );
    // Before anything starts: until a handler exists, `SIGTERM` kills the
    // process on the spot, and a node stopped while still starting would not
    // shut down cleanly.
    let mut stop = StopSignals::install()?;

    let config = load_config(&paths.config_file)?;
    // Refuses an empty data directory rather than minting an identity in it:
    // `init` and `whoami` make one, `run` only uses it.
    let secret = load_secret_key(&paths.secret_key_file())?;
    if found_group && let Some(settings) = &config.group {
        check_founding_settings(settings)?;
    }
    let runtime = Runtime::start(&secret, &config, &paths.data_dir).await?;
    let started = async {
        found_or_say_there_is_no_group(&runtime, &config, &secret, found_group).await?;
        start_local_api(paths, &config, &secret, &runtime).await
    };
    let api = match started.await {
        Ok(api) => api,
        Err(error) => {
            // Shut down before returning: a live node dropped leaves iroh
            // complaining about its endpoint, after the error that matters.
            shut_down(&runtime).await;
            return Err(error);
        }
    };
    let reporters = spawn_reporters(&runtime);

    let stopped = wait_for_a_reason_to_stop(&mut stop, &runtime).await;

    tracing::info!("shutting down");
    for reporter in reporters {
        reporter.abort();
    }
    // Stop serving before the node it serves goes away.
    drop(api);
    shut_down(&runtime).await;
    match stopped {
        Stopped::Requested => Ok(()),
        Stopped::Expelled => bail!(
            "this node has been expelled from its group and is no longer a member; its data \
             directory can be deleted, or kept and rejoined with a new ticket after somebody \
             admits it again"
        ),
        Stopped::StoreFailed(failure) => Err(anyhow::Error::new(failure).context(
            "the node stopped: restart it once what made the store fail, a full disk say, is \
             put right",
        )),
        Stopped::RaftGone(stopped) => Err(anyhow::Error::new(*stopped)
            .context("the node stopped: restart it, and its raft is built again from its log")),
    }
}

/// Refuses settings to found with that are fixed for good and wrong: a
/// minimum pledge that weighs nothing lets a member add and keep no copies
/// for the group.
fn check_founding_settings(settings: &GroupSettings) -> Result<()> {
    if settings.weight_rule().weight(settings.min_pledge_bytes) == 0 {
        bail!(
            "[group] min_pledge_bytes ({}) weighs nothing against weight_step_bytes ({}): a \
             member pledging it would keep no copies for the group; raise min_pledge_bytes to \
             at least weight_step_bytes",
            settings.min_pledge_bytes,
            settings.weight_step_bytes
        );
    }
    Ok(())
}

/// Founds a group if asked to; otherwise warns when this node is in none, or
/// when its `[group]` says something the group was not founded with.
async fn found_or_say_there_is_no_group(
    runtime: &Runtime,
    config: &Config,
    secret: &SecretKey,
    found_group: bool,
) -> Result<()> {
    let node = runtime.node();
    if found_group {
        return found(node, config, secret, member_id(secret)).await;
    }
    let membership = node.membership();
    if membership.group_id().is_none() {
        tracing::warn!(
            "this node is in no group; found one with `distlib run --found-group`, or wait \
             for a founder to admit it"
        );
    } else if config
        .group
        .as_ref()
        .is_some_and(|configured| configured != membership.settings())
    {
        tracing::warn!(
            "[group] in the config differs from the settings this group was founded with; \
             those are fixed, so [group] is ignored — `distlib status` shows them"
        );
    }
    Ok(())
}

/// The local API, if the config enables it. Started after founding, so a
/// caller that reaches it finds a node that has decided what it is.
async fn start_local_api(
    paths: &Paths,
    config: &Config,
    secret: &SecretKey,
    runtime: &Runtime,
) -> Result<Option<Server>> {
    if !config.api.enabled {
        tracing::info!("the local api is disabled");
        return Ok(None);
    }
    let api = runtime.api(secret, &config.net);
    Ok(Some(serve_api(paths, config, api).await?))
}

/// Tasks that log what happens while the node runs: every membership change,
/// since nothing else can read the database while the node holds it, and the
/// home relay once one is reached, which may take a while or, offline, never
/// happen.
fn spawn_reporters(runtime: &Runtime) -> [tokio::task::JoinHandle<()>; 2] {
    let endpoint = runtime.endpoint().clone();
    [
        tokio::spawn(report_membership(runtime.node().subscribe())),
        tokio::spawn(async move {
            endpoint.online().await;
            for relay in endpoint.home_relay_status().get() {
                tracing::info!(url = %relay.url(), "home relay established");
            }
        }),
    ]
}

/// Shuts `runtime` down, or exits with [`EXIT_RESTART_ME`] once that takes
/// longer than [`SHUTDOWN_WITHIN`]: a node stuck stopping, on a store that no
/// longer answers say, would otherwise wait for its supervisor to kill it.
async fn shut_down(runtime: &Runtime) {
    if tokio::time::timeout(SHUTDOWN_WITHIN, runtime.shutdown())
        .await
        .is_err()
    {
        tracing::error!(
            within = ?SHUTDOWN_WITHIN,
            "the node did not finish stopping in time; exiting for a supervisor to restart it"
        );
        std::process::exit(EXIT_RESTART_ME);
    }
}

/// How long a node has to shut down: under systemd's stop timeout,
/// `TimeoutStopSec=60` in the deployment guide's unit.
const SHUTDOWN_WITHIN: Duration = Duration::from_secs(30);

/// The exit status of a node that stopped so that it can be restarted:
/// `EX_TEMPFAIL`. Distinct from the plain failure of an expelled node or a
/// failed store, which a restart does not help, so that a supervisor can
/// restart this one alone (`RestartForceExitStatus=75` under systemd).
pub const EXIT_RESTART_ME: i32 = 75;

/// Why a running node stops.
enum Stopped {
    /// The operator asked it to.
    Requested,
    /// An expelled node is refused by every core node, so there is nothing
    /// left for it to do.
    Expelled,
    /// A node whose store no longer writes would run on announcing what it
    /// cannot serve; one that is down is seen as down (6e-0).
    StoreFailed(Arc<StoreFailed>),
    /// A voter whose consensus is gone would run on never answering; a
    /// restart builds it again (C70).
    RaftGone(Box<RaftStopped>),
}

/// Waits for the operator to stop the node, the group to expel it, one of its
/// stores to fail for good, or its Raft to stop.
async fn wait_for_a_reason_to_stop(stop: &mut StopSignals, runtime: &Runtime) -> Stopped {
    tokio::select! {
        signal = stop.requested() => {
            // Which one: a person at the keyboard, or a supervisor.
            tracing::info!(signal, "stop requested");
            Stopped::Requested
        }
        () = runtime.node().expelled() => Stopped::Expelled,
        failure = runtime.store_failed() => Stopped::StoreFailed(failure),
        stopped = runtime.node().raft_stopped() => Stopped::RaftGone(Box::new(stopped)),
    }
}

/// The ways an operator asks this node to stop.
///
/// **Both signals, not only Ctrl-C.** A node run by hand is stopped with
/// Ctrl-C; a node run by systemd, Docker or any other supervisor is stopped
/// with `SIGTERM`, and until something handles it that kills the process
/// outright. What an abrupt exit costs here is specific and larger than it
/// looks: the membership log survives it — redb commits per entry — but the
/// blob store writes its metadata when the router closes it, so a node that
/// never got to shut down comes back holding every downloaded blob's bytes
/// with no record that it holds any of them, and fetches the lot again. See
/// P2-25.
///
/// Held as a value rather than awaited where it is needed, because a handler
/// only catches what arrives after it is installed — see [`Self::install`]'s
/// caller.
#[cfg(unix)]
struct StopSignals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl StopSignals {
    fn install() -> Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};

        Ok(Self {
            interrupt: signal(SignalKind::interrupt()).context("could not listen for SIGINT")?,
            terminate: signal(SignalKind::terminate()).context("could not listen for SIGTERM")?,
        })
    }

    /// Resolves with the name of whichever signal arrived first.
    async fn requested(&mut self) -> &'static str {
        tokio::select! {
            _ = self.interrupt.recv() => "SIGINT",
            _ = self.terminate.recv() => "SIGTERM",
        }
    }
}

/// The same on Windows, which has console control events rather than signals.
///
/// **Ctrl-Break matters as much as Ctrl-C.** A process started in a process
/// group of its own — which is how anything that wants to stop one child and
/// not itself has to start it — has Ctrl-C disabled, and Ctrl-Break is the
/// event that can still be sent to it. Closing the console window and the
/// machine shutting down are the other two ways a console process is told to
/// go, and Windows kills it a few seconds after either, so both start the
/// shutdown straight away.
///
/// A Windows *service* is stopped by the service control manager, which is
/// none of these; running `distlib` as one needs a service wrapper, and that
/// is the release build's business (3c), not this listener's.
#[cfg(windows)]
struct StopSignals {
    ctrl_c: tokio::signal::windows::CtrlC,
    ctrl_break: tokio::signal::windows::CtrlBreak,
    ctrl_close: tokio::signal::windows::CtrlClose,
    ctrl_shutdown: tokio::signal::windows::CtrlShutdown,
}

#[cfg(windows)]
impl StopSignals {
    fn install() -> Result<Self> {
        use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};

        Ok(Self {
            ctrl_c: ctrl_c().context("could not listen for ctrl-c")?,
            ctrl_break: ctrl_break().context("could not listen for ctrl-break")?,
            ctrl_close: ctrl_close().context("could not listen for the console closing")?,
            ctrl_shutdown: ctrl_shutdown().context("could not listen for shutdown")?,
        })
    }

    /// Resolves with the name of whichever event arrived first.
    async fn requested(&mut self) -> &'static str {
        tokio::select! {
            _ = self.ctrl_c.recv() => "ctrl-c",
            _ = self.ctrl_break.recv() => "ctrl-break",
            _ = self.ctrl_close.recv() => "ctrl-close",
            _ = self.ctrl_shutdown.recv() => "ctrl-shutdown",
        }
    }
}

/// `distlib whoami`
///
/// What a founder needs from everyone else before they can found the group.
/// Founding writes each member's id and address into the log, and the log is
/// what the group is — so those have to be collected out of band, once, before
/// there is any group to ask.
pub async fn whoami(paths: &Paths) -> Result<()> {
    let config = load_config(&paths.config_file)?;
    let secret = load_or_create_secret_key(&paths.secret_key_file())?;
    let me = member_id(&secret);

    println!("identity    {me}");
    println!("data dir    {}", paths.data_dir.root().display());

    // Only ever this node's own entry, so the name is left for whoever pastes
    // it: they are the one who has to recognise it in `distlib members`.
    let mut entry = CoreMember {
        member: me,
        name: String::new(),
        addrs: Vec::new(),
        relay: None,
    };

    let pinned = config.net.bind_addr_v4.port() != 0;
    // Deliberately no address rather than a wrong one. An OS-chosen port is a
    // different port next time, and the whole point of this line is that the
    // founder pastes it once and it keeps working.
    let mut note = if pinned {
        Vec::new()
    } else {
        vec![
            "No address shown: bind_addr_v4 has no fixed port, so any address here".to_owned(),
            "would be wrong after the next restart. Pin a port in config.toml and run".to_owned(),
            "this again — a founder needs one on a LAN, or with relay_mode = \"disabled\"."
                .to_owned(),
        ]
    };

    if pinned {
        match build_endpoint(
            secret,
            &config.net,
            AllowlistHooks::new(allowlist(me, []).1),
            distlib_net::alpn::registered(),
        )
        .await
        {
            Ok(endpoint) => {
                let addr = local_addr(&endpoint);
                entry.addrs = addr.direct.into_iter().collect();
                entry.relay = addr.relay;
                endpoint.close().await;
            }
            Err(error) => {
                tracing::debug!(?error, "could not bind to discover addresses");
                note = vec![
                    format!(
                        "No address shown: {} is already bound, most likely by this",
                        config.net.bind_addr_v4
                    ),
                    "node already running. Stop it and run this again.".to_owned(),
                ];
            }
        }
    }

    println!();
    println!("Send this to whoever is founding the group, for their [consensus] core:");
    println!();
    println!("  {}", entry.to_toml_inline());
    println!();
    println!("They set `name` to whatever they want you called. Every founder needs the same");
    println!("`core` list, so they send the finished block back to all of you.");
    if entry.addrs.len() > 1 {
        println!();
        println!("Several addresses are listed because this machine has several interfaces.");
        println!("Keep the one your friends can actually reach and delete the rest.");
    }
    if !note.is_empty() {
        println!();
        for line in note {
            println!("{line}");
        }
    }
    Ok(())
}

/// A client for this node's running API, if there is a token to use.
fn api(paths: &Paths, config: &Config) -> Result<Client> {
    let token_file = paths.data_dir.api_token_file();
    if !token_file.exists() {
        bail!(
            "no api token at {}; the node writes one the first time it runs",
            token_file.display()
        );
    }
    Ok(Client::new(
        config.api.bind_addr,
        token::load_or_create(&token_file)?,
    ))
}

/// Calls `method` on this node, turning the failures into advice.
async fn ask<T: DeserializeOwned>(paths: &Paths, method: &str, params: Value) -> Result<T> {
    let config = load_config(&paths.config_file)?;
    api(paths, &config)?
        .ask(method, params)
        .await
        .map_err(advice)
}

/// A client error, with what to do about the common one.
fn advice(error: ClientError) -> anyhow::Error {
    match error {
        ClientError::Unreachable { .. } => anyhow::anyhow!(
            "{error}\n\nthe node holds its log while it runs, so changing membership \
             goes through it: start it with `distlib run`"
        ),
        other => anyhow::Error::from(other),
    }
}

/// `distlib admit`
pub async fn admit(paths: &Paths, member: MemberId, name: Option<String>) -> Result<()> {
    let params = match name {
        Some(name) => json!({ "member": member, "name": name }),
        None => json!({ "member": member }),
    };
    let answer: ProposalOutcome = ask(paths, "group.propose_add", params).await?;
    println!("{}", report("admitted", &member.to_string(), &answer));
    Ok(())
}

/// `distlib expel`
pub async fn expel(
    paths: &Paths,
    member: MemberId,
    reason: Option<String>,
    with_evidence: bool,
) -> Result<()> {
    let answer: Expulsion = ask(
        paths,
        "group.propose_expel",
        json!({ "member": member, "reason": reason, "with_evidence": with_evidence }),
    )
    .await?;
    println!(
        "{}",
        report("expelled", &member.to_string(), &answer.outcome)
    );
    if with_evidence {
        println!("reason      {}", answer.reason);
    }
    Ok(())
}

/// What became of a proposal, said plainly.
///
/// The gap this closes: before approvals existed every proposal took effect, so
/// `admitted <member>` was always true. Since 2.2-1 it may be waiting for core
/// members to agree, and a command that printed `admitted` anyway would report
/// something that has not happened — leaving the operator to wonder why the
/// person they admitted still cannot connect.
fn report(done: &str, subject: &str, outcome: &ProposalOutcome) -> String {
    // The two counts as they are, not subtracted here: that is how a display
    // comes to say "waiting for 0 more".
    let Some(Approvals { approvals, needed }) = outcome.waiting else {
        return format!("{done:<12}{subject}");
    };
    format!(
        "proposed    {subject}\n            waiting for core approval — {approvals} of {needed} so \
         far\n            a core member approves it with `distlib approve {}`",
        outcome.proposal
    )
}

/// `distlib pending`
pub async fn pending(paths: &Paths) -> Result<()> {
    let answer: Pending = ask(paths, "group.pending", Value::Null).await?;
    if answer.pending.is_empty() {
        println!("nothing is waiting for approval");
        return Ok(());
    }

    let names = MemberNames::of(ask(paths, "group.members", Value::Null).await?);
    for proposal in &answer.pending {
        println!("{:<8}{}", proposal.proposal, proposal.what);
        let yours = if proposal.approved_by_you {
            " (yours among them)"
        } else {
            ""
        };
        println!(
            "        {} of {} approvals{yours}, proposed by {}",
            proposal.approvals.len(),
            proposal.needed,
            names.named(&proposal.proposer)
        );
        // "changes" rather than a time, because that is what it counts: the
        // number sits still while the group is quiet and then moves in a
        // burst.
        println!(
            "        stops waiting after {} more change(s) to the group",
            proposal.expires_after_changes
        );
    }
    println!();
    println!("Approve one with `distlib approve <index>`, or take back your own");
    println!("with `distlib withdraw <index>`.");
    Ok(())
}

/// `distlib approve`
pub async fn approve(paths: &Paths, proposal: u64) -> Result<()> {
    let answer: Approved = ask(paths, "group.approve", json!({ "proposal": proposal })).await?;
    // Reported on the *proposal*, not on the approval. The approval always
    // commits — it is not itself a proposal — so saying "approved" and stopping
    // would tell an operator a change had happened when it may still be one
    // approval short. `group.approve` answers about the proposal for exactly
    // this reason.
    let again = if answer.already_approved {
        " (you had already)"
    } else {
        ""
    };
    match answer.outcome.waiting {
        None => println!("approved    {proposal}{again} — it has taken effect"),
        Some(Approvals { approvals, needed }) => println!(
            "approved    {proposal}{again} — {approvals} of {needed}, still waiting for others"
        ),
    }
    Ok(())
}

/// `distlib withdraw`
pub async fn withdraw(paths: &Paths, proposal: u64) -> Result<()> {
    ask::<Withdrawal>(paths, "group.withdraw", json!({ "proposal": proposal })).await?;
    println!("withdrew    {proposal}");
    Ok(())
}

/// `distlib core set`
///
/// At least one address is required. The alternative — an empty
/// [`NodeAddr`], meaning "reachable by lookup alone" — is a real thing to want
/// under `relay_mode = "default"`, but it is also what a mistyped flag produces,
/// and this command replaces whatever the log held. Silently clearing a core
/// node's only address is the one mistake here that takes the group down, so it
/// has to be asked for some other way than by leaving the arguments off.
pub async fn core_set(
    paths: &Paths,
    member: MemberId,
    addrs: Vec<SocketAddr>,
    relay: Option<String>,
) -> Result<()> {
    if addrs.is_empty() && relay.is_none() {
        bail!(
            "say where {member} is: `distlib core set {member} --addr HOST:PORT` \
             (and/or --relay URL)"
        );
    }

    let addr = NodeAddr {
        relay,
        direct: addrs.iter().copied().collect(),
    };
    let answer: ProposalOutcome = ask(
        paths,
        "group.propose_core",
        json!({ "change": "set", "member": member, "addr": addr }),
    )
    .await?;

    println!(
        "{}",
        report(
            "core set",
            &format!("{member} at {}", where_it_is(&addr)),
            &answer,
        )
    );
    Ok(())
}

/// `distlib core remove`
pub async fn core_remove(paths: &Paths, member: MemberId) -> Result<()> {
    let answer: ProposalOutcome = ask(
        paths,
        "group.propose_core",
        json!({ "change": "remove", "member": member }),
    )
    .await?;

    println!("{}", report("demoted", &member.to_string(), &answer));
    Ok(())
}

/// Where a node is, in as many words as it takes.
///
/// Named for what it renders rather than `describe`, which `distlib-api` uses
/// for the other half of the same event — what a proposal *says*, as against
/// where it puts somebody.
fn where_it_is(addr: &NodeAddr) -> String {
    let mut parts: Vec<String> = addr.direct.iter().map(SocketAddr::to_string).collect();
    parts.extend(addr.relay.iter().map(|relay| format!("via {relay}")));
    parts.join(", ")
}

/// `distlib pledge`
pub async fn pledge(paths: &Paths, bytes: u64) -> Result<()> {
    let answer: PledgeChange = ask(paths, "group.pledge_set", json!({ "bytes": bytes })).await?;
    println!("pledged     {bytes} bytes");
    print_under_pledged(answer.under_pledged);
    if let Some(warning) = weighs_nothing_warning(bytes, answer.weight_bytes) {
        println!("{warning}");
    }
    Ok(())
}

/// The warning for a pledge below one of the group's weight steps: it counts
/// as nothing, so the group places no copies on this node.
fn weighs_nothing_warning(bytes: u64, weight_bytes: u64) -> Option<String> {
    (bytes > 0 && weight_bytes == 0).then(|| {
        "            this pledge weighs nothing: it is below the group's weight_step_bytes \
         (`distlib status` shows it), so this node keeps no copies for the group"
            .to_owned()
    })
}

/// `distlib raise-protocol`
pub async fn raise_protocol(paths: &Paths) -> Result<()> {
    let answer: ProtocolRaise = ask(paths, "group.raise_protocol", Value::Null).await?;
    let subject = format!("the group protocol to {}", answer.to);
    println!("{}", report("raised", &subject, &answer.outcome));
    Ok(())
}

/// The warning an add or a pledge answers with when this node pledges less
/// than what it added requires (phase 5's D8); nothing when it is enough.
fn print_under_pledged(under_pledged: Option<UnderPledged>) {
    if let Some(under_pledged) = under_pledged {
        println!("{}", under_pledged_warning(under_pledged));
    }
}

fn under_pledged_warning(under_pledged: UnderPledged) -> String {
    let UnderPledged {
        pledge_bytes: pledge,
        required_pledge_bytes: required,
        refused_above_bytes: refused_above,
    } = under_pledged;
    format!(
        "WARNING     under-pledged: done even so, but this node pledges {pledge} bytes and \
         what it added requires {required}; adds that would require more than \
         {refused_above} will be refused. Raise it with `distlib pledge {required}`"
    )
}

/// `distlib admin reindex`: fails, after naming them, when any item did not
/// project (6g-3).
pub async fn reindex(paths: &Paths) -> Result<()> {
    let answer: Reindexed = ask(paths, "admin.reindex", Value::Null).await?;
    let not_projected = answer.not_projected;
    if not_projected.is_empty() {
        println!("reindexed   the read model and search index match the document");
        return Ok(());
    }
    for item in &not_projected {
        println!("not projected  {item}");
    }
    bail!(
        "{} item(s) did not project into the read model; the node's log says why",
        not_projected.len()
    )
}

/// `distlib search`
pub async fn search(paths: &Paths, query: &str, limit: usize) -> Result<()> {
    let answer: ItemPage = ask(
        paths,
        "library.search",
        json!({ "query": query, "limit": limit }),
    )
    .await?;
    if answer.results.is_empty() {
        println!("no matches for {query:?}");
        return Ok(());
    }

    for ItemHit {
        summary,
        held,
        providers,
    } in &answer.results
    {
        println!(
            "{}  {}",
            summary.item_id,
            or_untitled(summary.title.as_deref())
        );
        println!("  {}", availability(*held, *providers));
        print_list("  ", summary.authors.as_deref());
    }
    Ok(())
}

/// `distlib item`
pub async fn item(paths: &Paths, item_id: ItemId) -> Result<()> {
    let answer: ItemRecord = ask(paths, "library.item", json!({ "item_id": item_id })).await?;
    let names = MemberNames::of(ask(paths, "group.members", Value::Null).await?);
    print_item_description(&answer, &names);
    print_ratings_reviews_and_bookmarks(&answer, &names);
    print_item_availability(&answer.availability, &names);
    print_item_files(&answer.files);
    Ok(())
}

/// The group's members by id, so a member is printed by name and id.
struct MemberNames(HashMap<MemberId, String>);

impl MemberNames {
    fn of(members: Members) -> Self {
        Self(
            members
                .members
                .into_iter()
                .map(|member| (member.member, member.name))
                .collect(),
        )
    }

    /// `member` by name and id, or by id alone when it has no name here.
    fn named(&self, member: &MemberId) -> String {
        named(
            &member.to_string(),
            self.0.get(member).map_or("", String::as_str),
        )
    }

    /// Each of `members`, named, separated by commas.
    fn join(&self, members: &[MemberId]) -> String {
        members
            .iter()
            .map(|member| self.named(member))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// An item's title, or what stands for it when it has none.
fn or_untitled(title: Option<&str>) -> &str {
    title.unwrap_or("(no title)")
}

/// `values` on one line after `label`; nothing when there are none.
fn print_list(label: &str, values: Option<&[String]>) {
    if let Some(values) = values.filter(|values| !values.is_empty()) {
        println!("{label}{}", values.join(", "));
    }
}

/// The item's own fields: what it is, who made it, and what it is about.
fn print_item_description(item: &ItemRecord, names: &MemberNames) {
    let summary = &item.summary;
    println!("id          {}", summary.item_id);
    match summary.kind {
        Some(kind) => println!("kind        {kind}"),
        None => println!("kind        ?"),
    }
    println!("title       {}", or_untitled(summary.title.as_deref()));
    print_list("authors     ", summary.authors.as_deref());
    if let Some(Series { name, index }) = &summary.series {
        println!(
            "series      {name} #{}",
            index.map_or_else(|| "?".to_owned(), |index| index.to_string())
        );
    }
    print_list("genres      ", summary.genres.as_deref());
    if let Some(year) = summary.year {
        println!("year        {year}");
    }
    if let Some(lang) = &item.lang {
        println!("language    {lang}");
    }
    if let Some(description) = &item.description {
        println!("description {description}");
    }
    println!("added by    {}", names.named(&item.added_by));
    if let Some(line) = custodians_line(item.custodians.as_deref(), names) {
        println!("{line}");
    }
}

/// Who keeps the item for the group, once anybody does.
fn custodians_line(custodians: Option<&[MemberId]>, names: &MemberNames) -> Option<String> {
    custodians
        .filter(|custodians| !custodians.is_empty())
        .map(|custodians| format!("custodians  {}", names.join(custodians)))
}

/// What members have said about the item.
fn print_ratings_reviews_and_bookmarks(item: &ItemRecord, names: &MemberNames) {
    let Ratings {
        average,
        count,
        mine,
    } = item.ratings;
    match average {
        Some(average) => println!(
            "rating      {average:.1} from {count}{}",
            mine.map_or_else(String::new, |mine| format!(" (yours {})", mine.get()))
        ),
        None => println!("rating      none yet"),
    }
    println!("reviews     {}", item.reviews.len());
    for MemberReview { member, review } in &item.reviews {
        println!("  {}  {}", names.named(member), review.as_str());
    }
    println!("bookmarks   {}", item.bookmarks.len());
    for bookmark in &item.bookmarks {
        println!(
            "  {}  at {}  {}  ({})",
            names.named(&bookmark.member),
            bookmark.position,
            bookmark.note,
            bookmark.bookmark_id
        );
    }
}

/// Who holds the item's content, online or not known to be.
fn print_item_availability(found: &ItemAvailability, names: &MemberNames) {
    println!("available   {}", availability(found.held, found.providers));
    for (label, members) in [("online", &found.holders), ("unknown", &found.unknown)] {
        for member in members {
            println!("  {label:<9} {}", names.named(member));
        }
    }
}

fn print_item_files(files: &BTreeMap<String, FileRecord>) {
    println!("files       {}", files.len());
    for (filename, file) in files {
        println!("  {}  {filename} ({} bytes)", file.blob, file.size);
    }
}

/// `distlib rate`. `None` clears this member's rating.
pub async fn rate(paths: &Paths, item_id: ItemId, rating: Option<u8>) -> Result<()> {
    ask::<ItemWritten>(
        paths,
        "community.rate",
        json!({ "item_id": item_id, "rating": rating }),
    )
    .await?;
    match rating {
        Some(rating) => println!("rated {item_id} {rating}"),
        None => println!("cleared your rating of {item_id}"),
    }
    Ok(())
}

/// `distlib review`. `None` clears this member's review.
pub async fn review(paths: &Paths, item_id: ItemId, text: Option<String>) -> Result<()> {
    ask::<ItemWritten>(
        paths,
        "community.review",
        json!({ "item_id": item_id, "review": &text }),
    )
    .await?;
    match text {
        Some(_) => println!("reviewed {item_id}"),
        None => println!("cleared your review of {item_id}"),
    }
    Ok(())
}

/// `distlib bookmark`: leaves a bookmark on `item_id`, or edits `edit`, one of
/// this member's.
pub async fn bookmark(
    paths: &Paths,
    item_id: ItemId,
    edit: Option<BookmarkId>,
    position: String,
    note: String,
) -> Result<()> {
    let answer: BookmarkWritten = ask(
        paths,
        "community.bookmark",
        json!({ "item_id": item_id, "bookmark_id": edit, "position": position, "note": note }),
    )
    .await?;
    let bookmark_id = answer.bookmark_id;
    match edit {
        Some(_) => println!("edited bookmark {bookmark_id} on {item_id}"),
        None => println!("bookmarked {item_id} as {bookmark_id}"),
    }
    Ok(())
}

/// `distlib bookmark --delete`
pub async fn delete_bookmark(
    paths: &Paths,
    item_id: ItemId,
    bookmark_id: BookmarkId,
) -> Result<()> {
    ask::<BookmarkWritten>(
        paths,
        "community.bookmark_delete",
        json!({ "item_id": item_id, "bookmark_id": bookmark_id }),
    )
    .await?;
    println!("deleted bookmark {bookmark_id} on {item_id}");
    Ok(())
}

/// `distlib bookmarks`. `mine` is `member` set to this node's own.
pub async fn bookmarks(
    paths: &Paths,
    query: Option<String>,
    mine: bool,
    member: Option<MemberId>,
    item: Option<ItemId>,
) -> Result<()> {
    let member = if mine {
        Some(member_id(&load_secret_key(&paths.secret_key_file())?))
    } else {
        member
    };
    let answer: FoundBookmarks = ask(
        paths,
        "community.bookmarks",
        json!({ "q": query, "member": member, "item_id": item }),
    )
    .await?;
    if answer.bookmarks.is_empty() {
        println!("no bookmarks");
    }
    for ItemBookmark {
        bookmark,
        item_id,
        title,
        member_name,
    } in &answer.bookmarks
    {
        println!("{item_id}  {}", or_untitled(title.as_deref()));
        println!(
            "  at {}  by {}  ({})",
            bookmark.position,
            named(
                &bookmark.member.to_string(),
                member_name.as_deref().unwrap_or_default()
            ),
            bookmark.bookmark_id
        );
        if !bookmark.note.is_empty() {
            println!("  {}", bookmark.note);
        }
    }
    Ok(())
}

/// `distlib wish create`
pub async fn wish_create(
    paths: &Paths,
    title: String,
    kind: Option<Kind>,
    authors: Vec<String>,
    description: Option<String>,
) -> Result<()> {
    let answer: WishWritten = ask(
        paths,
        "community.wish_create",
        json!({
            "title": title,
            "kind": kind.map(ItemKind::from),
            "authors": authors,
            "description": description,
        }),
    )
    .await?;
    println!("wished      {}  {title}", answer.wish_id);
    Ok(())
}

/// `distlib wish list`
pub async fn wish_list(paths: &Paths, open: bool, fulfilled: bool) -> Result<()> {
    let status = match (open, fulfilled) {
        (true, _) => Some(WishState::Open),
        (_, true) => Some(WishState::Fulfilled),
        _ => None,
    };
    let answer: Wishes = ask(paths, "community.wish_list", json!({ "status": status })).await?;
    if answer.wishes.is_empty() {
        println!("no wishes");
    }
    for wish in &answer.wishes {
        print_wish(wish);
    }
    Ok(())
}

fn print_wish(wish: &WishRecord) {
    println!(
        "{}  {}  [{}]",
        wish.wish_id,
        wish.title.as_deref().unwrap_or("?"),
        match wish.status {
            WishState::Open => "open",
            WishState::Fulfilled => "fulfilled",
        }
    );
    println!("  by {}", wish.creator);
    print_list("  ", wish.authors.as_deref());
    if let Some(description) = &wish.description {
        println!("  {description}");
    }
    for Fulfilment {
        member, item_id, ..
    } in &wish.fulfilled_by
    {
        println!("  fulfilled by {member} with {item_id}");
    }
    for MemberComment { member, comment } in &wish.comments {
        println!("  {member}: {}", comment.as_str());
    }
}

/// `distlib wish comment`. `None` clears this member's comment.
pub async fn wish_comment(paths: &Paths, wish_id: WishId, text: Option<String>) -> Result<()> {
    ask::<WishWritten>(
        paths,
        "community.wish_comment",
        json!({ "wish_id": wish_id, "comment": &text }),
    )
    .await?;
    match text {
        Some(_) => println!("commented on {wish_id}"),
        None => println!("cleared your comment on {wish_id}"),
    }
    Ok(())
}

/// `distlib wish fulfill`
pub async fn wish_fulfill(paths: &Paths, wish_id: WishId, item_id: ItemId) -> Result<()> {
    ask::<WishFulfilled>(
        paths,
        "community.wish_fulfill",
        json!({ "wish_id": wish_id, "item_id": item_id }),
    )
    .await?;
    println!("fulfilled   {wish_id} with {item_id}");
    Ok(())
}

/// `distlib add`'s arguments, gathered rather than passed one by one — nine
/// fields is well past the point where positional parameters stop reading as
/// one thing.
pub struct AddArgs {
    pub files: Vec<std::path::PathBuf>,
    pub kind: Kind,
    pub title: Option<String>,
    pub authors: Vec<String>,
    pub genres: Vec<String>,
    pub series: Option<String>,
    pub series_index: Option<f32>,
    pub year: Option<i32>,
    pub lang: Option<String>,
    pub description: Option<String>,
}

/// `distlib add`
pub async fn add(paths: &Paths, args: AddArgs) -> Result<()> {
    if args.files.is_empty() {
        bail!("give at least one file to add");
    }
    if args.series_index.is_some() && args.series.is_none() {
        bail!("--series-index needs --series to say which series it is an index into");
    }

    // Canonicalised here, not on the node: the API is loopback (§7.1,
    // P1-25), so "this machine" is the same machine either way, but the
    // caller's own working directory is not the node's, and a relative path
    // sent as given would be read relative to whichever one the node
    // happened to start in.
    let files: Vec<std::path::PathBuf> = args
        .files
        .iter()
        .map(|path| {
            std::fs::canonicalize(path)
                .with_context(|| format!("could not find {}", path.display()))
        })
        .collect::<Result<_>>()?;

    let series = args
        .series
        .map(|name| json!({ "name": name, "index": args.series_index }));

    let answer: Added = ask(
        paths,
        "library.add",
        json!({
            "kind": ItemKind::from(args.kind),
            "files": files,
            "title": args.title,
            "authors": args.authors,
            "genres": args.genres,
            "series": series,
            "year": args.year,
            "lang": args.lang,
            "description": args.description,
        }),
    )
    .await?;

    println!(
        "{}{}  {}",
        if answer.created {
            "added       "
        } else {
            "exists      "
        },
        answer.item_id,
        or_untitled(answer.title.as_deref())
    );
    print_under_pledged(answer.under_pledged);
    Ok(())
}

/// `distlib download`
pub async fn download(
    paths: &Paths,
    item_id: ItemId,
    dest: &std::path::Path,
    file: Option<String>,
) -> Result<()> {
    // Canonicalised for the same reason `add` canonicalises its files: the
    // API is loopback, so this is the node's machine too, but it is not the
    // node's working directory — and `--dest .` sent as given would land
    // wherever the node happens to have been started from.
    let dest = std::fs::canonicalize(dest)
        .with_context(|| format!("could not find {}", dest.display()))?;

    let config = load_config(&paths.config_file)?;
    let client = api(paths, &config)?;
    // Watching before asking: the node subscribes this watcher before it
    // answers, so the download's ending cannot happen in a window before
    // anybody was listening for it.
    let events = client.watch().await.map_err(advice)?;
    let started: DownloadStarted = client
        .ask(
            "library.download",
            json!({ "item_id": item_id, "dest": dest, "file": file }),
        )
        .await
        .map_err(advice)?;
    let state = client
        .until_ended(events, started.task_id)
        .await
        .map_err(advice)?;

    let files = written(state.outcome)?;
    println!(
        "downloaded  {item_id}  {}",
        or_untitled(state.title.as_deref())
    );
    for file in files {
        println!(
            "  {}  {}",
            // A file that was already here is said so rather than passed off
            // as a transfer: an operator who expected the group to be asked
            // should be able to tell that it was not.
            match file.from {
                Source::Network => "fetched ",
                Source::Store => "had it  ",
                Source::Destination => "in place",
            },
            file.path.display()
        );
    }
    Ok(())
}

/// The files an ended download wrote — or its error, which is what makes
/// `distlib download` exit non-zero.
fn written(outcome: Outcome) -> Result<Vec<Downloaded>> {
    match outcome {
        Outcome::Finished { files } => Ok(files),
        Outcome::Failed { error } => bail!("the download failed: {error}"),
        Outcome::Running => bail!("the download has not ended"),
    }
}

/// Who has an item, in a phrase: "held here, 2 online", "none online",
/// "online holders unknown".
fn availability(held: bool, providers: Option<usize>) -> String {
    let online = match providers {
        Some(0) => "none online".to_owned(),
        Some(count) => format!("{count} online"),
        None => "online holders unknown".to_owned(),
    };
    if held {
        format!("held here, {online}")
    } else {
        online
    }
}

/// `distlib ticket`
pub async fn ticket(paths: &Paths) -> Result<()> {
    let answer: TicketIssued = ask(paths, "group.ticket", Value::Null).await?;
    println!("{}", answer.ticket);
    println!();
    println!("Send this to somebody you have already admitted with `distlib admit`.");
    println!("It says where the group is, not who may join it — until their");
    println!("`MemberAdded` is committed, a ticket gets them nowhere.");
    Ok(())
}

/// `distlib ui`
///
/// Read from the token file rather than asked of the node: the link is only
/// as good as a running node anyway, and printing it should not need one.
///
/// **This machine's link unless told otherwise.** The node knows the address
/// it listens on, not the one a browser elsewhere reaches it by — a server's
/// name, a reverse proxy's `https://` — so that is `base_url`'s to say.
pub fn ui(paths: &Paths, base_url: Option<&str>) -> Result<()> {
    let config = load_config(&paths.config_file)?;
    if let Some(base_url) = base_url
        && (!(base_url.starts_with("http://") || base_url.starts_with("https://"))
            || base_url.contains('#'))
    {
        bail!("--base-url must be an http:// or https:// address with no `#` in it");
    }
    let token_file = paths.data_dir.api_token_file();
    if !token_file.exists() {
        bail!(
            "no api token at {}; the node writes one the first time it runs",
            token_file.display()
        );
    }
    let token = token::load_or_create(&token_file)?;
    let base_url = match base_url {
        Some(base_url) => base_url.to_owned(),
        None => {
            if config.api.bind_addr.ip().is_unspecified() {
                eprintln!(
                    "this link works on this machine only; for a browser elsewhere, give \
                     `--base-url` the address it reaches this node by"
                );
            }
            page_url(config.api.bind_addr)
        }
    };
    println!("{base_url}#token={}", token.expose_secret());
    Ok(())
}

/// Where a browser on this machine finds the page served at `bind_addr`.
///
/// An unspecified address — `0.0.0.0`, `::` — is where the node listens,
/// not somewhere a browser can go; the loopback of the same family is.
fn page_url(bind_addr: SocketAddr) -> String {
    let ip = match bind_addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    format!("http://{}/", SocketAddr::new(ip, bind_addr.port()))
}

/// `distlib join`
///
/// Writes the ticket's directions into this node's configuration and stops
/// there. Starting the node is a separate step on purpose: `join` is a
/// configuration change, and a command that silently began serving would be a
/// surprising thing to have run.
pub fn join(paths: &Paths, ticket: &str) -> Result<()> {
    let ticket: Ticket = ticket.parse()?;
    let mut config = load_config(&paths.config_file)?;

    // Refuse rather than overwrite: this node already follows a log, and
    // replacing its bootstrap set with another group's would leave it enforcing
    // one membership while fetching another.
    if let Some(existing) = stored_membership(paths)?.and_then(|m| m.group_id())
        && existing != ticket.group
    {
        bail!(
            "this node already belongs to group {existing}; joining {} would mean starting \
             over, so delete {} first if that is what you want",
            ticket.group,
            paths.data_dir.root().display()
        );
    }

    config.net.relay_mode = ticket.relay_mode;
    config.net.relay_urls = ticket.relay_urls;
    config.consensus.core = ticket
        .core
        .iter()
        .map(|(member, addr)| CoreMember {
            member: *member,
            // The log carries the names; this list only has to be reachable.
            name: String::new(),
            addrs: addr.direct.iter().copied().collect(),
            relay: addr.relay.clone(),
        })
        .collect();

    // Rendered rather than patched. The starter renderer is the one place that
    // knows how to write every field with its explanation, and patching a
    // section into a file by hand is how the two shapes drift apart.
    std::fs::write(&paths.config_file, config.to_starter_toml())
        .with_context(|| format!("could not write {}", paths.config_file.display()))?;

    println!("group       {}", ticket.group);
    println!("core        {} node(s)", config.consensus.core.len());
    println!("wrote       {}", paths.config_file.display());
    println!();
    println!("Start the node with `distlib run` and it will fetch the log.");
    Ok(())
}

/// `distlib members`
pub async fn members(paths: &Paths) -> Result<()> {
    // The running node first, its database second. Only one of the two can
    // answer at a time — the node holds the database exclusively — so this
    // works whether or not it is up, which is the whole point of asking twice.
    let listing = match ask::<Members>(paths, "group.members", Value::Null).await {
        Ok(answer) => Listing::from(answer),
        Err(error) => {
            tracing::debug!(?error, "the api did not answer; reading the database");
            stored_members(paths)?
        }
    };

    let Some(group) = &listing.group else {
        println!("no group yet — found one with `distlib run --found-group`");
        return Ok(());
    };
    println!("group       {group}");
    println!(
        "members     {} ({} core)",
        listing.members.len(),
        listing.members.iter().filter(|member| member.core).count()
    );
    for member in &listing.members {
        println!("{}", member_line(member));
    }
    Ok(())
}

/// What a running node says about itself.
fn print_live_status(live: &NodeStatus) {
    // First, so it is not lost among the lines that look healthy.
    if let Some(upgrade_required) = live.upgrade_required {
        println!("{}", upgrade_required_warning(upgrade_required));
    }
    match live.group {
        Some(group) => println!("group       {group}"),
        None => println!("group       none yet"),
    }
    println!(
        "members     {} ({} core)",
        live.members,
        live.core_group.len()
    );
    println!(
        "role        {}",
        if live.core { "core member" } else { "member" }
    );
    // Only a voter has a Raft role; a follower says how far it has read.
    match live.raft {
        Some(state) => {
            println!("Raft role   {state:?}");
            if let Some(leader) = live.leader {
                println!("Raft leader {leader}");
            }
        }
        None => println!(
            "follows     the log to index {}",
            live.followed_upto.unwrap_or(0)
        ),
    }
    if live.pending > 0 {
        println!(
            "pending     {} awaiting approval — see `distlib pending`",
            live.pending
        );
    }
    let lines = [
        live.settings.as_ref().and_then(settings_lines),
        live.protocol.as_ref().map(protocol_lines),
        live.custody.as_ref().map(custody_line),
        pins_lines(live.pins),
        repairs_lines(live.repairs),
        checks_line(live.checks, SystemTime::now()),
        Some(storage_line(&live.storage)),
        unpublished_own_warning(live.storage.unpublished_own_items.unwrap_or(0)),
        read_model_line(live.read_model),
    ];
    for line in lines.into_iter().flatten() {
        println!("{line}");
    }
    println!("node        running");
}

/// What this node's files say, when the node itself is not up to answer.
fn print_stored_status(paths: &Paths, me: MemberId) {
    match stored_membership(paths) {
        Ok(membership) => {
            let membership = membership.unwrap_or_default();
            if print_group(&membership) {
                let role = if membership.is_core(&me) {
                    "core member"
                } else if membership.is_member(&me) {
                    "member"
                } else {
                    "not a member of this group"
                };
                println!("role        {role}");
                if let Some(lines) = settings_lines(membership.settings()) {
                    println!("{lines}");
                }
            } else {
                println!("group       none yet");
            }
        }
        Err(error) => {
            // Reaching here means neither source answered: the api is down and
            // the database will not open. Almost always a stale lock or a
            // half-written directory, and the chain beneath says so three
            // times, so keep the line readable and log the detail.
            tracing::debug!(?error, "could not read the membership");
            println!("group       unavailable — could not read the database");
        }
    }
    println!("node        not running");
}

/// A membership, however it was obtained.
#[derive(Default)]
struct Listing {
    group: Option<GroupId>,
    members: Vec<Listed>,
}

struct Listed {
    name: String,
    core: bool,
    /// Only a running node works it out.
    coverage: Option<MemberCoverage>,
    /// Failed by at least two probers (D12). Only a running node knows.
    red: bool,
}

impl From<Members> for Listing {
    fn from(answer: Members) -> Self {
        Self {
            group: answer.group,
            members: answer.members.iter().map(Listed::from).collect(),
        }
    }
}

impl From<&Member> for Listed {
    fn from(member: &Member) -> Self {
        Self {
            name: named(&member.member.to_string(), &member.name),
            core: member.core,
            coverage: member.coverage,
            red: member.red,
        }
    }
}

/// The membership as this node's database has it.
fn stored_members(paths: &Paths) -> Result<Listing> {
    let membership = stored_membership(paths)?.unwrap_or_default();
    Ok(Listing {
        group: membership.group_id(),
        members: membership
            .members()
            .map(|member| Listed {
                name: display(member),
                core: membership.is_core(&member.member_id),
                coverage: None,
                red: false,
            })
            .collect(),
    })
}

/// One member's line in `distlib members`.
fn member_line(member: &Listed) -> String {
    format!(
        "  {}{}{}{}",
        member.name,
        if member.core { "  core" } else { "" },
        coverage_clause(member.coverage),
        if member.red {
            "  red: failed probes by two or more members"
        } else {
            ""
        }
    )
}

/// A member's coverage (D10) as a clause: none while it is not judged or
/// has nothing to hold of what this node holds.
fn coverage_clause(coverage: Option<MemberCoverage>) -> String {
    coverage
        .filter(|coverage| coverage.expected > 0)
        .map(
            |MemberCoverage {
                 expected,
                 announced,
             }| { format!("  coverage {announced} of {expected}") },
        )
        .unwrap_or_default()
}

/// `distlib status`
pub async fn status(paths: &Paths, online: bool) -> Result<()> {
    println!("data dir    {}", paths.data_dir.root().display());
    println!("config      {}", display_path(&paths.config_file));

    let key_file = paths.secret_key_file();
    if !key_file.exists() {
        println!("identity    not initialised — run `distlib init`");
        return Ok(());
    }

    let config = load_config(&paths.config_file)?;
    let secret = load_secret_key(&key_file)?;
    let me = member_id(&secret);

    println!("identity    {me}");
    println!("relay mode  {:?}", config.net.relay_mode);
    println!("core seed   {} member(s)", config.consensus.core.len());

    // The running node knows more than its database does — it can say which
    // Raft state it is in and who the leader is — so ask it first and read the
    // files only when nothing answers.
    match ask::<NodeStatus>(paths, "node.status", Value::Null).await {
        Ok(live) => print_live_status(&live),
        Err(error) => {
            tracing::debug!(?error, "the api did not answer; reading the database");
            print_stored_status(paths, me);
        }
    }

    if online {
        let (_writer, allowed) = allowlist(me, config.consensus.core.iter().map(|c| c.member));
        let endpoint = match build_endpoint(
            secret,
            &config.net,
            AllowlistHooks::new(allowed),
            distlib_consensus::alpns(),
        )
        .await
        {
            Ok(endpoint) => endpoint,
            // Binding a pinned port fails while the node holds it — which is
            // the normal state now that core nodes pin one. Say so instead of
            // discarding everything printed above.
            Err(error) => {
                tracing::debug!(?error, "could not bind for --online");
                println!(
                    "address    unavailable — {} is already bound",
                    config.net.bind_addr_v4
                );
                return Ok(());
            }
        };
        // Bounded, because "online" means a relay has been reached and with
        // `relay_mode = "disabled"` there is no relay to reach — the wait would
        // never end. The direct addresses are known either way.
        if tokio::time::timeout(ONLINE_TIMEOUT, endpoint.online())
            .await
            .is_err()
        {
            println!("address     (no relay reached; direct addresses only)");
        }
        let addr = endpoint.addr();
        for transport in &addr.addrs {
            println!("address     {transport:?}");
        }
        endpoint.close().await;
    }
    Ok(())
}

/// `distlib ping`
pub async fn ping(
    paths: &Paths,
    member: MemberId,
    addrs: Vec<SocketAddr>,
    relay: Option<String>,
    payload: &str,
    timeout: Duration,
) -> Result<()> {
    let config = load_config(&paths.config_file)?;
    let secret = load_or_create_secret_key(&paths.secret_key_file())?;
    let me = member_id(&secret);

    // The target is allowed whether or not it is in the config: naming a member
    // on the command line is the consent the allowlist exists to record, and a
    // ping that refused to dial the id it was handed would be useless for
    // exactly the case it is for — checking whether someone is reachable before
    // they are in a group with you.
    let seed = config
        .consensus
        .core
        .iter()
        .map(|core| core.member)
        .chain(std::iter::once(member));
    let (_writer, allowed) = allowlist(me, seed);
    let endpoint = build_endpoint(
        secret,
        &config.net,
        AllowlistHooks::new(allowed),
        distlib_net::alpn::registered(),
    )
    .await?;

    let result = ping::ping_with_timeout(
        &endpoint,
        target_addr(member, addrs, relay)?,
        payload.as_bytes(),
        timeout,
    )
    .await;
    endpoint.close().await;

    let echo = result.with_context(|| format!("ping to {member} failed"))?;
    println!("{}", String::from_utf8_lossy(&echo));
    Ok(())
}

/// Founds the group described by `[consensus] core`.
///
/// The founders' addresses come from configuration rather than from the log,
/// because the log is what they are needed to fetch — see
/// [`distlib_core::ConsensusConfig::core`].
async fn found(
    node: &MembershipNode,
    config: &Config,
    secret: &SecretKey,
    me: MemberId,
) -> Result<()> {
    if node.membership().group_id().is_some() {
        bail!("this node is already in a group; founding again would abandon it");
    }

    // Founding writes this node's address into the log, and every other founder
    // dials what is written there. An OS-chosen port is a different port after
    // the next restart, and nothing rewrites the entry.
    if config.net.bind_addr_v4.port() == 0 {
        tracing::warn!(
            "bind_addr_v4 has no fixed port; the address recorded for this node in the \
             founding entry will be wrong after a restart"
        );
    }

    // The founding entry is what every other founder, and every ticket, dials:
    // wait, bounded, for the home relay, so this node's entry carries one.
    if config.net.relay_mode != RelayMode::Disabled
        && tokio::time::timeout(ONLINE_TIMEOUT, node.endpoint().online())
            .await
            .is_err()
    {
        tracing::warn!(
            "no relay reached within {ONLINE_TIMEOUT:?}; this node's founding entry carries \
             a relay only if [consensus] core gives one"
        );
    }

    if config.consensus.core.is_empty() {
        tracing::info!("no core group configured; founding with this node alone");
    }
    let founders = founders(&config.consensus.core, me, || local_addr(node.endpoint()))?;

    let names: Vec<_> = founders
        .iter()
        .map(|(founder, _)| named(&founder.member_id.to_string(), &founder.display_name))
        .collect();
    tracing::info!(founders = names.join(", "), "founding the group");
    let settings = config.group.clone().unwrap_or_default();
    node.init_group(founders, settings, secret).await?;
    Ok(())
}

/// The founding members, from the configured core group.
///
/// `mine` supplies this node's own address, and is only called if it is needed:
/// an empty core group means founding alone, and a core entry for this node that
/// states no address means using what we actually bound to rather than making
/// the operator repeat it.
fn founders(
    core: &[CoreMember],
    me: MemberId,
    mine: impl Fn() -> NodeAddr,
) -> Result<Vec<(MemberProfile, NodeAddr)>> {
    if core.is_empty() {
        return Ok(vec![(profile(me, String::new()), mine())]);
    }
    if !core.iter().any(|member| member.member == me) {
        bail!(
            "[consensus] core does not list this node ({me}); a founder has to be one of \
             the founding members"
        );
    }

    Ok(core
        .iter()
        .map(|member| {
            // A configured relay stays: only the direct addresses are missing.
            let addr = if member.member == me && member.addrs.is_empty() {
                let bound = mine();
                NodeAddr {
                    relay: member.relay.clone().or(bound.relay),
                    ..bound
                }
            } else {
                member.addr()
            };
            (profile(member.member, member.name.clone()), addr)
        })
        .collect())
}

/// Starts the local API.
///
/// The token is created on first run rather than at `init`, so a data
/// directory made before this existed grows one when it is next started.
async fn serve_api(paths: &Paths, config: &Config, api: Api) -> Result<Server> {
    let token_file = paths.data_dir.api_token_file();
    let token = token::load_or_create(&token_file)?;

    let server = distlib_api::serve(config.api.bind_addr, api, token)
        .await
        .with_context(|| {
            format!(
                "could not serve the api on {}; a second node on this machine needs its own \
                 `[api] bind_addr`, just as it needs its own `[net] bind_addr_v4`",
                config.api.bind_addr
            )
        })?;

    // Bound somewhere other than loopback, the token is the only thing between
    // the network and this node's membership, and there is no TLS in front of
    // it. Serving remotely is a legitimate thing to want — a node on a server
    // or in a container — so this warns rather than refuses.
    if !server.addr().ip().is_loopback() {
        tracing::warn!(
            addr = %server.addr(),
            "the api is not on loopback and has no tls; put it behind a reverse proxy"
        );
    }

    // The address, never the token: it is a secret, and it is one command away
    // for anyone entitled to it — `distlib ui` prints the signed-in link.
    tracing::info!(
        addr = %server.addr(),
        ui = %page_url(server.addr()),
        token = %token_file.display(),
        "local api listening; `distlib ui` prints a link that signs the browser in"
    );
    Ok(server)
}

/// This node's own dialable address.
///
/// From `addr()` rather than `bound_sockets()`, which is the difference between
/// an address a peer can use and one it cannot: a node bound to `0.0.0.0:11204`
/// reports exactly that as its bound socket, and no peer can dial a wildcard.
/// `addr()` resolves it to the machine's actual interface addresses, and does so
/// immediately — there is nothing to wait for.
///
/// The relay comes from `home_relay_status` instead, because `addr()` carries a
/// relay only once one has been established, which takes a moment and never
/// happens with `relay_mode = "disabled"`.
fn local_addr(endpoint: &Endpoint) -> NodeAddr {
    NodeAddr {
        relay: endpoint
            .home_relay_status()
            .get()
            .first()
            .map(|relay| relay.url().to_string()),
        direct: endpoint
            .addr()
            .addrs
            .into_iter()
            .filter_map(|addr| match addr {
                TransportAddr::Ip(socket) => Some(socket),
                _ => None,
            })
            .collect(),
    }
}

/// A founding member's profile; it pledges afterwards, with `distlib pledge`.
fn profile(member_id: MemberId, display_name: String) -> MemberProfile {
    MemberProfile {
        member_id,
        display_name,
    }
}

/// Logs the membership on every change, for as long as the node runs.
async fn report_membership(mut memberships: tokio::sync::watch::Receiver<MembershipState>) {
    loop {
        // Read before waiting, so the membership a node restarts with is
        // reported at once rather than at the next change — which for a settled
        // group could be never.
        let membership = memberships.borrow_and_update().clone();
        if let Some(group) = membership.group_id() {
            tracing::info!(
                %group,
                members = membership.len(),
                core = membership.core().len(),
                who = render(&membership),
                "membership"
            );
        }

        if memberships.changed().await.is_err() {
            tracing::error!("membership channel closed");
            return;
        }
    }
}

/// The membership held on disk, or `None` if this node has no database yet.
///
/// An error here is usually not corruption: redb takes an exclusive lock on the
/// file, so a second process cannot open it even to read while `distlib run`
/// holds it.
fn stored_membership(paths: &Paths) -> Result<Option<MembershipState>> {
    let path = paths.raft_db();
    if !path.exists() {
        return Ok(None);
    }
    paths.data_dir.check_format()?;
    let store = StateMachineStore::open(&path).with_context(|| {
        format!(
            "could not open {}; a running `distlib run` holds it exclusively",
            path.display()
        )
    })?;
    Ok(Some(store.membership()))
}

/// The group line and the member count, shared by `members` and `status`.
///
/// Returns whether there was a group to describe.
fn print_group(membership: &MembershipState) -> bool {
    let Some(group) = membership.group_id() else {
        return false;
    };
    println!("group       {group}");
    println!(
        "members     {} ({} core)",
        membership.len(),
        membership.core().len()
    );
    println!("protocol    {}", membership.protocol());
    true
}

/// The group protocol (5d-7), and, once this build speaks a newer one, what
/// raising to it waits for.
fn protocol_lines(protocol: &ProtocolStatus) -> String {
    let ProtocolStatus {
        group,
        supported,
        core_not_speaking_next: waiting,
    } = protocol;
    if supported <= group {
        return format!("protocol    {group}");
    }
    let next = group + 1;
    let raise = if waiting.is_empty() {
        format!("every core member speaks {next}: raise it with `distlib raise-protocol`")
    } else {
        let waiting: Vec<String> = waiting
            .iter()
            .map(|member| member.to_string().chars().take(12).collect())
            .collect();
        format!(
            "raising to {next} waits for core members {}",
            waiting.join(", ")
        )
    };
    format!("protocol    {group}; this node speaks up to {supported}\n            {raise}")
}

/// Why this node stopped following the log (5d-8).
fn upgrade_required_warning(upgrade_required: UpgradeRequired) -> String {
    let (why, at) = match upgrade_required {
        UpgradeRequired::Protocol { group, at } => (
            format!("the group speaks protocol {group}, which this build does not"),
            at,
        ),
        UpgradeRequired::SpokeNewer { protocol, at } => (
            format!(
                "this node said it speaks protocol {protocol}, which this build does not: a newer build ran it before"
            ),
            at,
        ),
        UpgradeRequired::Undecodable { at } => (
            "the core nodes send log entries this build cannot read".to_owned(),
            at,
        ),
    };
    format!(
        "UPGRADE REQUIRED: {why}.\n            \
         This node stopped following the log at index {at}; upgrade distlib to resume."
    )
}

/// The group's settings, one `key = value` line each, as `[group]` spells
/// them.
fn settings_lines(settings: &impl Serialize) -> Option<String> {
    let settings = serde_json::to_value(settings).ok()?;
    let lines: Vec<String> = settings
        .as_object()?
        .iter()
        .enumerate()
        .map(|(index, (key, value))| {
            let label = if index == 0 { "settings" } else { "" };
            format!("{label:<12}{key} = {value}")
        })
        .collect();
    Some(lines.join("\n"))
}

/// This node's custody and the group's load.
fn custody_line(custody: &CustodyStatus) -> String {
    let load = custody.load_factor.map_or_else(
        || "none".to_owned(),
        |load| format!("{:.0} %", load * 100.0),
    );
    format!(
        "custody     {} items, {} bytes{}; group load {load}",
        custody.items,
        custody.bytes,
        past_the_pledge(custody)
    )
}

/// Custody past this node's pledge, which it keeps all the same, as a
/// clause: none while custody fits.
fn past_the_pledge(custody: &CustodyStatus) -> String {
    if custody.bytes <= custody.pledge_bytes {
        return String::new();
    }
    format!(", past the pledge of {} bytes", custody.pledge_bytes)
}

/// Where the items this node keeps stand, and a warning if custody waits for
/// room. None while it keeps nothing.
fn pins_lines(pins: PinCounts) -> Option<String> {
    if pins == PinCounts::default() {
        return None;
    }
    let PinCounts {
        queued,
        fetching,
        failed,
        waiting_for_room,
        kept,
        releasing,
    } = pins;
    let line = format!(
        "pins        {kept} kept, {fetching} fetching, {queued} queued, {failed} failed, \
         {waiting_for_room} waiting for room, {releasing} releasing"
    );
    Some(match waiting_for_room_warning(waiting_for_room) {
        Some(warning) => format!("{line}\n{warning}"),
        None => line,
    })
}

/// Damaged copies found and put right, and a warning while any waits. None
/// before any was found.
fn repairs_lines(repairs: RepairCounts) -> Option<String> {
    if repairs == RepairCounts::default() {
        return None;
    }
    let RepairCounts { damaged, repaired } = repairs;
    let line = format!("repairs     {damaged} damaged, {repaired} repaired");
    Some(if damaged > 0 {
        format!(
            "{line}\nWARNING     {damaged} damaged copies are withheld and kept until a member \
             serves one that verifies"
        )
    } else {
        line
    })
}

/// A warning when the read model is behind the catalogue: its projection
/// stopped, or items did not project (6g-3). None while it is in step.
fn read_model_line(read_model: ReadModelStatus) -> Option<String> {
    if read_model.stopped {
        return Some(
            "WARNING     the read model stopped following the catalogue; restart the node"
                .to_owned(),
        );
    }
    match read_model.items_not_projected {
        0 => None,
        items => Some(format!(
            "WARNING     {items} item(s) did not project into the read model; the node's log \
             says why, and `distlib admin reindex` tries them again"
        )),
    }
}

/// How long ago the last whole pass of the checks of kept copies ended, and
/// the one under way began. None before the first began.
fn checks_line(checks: ChecksStatus, now: SystemTime) -> Option<String> {
    let seconds_ago = |micros| {
        let at = UNIX_EPOCH + Duration::from_micros(micros);
        now.duration_since(at).unwrap_or_default().as_secs()
    };
    let started = seconds_ago(checks.pass_started_at?);
    let finished = checks.last_pass_finished_at.map_or_else(
        || "none finished yet".to_owned(),
        |micros| format!("last finished {} s ago", seconds_ago(micros)),
    );
    Some(format!(
        "checks      a pass began {started} s ago, {finished}"
    ))
}

/// The warning for custody that does not fit within the storage limit, if
/// any waits.
fn waiting_for_room_warning(waiting: usize) -> Option<String> {
    (waiting > 0).then(|| {
        format!(
            "WARNING     {waiting} items this node is custodian of wait for room within the \
             storage limit, each a copy short; raise `[storage] limit_bytes`"
        )
    })
}

/// The bytes this node keeps, by reason, or that they are still being
/// counted, as they are for a while after a start; and its limit if it has
/// one.
fn storage_line(storage: &StorageStatus) -> String {
    let limit = storage
        .limit_bytes
        .map_or_else(|| "no limit".to_owned(), |limit| format!("limit {limit}"));
    let StorageStatus {
        own_bytes: Some(own),
        custody_bytes: Some(custody),
        emergency_bytes: Some(emergency),
        cache_bytes: Some(cache),
        ..
    } = storage
    else {
        return format!("storage     counting…; {limit}");
    };
    let over = if storage.mandatory_over_limit {
        " — what is not cache is over the limit on its own"
    } else {
        ""
    };
    format!(
        "storage     {own} own, {custody} custody, {emergency} emergency, {cache} cache bytes; \
         {limit}{over}"
    )
}

/// The warning for own items the catalogue lacks, whose files are kept, if
/// there are any (#225).
fn unpublished_own_warning(items: usize) -> Option<String> {
    (items > 0).then(|| {
        format!(
            "WARNING     {items} own items the catalogue lacks keep their files: an add that \
             stopped before it was written, or a catalogue lost or restored in part"
        )
    })
}

/// One member, named if they have a name.
fn display(member: &MemberRecord) -> String {
    named(&member.member_id.to_string(), &member.display_name)
}

/// `name (id)`, or just the id for a member with no name.
fn named(id: &str, name: &str) -> String {
    if name.is_empty() {
        id.to_owned()
    } else {
        format!("{name} ({id})")
    }
}

fn render(membership: &MembershipState) -> String {
    membership
        .members()
        .map(display)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Assembles the address to dial from whatever the caller supplied.
///
/// With neither `--addr` nor `--relay`, the address carries only the member id
/// and the endpoint's address lookup has to find it — which works with the
/// default relay mode and not at all without it.
fn target_addr(
    member: MemberId,
    addrs: Vec<SocketAddr>,
    relay: Option<String>,
) -> Result<EndpointAddr> {
    let mut addr = EndpointAddr::new(member.endpoint_id());
    for socket in addrs {
        addr = addr.with_ip_addr(socket);
    }
    if let Some(url) = relay {
        let parsed: RelayUrl = url
            .parse()
            .with_context(|| format!("{url} is not a valid relay url"))?;
        addr = addr.with_relay_url(parsed);
    }
    Ok(addr)
}

fn load_config(path: &Path) -> Result<Config> {
    Config::load(path).with_context(|| format!("could not load {}", path.display()))
}

fn display_path(path: &Path) -> String {
    if path.exists() {
        path.display().to_string()
    } else {
        format!("{} (absent, using defaults)", path.display())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;

    #[test]
    fn an_under_pledged_answer_warns_with_the_pledge_needed() {
        let warning = under_pledged_warning(UnderPledged {
            pledge_bytes: 100,
            required_pledge_bytes: 120,
            refused_above_bytes: 200,
        });
        assert!(warning.contains("done even so"), "{warning}");
        assert!(warning.contains("pledges 100 bytes"), "{warning}");
        assert!(
            warning.contains("more than 200 will be refused"),
            "{warning}"
        );
        assert!(warning.contains("`distlib pledge 120`"), "{warning}");
    }

    #[test]
    fn a_pledge_that_weighs_nothing_warns_and_one_that_weighs_or_withdraws_does_not() {
        let warning = weighs_nothing_warning(5, 0).expect("a pledge weighing nothing warns");
        assert!(warning.contains("weighs nothing"), "{warning}");
        assert!(warning.contains("weight_step_bytes"), "{warning}");
        assert_eq!(weighs_nothing_warning(5, 5), None);
        assert_eq!(weighs_nothing_warning(0, 0), None);
    }

    #[test]
    fn the_protocol_says_what_a_raise_waits_for_only_once_this_build_speaks_more() {
        let protocol = |supported, waiting: &[MemberId]| {
            protocol_lines(&ProtocolStatus {
                group: 1,
                supported,
                core_not_speaking_next: waiting.to_vec(),
            })
        };
        let carol = an_id(3);
        let short_id: String = carol.to_string().chars().take(12).collect();

        assert_eq!(protocol(1, &[carol]), "protocol    1");
        assert_eq!(
            protocol(2, &[carol]),
            format!(
                "protocol    1; this node speaks up to 2\n            \
                 raising to 2 waits for core members {short_id}"
            )
        );
        assert_eq!(
            protocol(2, &[]),
            "protocol    1; this node speaks up to 2\n            \
             every core member speaks 2: raise it with `distlib raise-protocol`"
        );
    }

    #[test]
    fn upgrade_required_says_why_and_where_the_node_stopped() {
        assert_eq!(
            upgrade_required_warning(UpgradeRequired::Protocol { group: 2, at: 7 }),
            "UPGRADE REQUIRED: the group speaks protocol 2, which this build does not.\n            \
             This node stopped following the log at index 7; upgrade distlib to resume."
        );
        let warning = upgrade_required_warning(UpgradeRequired::Undecodable { at: 7 });
        assert!(warning.contains("cannot read"), "{warning}");
        let warning = upgrade_required_warning(UpgradeRequired::SpokeNewer { protocol: 2, at: 7 });
        assert!(
            warning.contains("this node said it speaks protocol 2"),
            "{warning}"
        );
    }

    #[test]
    fn custody_waiting_for_room_warns_only_when_some_waits() {
        let warning = waiting_for_room_warning(2).expect("two waiting warn");
        assert!(warning.contains("2 items"), "{warning}");
        assert_eq!(waiting_for_room_warning(0), None);
    }

    #[test]
    fn storage_is_said_to_be_counted_until_it_is() {
        let storage = |bytes| {
            storage_line(&StorageStatus {
                limit_bytes: NonZeroU64::new(900),
                own_bytes: bytes,
                custody_bytes: bytes,
                emergency_bytes: bytes,
                cache_bytes: bytes,
                ..StorageStatus::default()
            })
        };
        assert_eq!(storage(None), "storage     counting…; limit 900");
        assert_eq!(
            storage(Some(7)),
            "storage     7 own, 7 custody, 7 emergency, 7 cache bytes; limit 900"
        );
    }

    #[test]
    fn unpublished_own_items_warn_only_when_there_are_any() {
        let warning = unpublished_own_warning(2).expect("two warn");
        assert!(warning.contains("2 own items"), "{warning}");
        assert_eq!(unpublished_own_warning(0), None);
    }

    #[test]
    fn pins_are_a_line_once_anything_is_kept_and_warn_when_custody_waits_for_room() {
        assert_eq!(pins_lines(PinCounts::default()), None);
        assert_eq!(
            pins_lines(PinCounts {
                kept: 3,
                failed: 1,
                ..PinCounts::default()
            })
            .as_deref(),
            Some(
                "pins        3 kept, 0 fetching, 0 queued, 1 failed, 0 waiting for room, \
                 0 releasing"
            )
        );
        let waiting = pins_lines(PinCounts {
            waiting_for_room: 2,
            ..PinCounts::default()
        })
        .expect("two waiting");
        let warning = waiting_for_room_warning(2).expect("two waiting warn");
        assert!(waiting.ends_with(&format!("\n{warning}")), "{waiting}");
    }

    #[test]
    fn repairs_are_a_line_once_any_was_found_and_warn_while_any_waits() {
        let lines = |damaged, repaired| repairs_lines(RepairCounts { damaged, repaired });
        assert_eq!(lines(0, 0), None);
        assert_eq!(
            lines(0, 2).as_deref(),
            Some("repairs     0 damaged, 2 repaired")
        );
        let waiting = lines(1, 0).expect("one waits");
        assert!(
            waiting.starts_with("repairs     1 damaged, 0 repaired\nWARNING     1 damaged"),
            "{waiting}"
        );
    }

    #[test]
    fn a_read_model_behind_the_catalogue_is_a_warning() {
        let line = |stopped, items_not_projected| {
            read_model_line(ReadModelStatus {
                stopped,
                items_not_projected,
            })
        };
        assert_eq!(line(false, 0), None);
        assert!(
            line(false, 2)
                .expect("two items warn")
                .starts_with("WARNING     2 item(s) did not project")
        );
        assert!(
            line(true, 0)
                .expect("a stopped projection warns")
                .contains("stopped following")
        );
    }

    #[test]
    fn checks_are_a_line_once_a_pass_began_saying_how_long_ago() {
        let now = UNIX_EPOCH + Duration::from_secs(1_000);
        let line = |started: Option<u64>, finished: Option<u64>| {
            let micros = |secs| secs * 1_000_000;
            let checks = ChecksStatus {
                pass_started_at: started.map(micros),
                last_pass_finished_at: finished.map(micros),
            };
            checks_line(checks, now)
        };
        assert_eq!(line(None, None), None);
        assert_eq!(
            line(Some(990), None).as_deref(),
            Some("checks      a pass began 10 s ago, none finished yet")
        );
        assert_eq!(
            line(Some(990), Some(900)).as_deref(),
            Some("checks      a pass began 10 s ago, last finished 100 s ago")
        );
    }

    #[test]
    fn settings_are_one_per_line_labelled_once() {
        assert_eq!(
            settings_lines(&json!({ "cap_bytes": 5, "replicas": 3 })).as_deref(),
            Some("settings    cap_bytes = 5\n            replicas = 3")
        );
    }

    #[test]
    fn custodians_are_a_line_only_once_there_are_any() {
        let dave = an_id(4);
        let names = names_of(&[(dave, "dave")]);
        assert_eq!(
            custodians_line(Some(&[dave]), &names),
            Some(format!("custodians  dave ({dave})"))
        );
        assert_eq!(custodians_line(Some(&[]), &names), None);
        assert_eq!(custodians_line(None, &names), None);
    }

    /// Without relays there is none to wait for: founding goes ahead at once,
    /// not after [`ONLINE_TIMEOUT`].
    #[tokio::test]
    async fn founding_without_relays_does_not_wait_for_one() {
        let dir = tempfile::TempDir::new().expect("a temporary directory");
        let secret = SecretKey::generate();
        let mut config = Config::default();
        config.net.bind_addr_v4 = "127.0.0.1:0".parse().expect("a literal address");
        config.net.relay_mode = RelayMode::Disabled;
        config.consensus.core = vec![configured(member_id(&secret), &[])];
        let runtime = Runtime::start(&secret, &config, &DataDir::new(dir.path()))
            .await
            .expect("a runtime starts");

        let founding = tokio::time::timeout(
            ONLINE_TIMEOUT,
            found(runtime.node(), &config, &secret, member_id(&secret)),
        )
        .await;

        runtime.shutdown().await;
        founding
            .expect("founding waited for a relay")
            .expect("founding alone succeeds");
    }

    #[test]
    fn a_live_member_carries_its_coverage_when_judged() {
        let carol = an_id(3);
        let line = |name: &str, coverage, red| {
            member_line(&Listed::from(&Member {
                coverage,
                red,
                ..member(carol, name)
            }))
        };
        let coverage = MemberCoverage {
            expected: 4,
            announced: 3,
        };
        assert_eq!(
            line("carol", Some(coverage), false),
            format!("  carol ({carol})  coverage 3 of 4")
        );
        assert_eq!(line("", None, false), format!("  {carol}"));
        assert_eq!(
            line("", None, true),
            format!("  {carol}  red: failed probes by two or more members")
        );
    }

    #[test]
    fn an_item_names_its_members_and_gives_the_id_of_one_it_does_not_know() {
        let [dave, erin, unknown] = [4, 5, 6].map(an_id);
        let names = names_of(&[(dave, "dave"), (erin, "erin")]);
        assert_eq!(names.named(&dave), format!("dave ({dave})"));
        assert_eq!(names.named(&unknown), unknown.to_string());
        assert_eq!(
            names.join(&[erin, dave]),
            format!("erin ({erin}), dave ({dave})")
        );
    }

    /// A member as `group.members` lists it, with nothing to say about it.
    fn member(member: MemberId, name: &str) -> Member {
        Member {
            member,
            name: name.to_owned(),
            pledge_bytes: 0,
            required_pledge_bytes: 0,
            core: false,
            coverage: None,
            red: false,
        }
    }

    fn names_of(members: &[(MemberId, &str)]) -> MemberNames {
        MemberNames::of(Members {
            members: members.iter().map(|(id, name)| member(*id, name)).collect(),
            ..Members::default()
        })
    }

    #[test]
    fn coverage_is_a_clause_only_when_there_is_something_to_cover() {
        let coverage = |expected, announced| {
            Some(MemberCoverage {
                expected,
                announced,
            })
        };
        assert_eq!(coverage_clause(coverage(4, 3)), "  coverage 3 of 4");
        assert_eq!(coverage_clause(coverage(4, 4)), "  coverage 4 of 4");
        assert_eq!(coverage_clause(coverage(0, 0)), "");
        assert_eq!(coverage_clause(None), "");
    }

    #[test]
    fn custody_past_the_pledge_is_a_clause_only_when_it_is_past() {
        let custody = |bytes| CustodyStatus {
            items: 1,
            bytes,
            pledge_bytes: 200,
            load_factor: None,
        };
        assert_eq!(
            past_the_pledge(&custody(300)),
            ", past the pledge of 200 bytes"
        );
        assert_eq!(past_the_pledge(&custody(200)), "");
    }

    #[test]
    fn a_page_url_is_somewhere_a_browser_can_go() {
        assert_eq!(
            page_url("0.0.0.0:11280".parse().expect("a literal address")),
            "http://127.0.0.1:11280/"
        );
        assert_eq!(
            page_url("[::]:11280".parse().expect("a literal address")),
            "http://[::1]:11280/"
        );
        assert_eq!(
            page_url("192.168.1.5:8080".parse().expect("a literal address")),
            "http://192.168.1.5:8080/"
        );
    }

    #[test]
    fn availability_is_one_phrase() {
        for (held, providers, phrase) in [
            (true, Some(2), "held here, 2 online"),
            (false, Some(1), "1 online"),
            (false, Some(0), "none online"),
            (true, None, "held here, online holders unknown"),
        ] {
            assert_eq!(availability(held, providers), phrase);
        }
    }

    #[test]
    fn a_download_that_failed_in_the_background_is_a_failed_command() {
        // The refusals `acceptance.rs` checks are all answered before the
        // task exists; this is the one path they never reach.
        let error = written(Outcome::Failed {
            error: "nobody had it".to_owned(),
        })
        .expect_err("a failed download is a failed command");
        assert!(error.to_string().contains("nobody had it"), "{error}");
        assert!(matches!(
            written(Outcome::Finished { files: Vec::new() }),
            Ok(files) if files.is_empty()
        ));
    }

    fn an_id(byte: u8) -> MemberId {
        MemberId::from(iroh::SecretKey::from_bytes(&[byte; 32]).public())
    }

    fn bound() -> NodeAddr {
        NodeAddr {
            relay: None,
            direct: ["127.0.0.1:11204".parse().expect("a literal address")]
                .into_iter()
                .collect(),
        }
    }

    fn configured(member: MemberId, addrs: &[&str]) -> CoreMember {
        CoreMember {
            member,
            name: "someone".to_owned(),
            addrs: addrs
                .iter()
                .map(|addr| addr.parse().expect("a literal address"))
                .collect(),
            relay: None,
        }
    }

    #[tokio::test]
    async fn a_founder_never_records_a_wildcard_address() {
        // Every other founder dials what founding writes into the log, and
        // nobody can dial 0.0.0.0. A node bound to a wildcard reports exactly
        // that as its bound socket, so the address has to be resolved to the
        // machine's real interfaces before it goes in.
        let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::endpoint::RelayMode::Disabled)
            .bind_addr(
                "0.0.0.0:0"
                    .parse::<SocketAddr>()
                    .expect("a literal address"),
            )
            .expect("a bindable address")
            .bind()
            .await
            .expect("binding a wildcard address");

        let recorded = local_addr(&endpoint);

        assert!(
            recorded
                .direct
                .iter()
                .all(|addr| !addr.ip().is_unspecified()),
            "a wildcard is not dialable; got {:?}",
            recorded.direct
        );
        endpoint.close().await;
    }

    #[test]
    fn an_empty_core_group_founds_alone() {
        let me = an_id(1);

        let founders = founders(&[], me, bound).expect("founding alone is allowed");

        assert_eq!(founders.len(), 1);
        assert_eq!(founders[0].0.member_id, me);
        assert_eq!(
            founders[0].1,
            bound(),
            "its own address, since none is given"
        );
    }

    #[test]
    fn a_core_group_without_this_node_is_refused() {
        // Otherwise the founder writes a group it is not in, then cannot reach
        // its own log: it would be refused by every member it just admitted.
        let error = founders(&[configured(an_id(2), &[])], an_id(1), bound)
            .expect_err("a founder has to be a founding member");

        assert!(
            error.to_string().contains("[consensus] core"),
            "the error should name the key to fix; got {error}"
        );
    }

    #[test]
    fn a_configured_relay_stays_when_only_the_addresses_come_from_the_endpoint() {
        // #194 finding 3: with `relay_mode = "custom"` the relay is the only
        // address outside the NAT, and every ticket is made from this entry.
        let me = an_id(1);
        let reached = || NodeAddr {
            relay: Some("https://reached.example/".to_owned()),
            ..bound()
        };
        let mut core = [configured(me, &[])];

        let founded = founders(&core, me, reached).expect("this node is a founder");
        assert_eq!(
            founded[0].1,
            reached(),
            "the relay reached, with none configured"
        );

        core[0].relay = Some("https://configured.example/".to_owned());
        let founded = founders(&core, me, reached).expect("this node is a founder");
        assert_eq!(
            founded[0].1,
            NodeAddr {
                relay: Some("https://configured.example/".to_owned()),
                ..bound()
            },
            "the configured relay, with the bound addresses"
        );
    }

    #[test]
    fn a_configured_address_wins_over_the_bound_one() {
        // The bound address is a fallback, not an override. A node behind NAT
        // binds to something no peer can dial, and states the reachable address
        // in its config.
        let me = an_id(1);
        let core = [configured(me, &["203.0.113.7:11204"])];

        let founders = founders(&core, me, bound).expect("this node is a founder");

        assert_eq!(
            founders[0].1.direct,
            ["203.0.113.7:11204".parse().expect("a literal address")]
                .into_iter()
                .collect(),
        );
    }

    #[test]
    fn every_founder_is_recorded_with_its_own_address() {
        let me = an_id(1);
        let other = an_id(2);
        let core = [
            configured(me, &[]),
            configured(other, &["198.51.100.4:11205"]),
        ];

        let founders = founders(&core, me, bound).expect("this node is a founder");

        assert_eq!(founders.len(), 2);
        assert_eq!(founders[0].1, bound(), "ours, filled in from the endpoint");
        assert_eq!(
            founders[1].1.direct,
            ["198.51.100.4:11205".parse().expect("a literal address")]
                .into_iter()
                .collect(),
        );
    }

    /// The line this whole sub-phase exists for.
    ///
    /// Before approvals every proposal took effect, so `admitted <member>` was
    /// always true. It is a string rather than a `println!` so that this can
    /// check it: the operator reads this and nothing else, and a wrong word
    /// here is the failure — somebody wondering why the person they admitted
    /// still cannot connect.
    #[tokio::test]
    async fn core_set_refuses_to_record_nowhere() {
        // The one mistake here that takes a group down. An empty `NodeAddr`
        // means "reachable by lookup alone", which is a real thing to want with
        // relays on — and is also what a mistyped flag produces, against a
        // command that replaces whatever the log held. So it has to be asked for
        // some other way than by leaving the arguments off.
        //
        // Refused before anything is dialled, which is what lets this be a unit
        // test: there is no node here to ask.
        let paths = Paths {
            config_file: std::path::PathBuf::from("/nonexistent/config.toml"),
            data_dir: DataDir::new("/nonexistent"),
        };

        let refused = core_set(&paths, an_id(7), vec![], None)
            .await
            .expect_err("an address is required");
        let said = refused.to_string();
        assert!(
            said.contains("--addr"),
            "the refusal has to name the way out; got: {said}"
        );
    }

    #[test]
    fn an_address_is_rendered_as_somewhere_you_could_go() {
        // What `distlib core set` echoes back, and what `manual-check.md` reads
        // to confirm the right port went in.
        let addr = NodeAddr {
            relay: Some("https://relay.example".to_owned()),
            direct: ["127.0.0.1:11204".parse().expect("a literal address")]
                .into_iter()
                .collect(),
        };
        assert_eq!(
            where_it_is(&addr),
            "127.0.0.1:11204, via https://relay.example"
        );
    }

    fn outcome(proposal: u64, waiting: Option<(usize, usize)>) -> ProposalOutcome {
        ProposalOutcome {
            changed_at: 0,
            proposal,
            applied: waiting.is_none(),
            waiting: waiting.map(|(approvals, needed)| Approvals { approvals, needed }),
        }
    }

    #[test]
    fn a_proposal_that_took_effect_reads_differently_from_one_that_is_waiting() {
        let applied = report("admitted", "alice", &outcome(12, None));
        assert_eq!(applied, "admitted    alice");

        let waiting = report("admitted", "alice", &outcome(12, Some((1, 3))));
        assert!(
            !waiting.contains("admitted"),
            "it has not been admitted: {waiting}"
        );
        assert!(waiting.contains("waiting for core approval"), "{waiting}");
        assert!(waiting.contains("1 of 3"), "{waiting}");
        assert!(
            waiting.contains("distlib approve 12"),
            "the next step has to name the proposal: {waiting}"
        );
    }

    /// Two numbers that contradict each other must still print something true.
    ///
    /// They should not arrive — the API counts only approvals that still count
    /// toward the threshold, and a proposal with enough of those is not pending
    /// — but this line is the one an operator acts on, and an earlier draft
    /// subtracted them here and printed "waiting for 0 more" on exactly this
    /// input, which reads as a broken group rather than a display doing
    /// arithmetic it had no business doing.
    #[test]
    fn a_waiting_line_states_the_counts_rather_than_deriving_one() {
        let waiting = report("expelled", "bob", &outcome(3, Some((5, 2))));
        assert!(!waiting.contains("waiting for 0"), "{waiting}");
        assert!(waiting.contains("5 of 2"), "{waiting}");
    }
}
