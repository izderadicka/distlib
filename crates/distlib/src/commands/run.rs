//! `distlib run`: starting the node, founding its group, and stopping.

use std::{sync::Arc, time::Duration};

use anyhow::{Context as _, Result, bail};
use distlib_api::{Api, Server};
use distlib_consensus::{MemberProfile, MembershipNode, MembershipState, RaftStopped};
use distlib_core::{
    Config, CoreMember, GroupSettings, MemberId, NodeAddr, RelayMode,
    identity::{load_secret_key, member_id},
    token,
};
use iroh::{Endpoint, SecretKey, TransportAddr, Watcher as _};

use super::{
    ONLINE_TIMEOUT, Paths, load_config,
    names::{display, named},
    setup::page_url,
    status::display_path,
};
use crate::{Runtime, StoreFailed};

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
pub(super) fn local_addr(endpoint: &Endpoint) -> NodeAddr {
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

fn render(membership: &MembershipState) -> String {
    membership
        .members()
        .map(display)
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use distlib_core::DataDir;

    use super::*;
    use crate::commands::names::tests::an_id;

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
}
