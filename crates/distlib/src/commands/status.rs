//! `distlib status`: one line for each thing worth knowing about the node.

use std::{
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use distlib_api::answers::{ChecksStatus, NodeStatus, ProtocolStatus, StorageStatus};
use distlib_consensus::{MembershipState, UpgradeRequired};
use distlib_core::{
    MemberId,
    identity::{load_secret_key, member_id},
};
use distlib_custody::{CustodyStatus, PinCounts, RepairCounts};
use distlib_net::{AllowlistHooks, allowlist, build_endpoint};
use distlib_store::ReadModelStatus;
use serde::Serialize;
use serde_json::Value;

use super::{ONLINE_TIMEOUT, Paths, ask, load_config, stored_membership};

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

pub(super) fn display_path(path: &Path) -> String {
    if path.exists() {
        path.display().to_string()
    } else {
        format!("{} (absent, using defaults)", path.display())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use serde_json::json;

    use super::*;
    use crate::commands::names::tests::an_id;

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
}
