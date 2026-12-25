//! Setting a node up and trying it out: `init`, `whoami`, `join`, `ui` and
//! `ping`. None of them asks the running node.

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use anyhow::{Context as _, Result, bail};
use distlib_core::{
    Config, CoreMember, MemberId, Ticket,
    identity::{create_secret_key, load_or_create_secret_key, member_id},
    token,
};
use distlib_net::{AllowlistHooks, allowlist, build_endpoint, ping};
use iroh::{EndpointAddr, RelayUrl};
use secrecy::ExposeSecret as _;

use super::{Paths, load_config, run::local_addr, stored_membership};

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
pub(super) fn page_url(bind_addr: SocketAddr) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
