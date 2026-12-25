//! The `distlib` binary: parses the CLI and calls into the library.

use std::{io::IsTerminal as _, time::Duration};

use anyhow::Result;
use clap::Parser;
use distlib::{
    cli::{AdminCommand, Cli, Command, CoreCommand, WishCommand},
    commands::{self, AddArgs, Paths},
};
use distlib_consensus::RaftStopped;
use distlib_core::DataDir;
use tracing_subscriber::EnvFilter;

#[tokio::main]
#[expect(
    clippy::too_many_lines,
    reason = "one flat arm per subcommand, a table best read in one place"
)]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(cli.verbose);

    let data_dir = DataDir::resolve(cli.data_dir.clone())?;
    let paths = Paths {
        config_file: cli.config.clone().unwrap_or_else(|| data_dir.config_file()),
        data_dir,
    };

    match cli.command {
        Command::Init { force } => commands::init(&paths, force),
        Command::Run { found_group } => {
            let ran = commands::run(&paths, found_group).await;
            if let Err(error) = &ran
                && error.is::<RaftStopped>()
            {
                eprintln!("Error: {error:?}");
                std::process::exit(commands::EXIT_RESTART_ME);
            }
            ran
        }
        Command::Whoami => commands::whoami(&paths).await,
        Command::Admit { member, name } => commands::admit(&paths, member, name).await,
        Command::Expel {
            member,
            reason,
            with_evidence,
        } => commands::expel(&paths, member, reason, with_evidence).await,
        Command::Pending => commands::pending(&paths).await,
        Command::Approve { proposal } => commands::approve(&paths, proposal).await,
        Command::Withdraw { proposal } => commands::withdraw(&paths, proposal).await,
        Command::Core { command } => match command {
            CoreCommand::Set {
                member,
                addrs,
                relay,
            } => commands::core_set(&paths, member, addrs, relay).await,
            CoreCommand::Remove { member } => commands::core_remove(&paths, member).await,
        },
        Command::Admin { command } => match command {
            AdminCommand::Reindex => commands::reindex(&paths).await,
        },
        Command::Search { query, limit } => commands::search(&paths, &query, limit).await,
        Command::Item { item_id } => commands::item(&paths, item_id).await,
        Command::Rate {
            item_id, rating, ..
        } => commands::rate(&paths, item_id, rating).await,
        Command::Review { item_id, text, .. } => commands::review(&paths, item_id, text).await,
        Command::Bookmark {
            item_id,
            position,
            note,
            edit,
            delete,
        } => match delete {
            Some(bookmark_id) => commands::delete_bookmark(&paths, item_id, bookmark_id).await,
            // Clap requires a position whenever `--delete` is not given.
            None => {
                commands::bookmark(&paths, item_id, edit, position.unwrap_or_default(), note).await
            }
        },
        Command::Wish { command } => match command {
            WishCommand::Create {
                title,
                kind,
                authors,
                description,
            } => commands::wish_create(&paths, title, kind, authors, description).await,
            WishCommand::List { open, fulfilled } => {
                commands::wish_list(&paths, open, fulfilled).await
            }
            WishCommand::Comment { wish_id, text, .. } => {
                commands::wish_comment(&paths, wish_id, text).await
            }
            WishCommand::Fulfill { wish_id, item_id } => {
                commands::wish_fulfill(&paths, wish_id, item_id).await
            }
        },
        Command::Bookmarks {
            query,
            mine,
            member,
            item,
        } => commands::bookmarks(&paths, query, mine, member, item).await,
        Command::Add {
            files,
            kind,
            title,
            authors,
            genres,
            series,
            series_index,
            year,
            lang,
            description,
        } => {
            commands::add(
                &paths,
                AddArgs {
                    files,
                    kind,
                    title,
                    authors,
                    genres,
                    series,
                    series_index,
                    year,
                    lang,
                    description,
                },
            )
            .await
        }
        Command::Download {
            item_id,
            dest,
            file,
        } => commands::download(&paths, item_id, &dest, file).await,
        Command::Pledge { bytes } => commands::pledge(&paths, bytes).await,
        Command::RaiseProtocol => commands::raise_protocol(&paths).await,
        Command::Ticket => commands::ticket(&paths).await,
        Command::Ui { base_url } => commands::ui(&paths, base_url.as_deref()),
        Command::Join { ticket } => commands::join(&paths, &ticket),
        Command::Members => commands::members(&paths).await,
        Command::Status { online } => commands::status(&paths, online).await,
        Command::Ping {
            member,
            addrs,
            relay,
            payload,
            timeout,
        } => {
            commands::ping(
                &paths,
                member,
                addrs,
                relay,
                &payload,
                Duration::from_secs(timeout),
            )
            .await
        }
    }
}

/// The default filter, and why each part of it is turned down.
///
/// `iroh::protocol` logs a warning for every connection its router fails to
/// accept, and a refused non-member is exactly that — so a peer this node has
/// expelled decides how much this node writes, one line per attempt. Our own
/// refusal line is the one worth keeping and is summarised per peer
/// (`AllowlistHooks::note_refusal`); this one carries nothing that line does
/// not. `-vv` puts it back for anyone debugging the router itself.
///
/// The rest was found by hand after phase 3, in a quiet group's log:
///
/// - `iroh_docs` logs every catalogue sync at `info`, including the ones that
///   find nothing to exchange, and warns about each one that fails — a peer
///   that is offline, or one we refuse because it was expelled. Errors only;
///   `-v` brings the failures back.
/// - `iroh_docs::engine::state` warns "sync state finish called but not in
///   running state" when two nodes sync at each other at once, which the
///   engine then sorts out itself.
/// - `noq_proto::connection` warns `MultipathNotNegotiated` when closing a
///   path on a connection that never had more than one.
/// - `tantivy` reports each merge and garbage collection at `info`, and the
///   search index is rebuilt at a start after no clean stop, which lists the
///   old segments being deleted.
/// - `iroh_util` says "Handing out ConnectionRef" at `info` for every connection
///   a download borrows from its pool — nineteen times on one node in one run
///   of the manual check.
const DEFAULT_FILTER: &str = "info,openraft=warn,iroh::protocol=error,iroh_docs=error,\
                              noq_proto::connection=error,tantivy=warn,iroh_util=warn";

/// Sets up logging.
///
/// `-v` wins when given, because someone who passes it is asking for output
/// now and should not have to notice that `RUST_LOG` is set in their shell.
/// Otherwise `DISTLIB_LOG` is consulted, then `RUST_LOG`, then a quiet default.
///
/// openraft is turned down unless an explicit filter is set. It logs each
/// election, vote and state transition at `info`, including a debug-formatted
/// dump of the whole `RaftState` at startup — detail for someone debugging
/// consensus, and noise thick enough at the default level to bury this node's
/// own output. `DISTLIB_LOG` and `RUST_LOG` are left exactly as written:
/// someone who sets one has said what they want to see.
fn init_tracing(verbose: u8) {
    let filter = match verbose {
        0 => EnvFilter::try_from_env("DISTLIB_LOG")
            .or_else(|_| EnvFilter::try_from_default_env())
            .unwrap_or_else(|_| EnvFilter::new(DEFAULT_FILTER)),
        1 => EnvFilter::new(
            "info,distlib=debug,distlib_net=debug,distlib_core=debug,\
             distlib_consensus=debug,openraft=info,iroh::protocol=error,iroh_docs=warn,\
             iroh_docs::engine::state=error,noq_proto::connection=error,tantivy=warn,\
             iroh_util=warn",
        ),
        _ => EnvFilter::new(
            "debug,distlib=trace,distlib_net=trace,distlib_core=trace,\
             distlib_consensus=trace,openraft=debug",
        ),
    };

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        // Diagnostics go to stderr, because stdout is a command's answer. With
        // both on stdout, any warning logged during `distlib ticket` came out
        // above the ticket, and whatever read the first line got the warning —
        // found on Windows, where reading the token always warns.
        .with_writer(std::io::stderr)
        // Colour only for a terminal. `distlib run 2> node.log` is the ordinary
        // way to keep a node's output, and escape codes in that file make it
        // unreadable and ungreppable — `members=3` is not even a substring of a
        // coloured line, because the `=` is wrapped in them.
        .with_ansi(std::io::stderr().is_terminal())
        .init();
}
