//! What each subcommand actually does.

mod community;
mod group;
mod library;
mod names;
mod run;
mod setup;
mod status;

pub use community::{
    bookmark, bookmarks, delete_bookmark, rate, review, wish_comment, wish_create, wish_fulfill,
    wish_list,
};
pub use group::{
    admit, approve, core_remove, core_set, expel, members, pending, pledge, raise_protocol, ticket,
    withdraw,
};
pub use library::{AddArgs, add, download, item, reindex, search};
pub use run::{EXIT_RESTART_ME, run};
pub use setup::{init, join, ping, ui, whoami};
pub use status::status;

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context as _, Result, bail};
use distlib_api::{Client, ClientError};
use distlib_consensus::{MembershipState, StateMachineStore};
use distlib_core::{Config, DataDir, token};
use serde::de::DeserializeOwned;
use serde_json::Value;

/// How long `status --online`, and founding, wait to reach a relay before
/// giving up.
const ONLINE_TIMEOUT: Duration = Duration::from_secs(5);

/// Everything a command needs to find this node's files.
///
/// Resolved before any configuration is read: the config file lives inside the
/// data directory, so the directory cannot come from it.
pub struct Paths {
    pub data_dir: DataDir,
    pub config_file: PathBuf,
}

impl Paths {
    pub fn secret_key_file(&self) -> PathBuf {
        self.data_dir.secret_key_file()
    }

    fn raft_db(&self) -> PathBuf {
        self.data_dir.raft_db()
    }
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

fn load_config(path: &Path) -> Result<Config> {
    Config::load(path).with_context(|| format!("could not load {}", path.display()))
}
