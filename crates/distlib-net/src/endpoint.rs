//! Building the iroh endpoint from configuration.

use distlib_core::{NetConfig, RelayMode as ConfigRelayMode};
use iroh::{
    Endpoint, RelayUrl, SecretKey,
    endpoint::{Builder, RelayMode, presets},
};

use crate::{error::NetError, error::Result, hooks::AllowlistHooks};

/// Binds an endpoint for this node.
///
/// [`ConfigRelayMode::Default`] uses [`presets::N0`]: n0's relays, and address
/// lookup over DNS and pkarr. The other modes use [`presets::Minimal`], with no
/// lookup, so the endpoint makes no such requests and reaches only peers whose
/// address it is given.
///
/// `alpns` must be exactly what the caller's router will serve: see
/// [`configure`].
pub async fn build_endpoint(
    secret_key: SecretKey,
    config: &NetConfig,
    hooks: AllowlistHooks,
    alpns: Vec<Vec<u8>>,
) -> Result<Endpoint> {
    let builder = match config.relay_mode {
        ConfigRelayMode::Default => Endpoint::builder(presets::N0),
        ConfigRelayMode::Disabled => {
            Endpoint::builder(presets::Minimal).relay_mode(RelayMode::Disabled)
        }
        ConfigRelayMode::Custom => {
            Endpoint::builder(presets::Minimal).relay_mode(custom_relays(&config.relay_urls)?)
        }
    };

    Ok(configure(builder, secret_key, hooks, alpns)
        .bind_addr(config.bind_addr_v4)
        .map_err(|source| NetError::InvalidRelayUrl {
            url: source.to_string(),
        })?
        .bind()
        .await?)
}

/// Applies the settings every distlib endpoint shares, whatever its relay mode.
/// Apart from [`build_endpoint`], so tests with a transport of their own
/// enforce the membership as production does.
///
/// `alpns` must be exactly what the caller's router serves. The caller keeps a
/// clone of `hooks` to run [`AllowlistHooks::evict_expelled`] on: both need the
/// same table of connections.
pub fn configure(
    builder: Builder,
    secret_key: SecretKey,
    hooks: AllowlistHooks,
    alpns: Vec<Vec<u8>>,
) -> Builder {
    builder.secret_key(secret_key).alpns(alpns).hooks(hooks)
}

fn custom_relays(urls: &[String]) -> Result<RelayMode> {
    if urls.is_empty() {
        return Err(NetError::NoCustomRelays);
    }
    let parsed = urls
        .iter()
        .map(|url| {
            url.parse::<RelayUrl>()
                .map_err(|_| NetError::InvalidRelayUrl { url: url.clone() })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(RelayMode::Custom(parsed.into_iter().collect()))
}
