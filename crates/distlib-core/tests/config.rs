//! Configuration precedence and the rules the loader enforces.

#![allow(clippy::unwrap_used)]
// test code: a panic on a broken invariant is the point
// `Jail::expect_with` closures return figment's own large error type; the size is not
// ours to fix. CoreError boxes it for exactly this reason.
#![allow(clippy::result_large_err)]

use std::{net::SocketAddr, path::Path};

use distlib_core::{Config, CoreError, MemberId, RelayMode};
use figment::Jail;

const CONFIG: &str = "config.toml";

fn a_member() -> MemberId {
    MemberId::from(iroh::SecretKey::generate().public())
}

#[test]
fn a_missing_file_yields_defaults() {
    let config = Config::load(Path::new("does-not-exist.toml")).unwrap();

    assert_eq!(config, Config::default());
}

#[test]
fn the_file_overrides_defaults() {
    Jail::expect_with(|jail| {
        jail.create_file(CONFIG, "[net]\nbind_addr_v4 = \"127.0.0.1:4242\"\n")?;

        let config = Config::load(Path::new(CONFIG)).unwrap();

        assert_eq!(
            config.net.bind_addr_v4,
            "127.0.0.1:4242".parse::<SocketAddr>().unwrap()
        );
        // Untouched keys keep their defaults rather than being reset.
        assert_eq!(config.net.relay_mode, RelayMode::Default);
        Ok(())
    });
}

#[test]
fn the_environment_overrides_the_file() {
    Jail::expect_with(|jail| {
        jail.create_file(CONFIG, "[net]\nbind_addr_v4 = \"127.0.0.1:4242\"\n")?;
        jail.set_env("DISTLIB_NET__BIND_ADDR_V4", "127.0.0.1:9999");

        let config = Config::load(Path::new(CONFIG)).unwrap();

        assert_eq!(
            config.net.bind_addr_v4,
            "127.0.0.1:9999".parse::<SocketAddr>().unwrap()
        );
        Ok(())
    });
}

#[test]
fn data_dir_in_the_environment_is_ignored_not_rejected() {
    // DISTLIB_DATA_DIR is a documented override consumed before this loader
    // runs. With deny_unknown_fields it would otherwise be a hard error.
    Jail::expect_with(|jail| {
        jail.set_env("DISTLIB_DATA_DIR", "/tmp/somewhere");

        let config = Config::load(Path::new(CONFIG)).unwrap();

        assert_eq!(config, Config::default());
        Ok(())
    });
}

#[test]
fn data_dir_in_the_file_is_rejected_with_an_explanation() {
    Jail::expect_with(|jail| {
        jail.create_file(CONFIG, "data_dir = \"/tmp/elsewhere\"\n")?;

        let error = Config::load(Path::new(CONFIG)).unwrap_err();

        assert!(
            matches!(error, CoreError::DataDirInConfig { .. }),
            "expected DataDirInConfig, got {error:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains("--data-dir"),
            "unhelpful message: {message}"
        );
        Ok(())
    });
}

#[test]
fn an_unknown_key_is_rejected() {
    Jail::expect_with(|jail| {
        jail.create_file(CONFIG, "[net]\nbnid_addr_v4 = \"127.0.0.1:1\"\n")?;

        assert!(
            Config::load(Path::new(CONFIG)).is_err(),
            "typo went unnoticed"
        );
        Ok(())
    });
}

/// A beat interval of zero would beat without pause, so it is refused rather
/// than run.
#[test]
fn a_beat_interval_of_zero_is_rejected() {
    Jail::expect_with(|jail| {
        jail.create_file(CONFIG, "[availability]\nbeat_interval_secs = 0\n")?;

        assert!(Config::load(Path::new(CONFIG)).is_err());
        Ok(())
    });
}

#[test]
fn the_core_group_parses_member_ids() {
    let member = a_member();
    Jail::expect_with(move |jail| {
        jail.create_file(
            CONFIG,
            &format!(
                "[consensus]\ncore = [{{ member = \"{member}\", name = \"alice\", \
                 addrs = [\"192.0.2.1:11204\"] }}]\n"
            ),
        )?;

        let config = Config::load(Path::new(CONFIG)).unwrap();

        let core = &config.consensus.core;
        assert_eq!(core.len(), 1);
        assert_eq!(core[0].member, member);
        assert_eq!(core[0].name, "alice");
        assert_eq!(core[0].addrs, vec!["192.0.2.1:11204".parse().unwrap()]);
        Ok(())
    });
}

#[test]
fn a_core_member_needs_only_an_id() {
    // Addresses can be left out when relays can find the member, and a name is
    // metadata. Requiring either would make the common case verbose.
    let member = a_member();
    Jail::expect_with(move |jail| {
        jail.create_file(
            CONFIG,
            &format!("[consensus]\ncore = [{{ member = \"{member}\" }}]\n"),
        )?;

        let core = Config::load(Path::new(CONFIG)).unwrap().consensus.core;

        assert_eq!(core[0].member, member);
        assert!(core[0].addrs.is_empty());
        assert!(core[0].name.is_empty());
        Ok(())
    });
}

#[test]
fn a_bad_member_id_in_the_core_group_is_rejected() {
    Jail::expect_with(|jail| {
        jail.create_file(CONFIG, "[consensus]\ncore = [{ member = \"nonsense\" }]\n")?;

        assert!(Config::load(Path::new(CONFIG)).is_err());
        Ok(())
    });
}

#[test]
fn a_free_space_over_a_hundred_percent_is_rejected() {
    Jail::expect_with(|jail| {
        jail.create_file(CONFIG, "[storage]\nmin_free_percent = 101\n")?;
        let error = Config::load(Path::new(CONFIG)).unwrap_err();
        assert!(format!("{error:?}").contains("from 0 to 100"), "{error:?}");

        jail.create_file(CONFIG, "[storage]\nmin_free_percent = 100\n")?;
        let config = Config::load(Path::new(CONFIG)).unwrap();
        assert_eq!(config.storage.min_free_percent.of(1_000), 1_000);
        Ok(())
    });
}

#[test]
fn the_starter_file_reloads_as_what_it_came_from() {
    // The starter file is hand-rendered so it can carry comments; this keeps it
    // honest about matching the struct it claims to describe.
    let config = Config {
        net: distlib_core::NetConfig {
            bind_addr_v4: "127.0.0.1:11204".parse().unwrap(),
            relay_mode: RelayMode::Custom,
            relay_urls: vec!["https://relay.example/".to_owned()],
        },
        consensus: distlib_core::ConsensusConfig {
            core: vec![distlib_core::CoreMember {
                member: a_member(),
                name: "alice".to_owned(),
                addrs: vec!["192.0.2.1:11204".parse().unwrap()],
                relay: Some("https://relay.example/".to_owned()),
            }],
        },
        api: distlib_core::ApiConfig {
            enabled: false,
            bind_addr: "127.0.0.1:11999".parse().unwrap(),
            max_upload_bytes: 1_234_567,
        },
        library: distlib_core::LibraryConfig {
            download_dir: "/srv/books".into(),
        },
        availability: distlib_core::AvailabilityConfig {
            beat_interval_secs: 17.try_into().unwrap(),
        },
        storage: distlib_core::StorageConfig {
            gc_interval_secs: 19.try_into().unwrap(),
            limit_bytes: Some(50_000_000_000.try_into().unwrap()),
            check_percent_per_week: 0,
            min_free_percent: 7.try_into().unwrap(),
        },
        transfer: distlib_core::TransferConfig {
            max_fetches: 3.try_into().unwrap(),
            max_download_rate: Some(2_000_000.try_into().unwrap()),
            max_upload_rate: Some(3_000_000.try_into().unwrap()),
        },
        group: Some(distlib_core::GroupSettings {
            replicas: 2.try_into().unwrap(),
            probes: false,
            settle_secs: 60,
            ..distlib_core::GroupSettings::default()
        }),
    };

    let rendered = config.to_starter_toml();
    Jail::expect_with(move |jail| {
        jail.create_file(CONFIG, &rendered)?;

        assert_eq!(Config::load(Path::new(CONFIG)).unwrap(), config);
        Ok(())
    });
}

#[test]
fn a_starter_file_without_group_settings_shows_them_commented_out() {
    // A node that is not founding has no `[group]`; its file shows what a
    // founder could set without setting it, and reads back without one.
    let rendered = Config::default().to_starter_toml();
    assert!(
        rendered.contains("# [group]\n# replicas = 3\n"),
        "{rendered}"
    );
    assert!(
        rendered.contains("\n# max_download_rate = ")
            && rendered.contains("\n# max_upload_rate = ")
            && rendered.contains("\n# limit_bytes = "),
        "{rendered}"
    );
    Jail::expect_with(move |jail| {
        jail.create_file(CONFIG, &rendered)?;
        let loaded = Config::load(Path::new(CONFIG)).unwrap();
        assert_eq!(loaded.group, None);
        assert_eq!(loaded.transfer.max_download_rate, None);
        assert_eq!(loaded.transfer.max_upload_rate, None);
        assert_eq!(loaded.storage.limit_bytes, None);
        Ok(())
    });
}

/// Kubernetes sets these for a service called `distlib`; they name no section,
/// so they are ignored rather than stopping the node (#282 item 10).
#[test]
fn a_variable_naming_no_section_is_ignored() {
    Jail::expect_with(|jail| {
        jail.set_env("DISTLIB_PORT", "tcp://10.0.0.1:4433");
        jail.set_env("DISTLIB_SERVICE_HOST", "10.0.0.1");
        let config = Config::load(Path::new(CONFIG)).unwrap();
        assert_eq!(config, Config::default());
        Ok(())
    });
}

/// Inside a section a typo is still a typo.
#[test]
fn an_unknown_key_in_a_section_from_the_environment_is_rejected() {
    Jail::expect_with(|jail| {
        jail.set_env("DISTLIB_NET__BNID_ADDR_V4", "127.0.0.1:1");
        assert!(
            Config::load(Path::new(CONFIG)).is_err(),
            "typo went unnoticed"
        );
        Ok(())
    });
}

#[test]
fn the_log_filter_is_not_configuration() {
    // `DISTLIB_LOG` is documented as the log filter and read by the binary
    // before configuration is loaded. Sharing the prefix made
    // `deny_unknown_fields` reject it as a key called `log`, so setting the
    // documented variable stopped the node starting.
    Jail::expect_with(|jail| {
        jail.set_env("DISTLIB_LOG", "debug");
        let config = Config::load(Path::new(CONFIG)).unwrap();
        assert_eq!(config, Config::default());
        Ok(())
    });
}
