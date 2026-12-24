//! Tests for parsing zebrad commands

use clap::Parser;

use crate::commands::ZebradCmd;

use super::EntryPoint;

#[test]
fn args_with_subcommand_pass_through() {
    let test_cases = [
        (false, true, false, vec!["zebrad"]),
        (false, true, true, vec!["zebrad", "-v"]),
        (false, true, true, vec!["zebrad", "--verbose"]),
        (true, false, false, vec!["zebrad", "-h"]),
        (true, false, false, vec!["zebrad", "--help"]),
        (false, true, false, vec!["zebrad", "start"]),
        (false, true, true, vec!["zebrad", "-v", "start"]),
        (false, true, false, vec!["zebrad", "--filters", "warn"]),
        (true, false, false, vec!["zebrad", "warn"]),
        (false, true, false, vec!["zebrad", "start", "warn"]),
        (true, false, false, vec!["zebrad", "help", "warn"]),
    ];

    for (should_exit, should_be_start, should_be_verbose, args) in test_cases {
        let args = EntryPoint::process_cli_args(args.iter().map(Into::into).collect());

        if should_exit {
            args.expect_err("parsing invalid args or 'help'/'--help' should return an error");
            continue;
        }

        let args: Vec<std::ffi::OsString> = args.expect("args should parse into EntryPoint");

        let args =
            EntryPoint::try_parse_from(args).expect("hardcoded args should parse successfully");

        assert!(args.config.is_none(), "args.config should be none");
        assert!(args.cmd.is_some(), "args.cmd should not be none");
        assert_eq!(
            args.verbose, should_be_verbose,
            "process_cli_args should preserve top-level args"
        );

        assert_eq!(matches!(args.cmd(), ZebradCmd::Start(_)), should_be_start,);
    }
}

/// A node with pruned history stops advertising archive service and keeps its other services.
/// A pruned node that holds the recent window advertises `NODE_NETWORK_LIMITED`.
#[test]
fn pruned_network_services_clear_archive_service() {
    use zebra_chain::block::Height;
    use zebra_network::types::PeerServices;
    use zebra_state::HistoryCapabilities;

    for independent_services in [
        PeerServices::empty(),
        PeerServices::from_bits_retain(1 << 63),
    ] {
        let mut config = crate::config::ZebradConfig::default();
        config.network.local_services |= independent_services;

        for (case, retention, lowest_retained_height, expected) in [
            ("archive", None, Height(0), PeerServices::NODE_NETWORK),
            (
                "pruned history",
                None,
                Height(10_000),
                PeerServices::empty(),
            ),
            (
                "pruning configured before deletion",
                Some(zebra_state::MIN_PRUNING_RETENTION),
                Height(0),
                PeerServices::NODE_NETWORK_LIMITED,
            ),
            (
                "pruning configured after deletion",
                Some(zebra_state::MIN_PRUNING_RETENTION),
                Height(10_000),
                PeerServices::NODE_NETWORK_LIMITED,
            ),
        ] {
            config.state.prune_blocks_older_than = retention;
            let services = super::start::StartCmd::network_services(
                &config,
                HistoryCapabilities {
                    lowest_retained_height,
                },
                Some(Height(13_000)),
            )
            .unwrap();
            assert_eq!(services, expected | independent_services, "{case}");
        }
    }

    // Archive nodes clear any configured pruning capabilities.
    let mut config = crate::config::ZebradConfig::default();
    config.network.local_services |= PeerServices::NODE_PRUNED | PeerServices::NODE_NETWORK_LIMITED;
    let services =
        super::start::StartCmd::network_services(&config, HistoryCapabilities::default(), None)
            .unwrap();
    assert_eq!(services, PeerServices::NODE_NETWORK);

    // Regtest can prune to fewer than 2,304 blocks, so it cannot claim limited service.
    config.state.prune_blocks_older_than = Some(1_001);
    let services = super::start::StartCmd::network_services(
        &config,
        HistoryCapabilities::default(),
        Some(Height(10_000)),
    )
    .unwrap();
    assert_eq!(services, PeerServices::empty());
}

/// A restored pruned state claims limited service only when it holds the complete window.
#[test]
fn limited_service_starts_when_the_missing_history_window_is_complete() {
    use super::start::StartCmd;
    use zebra_chain::block::Height;
    use zebra_network::{constants::NODE_NETWORK_LIMITED_BLOCKS, types::PeerServices};
    use zebra_state::HistoryCapabilities;

    let mut config = crate::config::ZebradConfig::default();
    let history = HistoryCapabilities {
        lowest_retained_height: Height(10_000),
    };
    config.state.prune_blocks_older_than = Some(NODE_NETWORK_LIMITED_BLOCKS - 1);
    assert_eq!(StartCmd::limited_service_from(&config, history), None);

    config.state.prune_blocks_older_than = Some(NODE_NETWORK_LIMITED_BLOCKS);
    assert_eq!(
        StartCmd::limited_service_from(&config, history),
        Some(Height(12_303))
    );
    for (tip, limited) in [(12_302, false), (12_303, true)] {
        assert_eq!(
            StartCmd::network_services(&config, history, Some(Height(tip)))
                .unwrap()
                .contains(PeerServices::NODE_NETWORK_LIMITED),
            limited,
            "{tip}",
        );
    }
    assert_eq!(
        StartCmd::limited_service_from(&config, HistoryCapabilities::default()),
        None
    );
}

#[test]
fn pruned_history_rejects_both_sidecar_modes() {
    use zebra_chain::block::Height;
    use zebra_state::HistoryCapabilities;

    let mut config = crate::config::ZebradConfig::default();
    config.zcashd_compat.enabled = true;
    for managed in [false, true] {
        config.zcashd_compat.manage_zcashd = managed;
        super::start::StartCmd::network_services(&config, HistoryCapabilities::default(), None)
            .expect("archive nodes can serve sidecars");
        let error = super::start::StartCmd::network_services(
            &config,
            HistoryCapabilities {
                lowest_retained_height: Height(10_000),
            },
            None,
        )
        .expect_err("sidecars require complete block history");
        assert!(error
            .to_string()
            .contains("zcashd-compat requires an archive node"));

        let mut pruning_config = config.clone();
        pruning_config.state.prune_blocks_older_than = Some(zebra_state::MIN_PRUNING_RETENTION);
        assert!(super::start::StartCmd::network_services(
            &pruning_config,
            HistoryCapabilities::default(),
            None,
        )
        .is_err());
    }
}
