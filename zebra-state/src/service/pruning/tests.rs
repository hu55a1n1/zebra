//! Retention boundaries, worker ownership, and restart behavior.

use std::{path::PathBuf, process::Command, sync::Arc, time::Duration};

use zebra_chain::{
    amount::{Amount, NegativeAllowed},
    block::{self, Block, ChainHistoryBlockTxAuthCommitmentHash, ChainHistoryMmrRootHash, Height},
    parameters::{
        testnet::{ConfiguredActivationHeights, ConfiguredCheckpoints, RegtestParameters},
        Network, NetworkUpgrade,
    },
    shielded_pool::ShieldedPool,
    transaction::{arbitrary::v5_transactions, LockTime, Transaction},
    transparent::Input,
};

use super::*;
use crate::{
    arbitrary::Prepare,
    constants::MAX_LEGACY_CHAIN_BLOCKS,
    service::{
        block_iter, check,
        finalized_state::{tests::history::populated_with_network, FinalizedState},
        non_finalized_state::NonFinalizedState,
        shielded_pool_freeze::{
            check_finalized_blocks, FrozenShieldedPoolBlockError, CHECKED_FREEZES_FILE_NAME,
        },
        StateService,
    },
    tests::FakeChainHelper,
    CheckpointVerifiedBlock, Config, MAX_BLOCK_REORG_HEIGHT,
};

const RETENTION: u32 = MAX_BLOCK_REORG_HEIGHT + 1;
const TIP: u32 = RETENTION + 249;
/// The retention of the short chains in the pool freeze tests.
const SHORT_RETENTION: u32 = 5;

thread_local! {
    /// Delivers cancellation during the first batch that finds pruning caught up.
    pub(super) static CANCEL_DURING_IDLE_BATCH: std::cell::RefCell<Option<Sender<()>>> =
        const { std::cell::RefCell::new(None) };
}

fn network() -> Network {
    Network::new_regtest(zebra_chain::parameters::testnet::RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            canopy: Some(1),
            nu5: Some(1),
            ..Default::default()
        },
        funding_streams: Some(Vec::new()),
        ..Default::default()
    })
}

fn config(cache_dir: PathBuf) -> Config {
    Config {
        cache_dir,
        prune_blocks_older_than: Some(RETENTION),
        should_backup_non_finalized_state: false,
        ..Config::default()
    }
}

fn open(config: &Config) -> FinalizedState {
    let state = FinalizedState::new_with_debug(config, &network(), true, false).unwrap();
    state
        .db
        .update_format_version_on_disk(&state.db.format_version_in_code())
        .unwrap();
    state.db.mark_finished_format_upgrades();
    state
}

fn child(parent: &Arc<Block>, root: ChainHistoryMmrRootHash) -> Arc<Block> {
    child_with_coinbase(parent, root, |coinbase| coinbase)
}

/// Returns a child of `parent` whose coinbase transaction is changed by `edit`.
fn child_with_coinbase(
    parent: &Arc<Block>,
    root: ChainHistoryMmrRootHash,
    edit: impl FnOnce(Transaction) -> Transaction,
) -> Arc<Block> {
    let height = parent.coinbase_height().unwrap().next().unwrap();
    let mut block = Block {
        header: parent.header.clone(),
        transactions: vec![Arc::new(edit(Transaction::test_v5(
            NetworkUpgrade::current(&network(), height),
            vec![Input::Coinbase {
                height,
                data: vec![0],
                sequence: u32::MAX,
            }],
            vec![],
            LockTime::unlocked(),
            height,
        )))],
    };
    let header = Arc::make_mut(&mut block.header);
    header.previous_block_hash = parent.hash();
    header.time += chrono::Duration::seconds(75);
    header.merkle_root = block.transactions.iter().map(|tx| tx.hash()).collect();
    let commitment =
        ChainHistoryBlockTxAuthCommitmentHash::from_commitments(&root, &block.auth_data_root());
    Arc::new(block).set_block_commitment(commitment.into())
}

fn append(state: &mut FinalizedState, tip: u32) {
    if state.db.is_empty() {
        state
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(block::genesis::regtest_genesis_block()).into(),
                None,
                "pruning worker test",
            )
            .unwrap();
    }
    while state.db.finalized_tip_height().unwrap().0 < tip {
        append_with_coinbase(state, |coinbase| coinbase);
    }
}

/// Appends one block whose coinbase transaction is changed by `edit`.
fn append_with_coinbase(state: &mut FinalizedState, edit: impl FnOnce(Transaction) -> Transaction) {
    let parent = state.db.tip_block().unwrap().unwrap();
    let root = state
        .db
        .history_tree()
        .hash()
        .unwrap_or_else(|| block::CHAIN_HISTORY_ACTIVATION_RESERVED.into());
    let block = child_with_coinbase(&parent, root, edit);
    state
        .commit_finalized_direct(block.into(), None, "pruning worker test")
        .unwrap();
}

fn populated(config: &Config) -> FinalizedState {
    let mut state = open(config);
    append(&mut state, TIP);
    state
}

fn floor(db: &ZebraDb) -> Height {
    db.history_capabilities().unwrap().lowest_retained_height
}

/// Prunes one batch without pool freezes.
fn prune(db: &ZebraDb, retention: u32) -> Result<Option<Range<Height>>, BoxError> {
    prune_batch(
        db,
        retention,
        &ShieldedPoolFreezes::default(),
        &network().checkpoint_list(),
        &mut Default::default(),
    )
}

/// Spawns a worker without pool freezes.
fn spawn(db: &ZebraDb, wake: Receiver<()>) -> PruningTask {
    PruningTask::spawn(
        db.clone(),
        RETENTION,
        ShieldedPoolFreezes::default(),
        network().checkpoint_list(),
        wake,
    )
}

/// Returns the Sapling pool frozen from `height`.
fn sapling_frozen_from(height: u32) -> ShieldedPoolFreezes {
    ShieldedPoolFreezes::default().with_configured_height(ShieldedPool::Sapling, Height(height))
}

/// Checks the finalized blocks like Zebra does when it starts.
fn startup_check(db: &ZebraDb, freezes: &ShieldedPoolFreezes) {
    check_finalized_blocks(db, freezes, &network().checkpoint_list()).unwrap();
}

/// Returns the contents of the record of the last freeze check.
fn read_record(db: &ZebraDb) -> String {
    std::fs::read_to_string(db.path().join(CHECKED_FREEZES_FILE_NAME)).unwrap()
}

/// Prunes one batch of a short chain under `freezes`.
fn prune_short_chain(
    db: &ZebraDb,
    freezes: &ShieldedPoolFreezes,
) -> Result<Option<Range<Height>>, BoxError> {
    prune_batch(
        db,
        SHORT_RETENTION,
        freezes,
        &network().checkpoint_list(),
        &mut Default::default(),
    )
}

fn wait_for_floor(db: &ZebraDb, expected: Height, task: &mut PruningTask) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while floor(db) != expected {
        task.check_for_panics();
        assert!(
            Instant::now() < deadline,
            "pruning did not reach {expected:?}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn retention_uses_the_durable_tip_and_excludes_genesis() {
    for (tip, retained, expected) in [
        (0, RETENTION, 1),
        (RETENTION - 1, RETENTION, 1),
        (RETENTION, RETENTION, 1),
        (RETENTION + 1, RETENTION, 2),
        (TIP, RETENTION, 250),
        (Height::MAX.0, u32::MAX, 1),
        (Height::MAX.0, 10_000, Height::MAX.0 + 1 - 10_000),
    ] {
        assert_eq!(retention_floor(Height(tip), retained), Height(expected));
    }
}

#[test]
fn archive_conversion_is_bounded_and_retention_never_restores_bodies() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let state = populated(&config(cache.path().to_path_buf()));
    state.db.mark_ready_for_pruning();
    assert_eq!(
        prune(&state.db, RETENTION).unwrap(),
        Some(Height(1)..Height(101)),
    );
    assert_eq!(floor(&state.db), Height(101));
    assert!(state.db.block(Height(0).into()).unwrap().is_some());
    assert!(state.db.block(Height(1).into()).is_err());
    assert!(state.db.block(Height(101).into()).unwrap().is_some());

    assert!(prune(&state.db, TIP + 1).unwrap().is_none());
    assert_eq!(floor(&state.db), Height(101));
    while prune(&state.db, RETENTION).unwrap().is_some() {}
    assert_eq!(floor(&state.db), Height(250));
    assert!(state.db.block(Height(TIP).into()).unwrap().is_some());
}

#[test]
fn committed_batches_resume_after_process_exit() {
    const CHILD_CACHE: &str = "ZEBRA_PRUNING_CRASH_TEST_CACHE";
    let _init_guard = zebra_test::init();
    if let Some(cache) = std::env::var_os(CHILD_CACHE) {
        let state = populated(&config(cache.into()));
        state.db.mark_ready_for_pruning();
        assert!(prune(&state.db, RETENTION).unwrap().is_some());
        assert_eq!(floor(&state.db), Height(101));
        // Skip database and worker destructors, as an abrupt process exit would.
        std::process::exit(0);
    }

    let cache = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "service::pruning::tests::committed_batches_resume_after_process_exit",
            "--nocapture",
        ])
        .env(CHILD_CACHE, cache.path())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("pruning crash fixture did not finish");
        }
        thread::sleep(Duration::from_millis(10));
    };
    assert!(status.success());
    let state = open(&config(cache.path().to_path_buf()));
    assert_eq!(floor(&state.db), Height(101));
    state.db.mark_ready_for_pruning();
    assert!(prune(&state.db, RETENTION).unwrap().is_some());
    assert_eq!(floor(&state.db), Height(201));
    while prune(&state.db, RETENTION).unwrap().is_some() {}
    assert_eq!(floor(&state.db), Height(250));
}

#[test]
fn worker_waits_for_readiness_and_wakes_for_finalization() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let mut state = populated(&config(cache.path().to_path_buf()));
    let (wake, receiver) = bounded(1);
    let mut task = spawn(&state.db, receiver);
    thread::sleep(Duration::from_millis(200));
    assert_eq!(floor(&state.db), Height(0));
    state.db.mark_ready_for_pruning();
    wait_for_floor(&state.db, Height(250), &mut task);
    append(&mut state, TIP + 1);
    wake.try_send(()).unwrap();
    wait_for_floor(&state.db, Height(251), &mut task);
    task.stop();
    assert!(task.task.is_none());
    assert!(matches!(
        wake.try_send(()),
        Err(crossbeam_channel::TrySendError::Disconnected(()))
    ));
}

#[test]
fn shutdown_joins_a_worker_waiting_for_readiness() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let state = populated(&config(cache.path().to_path_buf()));
    let (wake, receiver) = bounded(1);
    let mut task = spawn(&state.db, receiver);
    task.stop();
    state.db.mark_ready_for_pruning();
    assert!(matches!(
        wake.try_send(()),
        Err(crossbeam_channel::TrySendError::Disconnected(()))
    ));
    assert_eq!(floor(&state.db), Height(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_prunes_existing_history_at_startup_and_joins_on_shutdown() {
    let _init_guard = zebra_test::init();
    tokio::time::timeout(Duration::from_secs(60), async {
        let cache = tempfile::tempdir().unwrap();
        let config = config(cache.path().to_path_buf());
        let populate_config = config.clone();
        tokio::task::spawn_blocking(move || drop(populated(&populate_config)))
            .await
            .unwrap();
        let (mut state, reader, _, _) = StateService::new(config, &network(), Height(TIP), 1).await;
        let cancel = state.pruning_task.as_ref().unwrap().cancel.clone();
        let db = reader.db.clone();
        let state = tokio::task::spawn_blocking(move || {
            wait_for_floor(&db, Height(250), state.pruning_task.as_mut().unwrap());
            state
        })
        .await
        .unwrap();
        tokio::task::spawn_blocking(move || drop(state))
            .await
            .unwrap();
        assert!(matches!(
            cancel.try_send(()),
            Err(crossbeam_channel::TrySendError::Disconnected(()))
        ));
        assert!(reader.db.block(Height(TIP).into()).unwrap().is_some());
    })
    .await
    .unwrap();
}

#[test]
fn pruning_preserves_non_finalized_forks_and_reorg_validation() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let finalized = populated(&config(cache.path().to_path_buf()));
    let parent = finalized.db.tip_block().unwrap().unwrap();
    let root = finalized.db.history_tree().hash().unwrap();
    let first = child(&parent, root);
    let competing = first.clone().set_work(100);
    let mut archive = NonFinalizedState::new(&network());
    archive
        .commit_new_chain(first.prepare(), &finalized.db)
        .unwrap();
    let mut pruned = archive.clone();
    archive
        .commit_new_chain(competing.clone().prepare(), &finalized.db)
        .unwrap();
    finalized.db.mark_ready_for_pruning();
    while prune(&finalized.db, RETENTION).unwrap().is_some() {}
    pruned
        .commit_new_chain(competing.clone().prepare(), &finalized.db)
        .unwrap();
    assert!(archive.eq_internal_state(&pruned));
    assert_eq!(pruned.best_tip_block().unwrap().hash, competing.hash());
    archive.invalidate_block(competing.hash()).unwrap();
    pruned.invalidate_block(competing.hash()).unwrap();
    assert!(archive.eq_internal_state(&pruned));
}

#[test]
fn catch_up_compaction_reclaims_bodies_but_skips_single_batches() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let state = populated(&config(cache.path().to_path_buf()));
    let transactions = state.db.cf_handle("tx_by_loc").unwrap();
    state
        .db
        .set_options_cf(&transactions, &[("disable_auto_compactions", "true")])
        .unwrap();
    state.db.flush_cf(&transactions).unwrap();
    let body_files = || {
        state
            .db
            .live_files()
            .unwrap()
            .into_iter()
            .filter(|file| file.column_family_name == "tx_by_loc")
            .map(|file| (file.name, file.num_entries))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let original_entries: u64 = body_files().values().sum();

    state.db.mark_ready_for_pruning();
    let deleted = prune(&state.db, RETENTION).unwrap().unwrap();
    state.db.flush_cf(&transactions).unwrap();
    let before = body_files();
    compact_catch_up(&state.db, deleted, false);
    assert_eq!(
        body_files(),
        before,
        "one batch must not trigger compaction"
    );

    while prune(&state.db, RETENTION).unwrap().is_some() {}
    compact_catch_up(&state.db, Height(1)..floor(&state.db), false);
    assert!(
        body_files().values().sum::<u64>() < original_entries,
        "catch-up must remove obsolete transaction rows from SST files"
    );
    assert!(state.db.block(Height(0).into()).unwrap().is_some());
    assert!(state.db.block(Height(249).into()).is_err());
    assert!(state.db.block(Height(250).into()).unwrap().is_some());
}

#[test]
fn compaction_reclaims_a_backlog_before_pruning_catches_up() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let state = populated(&config(cache.path().to_path_buf()));
    let transactions = state.db.cf_handle("tx_by_loc").unwrap();
    state
        .db
        .set_options_cf(&transactions, &[("disable_auto_compactions", "true")])
        .unwrap();
    state.db.flush_cf(&transactions).unwrap();
    let body_entries = || {
        state
            .db
            .live_files()
            .unwrap()
            .into_iter()
            .filter(|file| file.column_family_name == "tx_by_loc")
            .map(|file| file.num_entries)
            .sum::<u64>()
    };
    let original_entries = body_entries();
    state.db.mark_ready_for_pruning();
    let (cancel, cancelled) = bounded(1);
    CANCEL_DURING_IDLE_BATCH.with(|hook| *hook.borrow_mut() = Some(cancel));
    let (_wake, wake) = bounded(1);
    run(
        state.db.clone(),
        RETENTION,
        ShieldedPoolFreezes::default(),
        &network().checkpoint_list(),
        wake,
        cancelled,
        2 * MAX_PRUNING_BATCH_HEIGHTS,
    )
    .unwrap();
    CANCEL_DURING_IDLE_BATCH.with(|hook| assert!(hook.borrow().is_none()));
    state.db.flush_cf(&transactions).unwrap();
    assert_eq!(floor(&state.db), retention_floor(Height(TIP), RETENTION));
    assert!(
        body_entries() < original_entries,
        "backlog compaction must run before the worker catches up"
    );
    assert!(state.db.block(floor(&state.db).into()).unwrap().is_some());
}

#[test]
fn restarted_worker_reclaims_previously_pruned_bodies_without_a_backlog() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let state = populated(&config(cache.path().to_path_buf()));
    let transactions = state.db.cf_handle("tx_by_loc").unwrap();
    state
        .db
        .set_options_cf(&transactions, &[("disable_auto_compactions", "true")])
        .unwrap();
    state.db.flush_cf(&transactions).unwrap();
    let body_entries = || {
        state
            .db
            .live_files()
            .unwrap()
            .into_iter()
            .filter(|file| file.column_family_name == "tx_by_loc")
            .map(|file| file.num_entries)
            .sum::<u64>()
    };
    let original_entries = body_entries();

    // Simulate stopping after the last catch-up batch, before compaction starts.
    state.db.mark_ready_for_pruning();
    while prune(&state.db, RETENTION).unwrap().is_some() {}
    state.db.flush_cf(&transactions).unwrap();
    assert!(body_entries() >= original_entries);
    assert_eq!(floor(&state.db), retention_floor(Height(TIP), RETENTION));

    let (_wake, receiver) = bounded(1);
    let mut task = spawn(&state.db, receiver);
    let deadline = Instant::now() + Duration::from_secs(30);
    while body_entries() >= original_entries {
        task.check_for_panics();
        assert!(
            Instant::now() < deadline,
            "startup must reclaim tombstoned SST rows even without a deletion backlog"
        );
        thread::sleep(Duration::from_millis(10));
    }
    task.stop();
    assert!(state.db.block(Height(0).into()).unwrap().is_some());
    assert!(state.db.block(Height(250).into()).unwrap().is_some());
}

#[test]
fn cancellation_during_a_batch_skips_pending_compaction() {
    let _init_guard = zebra_test::init();
    for previously_pruned in [false, true] {
        let cache = tempfile::tempdir().unwrap();
        let state = populated(&config(cache.path().to_path_buf()));
        let transactions = state.db.cf_handle("tx_by_loc").unwrap();
        state
            .db
            .set_options_cf(&transactions, &[("disable_auto_compactions", "true")])
            .unwrap();
        state.db.flush_cf(&transactions).unwrap();
        let body_entries = || {
            state
                .db
                .live_files()
                .unwrap()
                .into_iter()
                .filter(|file| file.column_family_name == "tx_by_loc")
                .map(|file| file.num_entries)
                .sum::<u64>()
        };
        let original_entries = body_entries();
        state.db.mark_ready_for_pruning();

        // Cover both a new backlog and the zero-width startup range on already-pruned state.
        if previously_pruned {
            while prune(&state.db, RETENTION).unwrap().is_some() {}
            state.db.flush_cf(&transactions).unwrap();
        }

        let (cancel, cancelled) = bounded(1);
        CANCEL_DURING_IDLE_BATCH.with(|hook| *hook.borrow_mut() = Some(cancel));
        let (_wake, wake) = bounded(1);
        run(
            state.db.clone(),
            RETENTION,
            ShieldedPoolFreezes::default(),
            &network().checkpoint_list(),
            wake,
            cancelled,
            MAX_COMPACTION_HEIGHTS,
        )
        .unwrap();

        CANCEL_DURING_IDLE_BATCH.with(|hook| assert!(hook.borrow().is_none()));
        assert_eq!(floor(&state.db), retention_floor(Height(TIP), RETENTION));
        assert!(
            body_entries() >= original_entries,
            "cancellation during a batch must leave tombstoned bodies uncompacted"
        );
    }
}

/// Each start checks the blocks that the worker hasn't checked, and the worker checks the blocks
/// that it deletes. So every start finds the bodies that it reads.
#[test]
fn blocks_are_checked_against_freezes_before_deletion() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let config = config(cache.path().to_path_buf());
    let freezes = sapling_frozen_from(4);
    append(&mut open(&config), 5);

    for tip in [16, 40] {
        let mut state = open(&config);
        startup_check(&state.db, &freezes);
        state.db.mark_ready_for_pruning();
        append(&mut state, tip);
        while prune_short_chain(&state.db, &freezes).unwrap().is_some() {}
        assert_eq!(
            floor(&state.db),
            retention_floor(Height(tip), SHORT_RETENTION)
        );
    }
    startup_check(&open(&config).db, &freezes);
}

/// A block in a frozen pool stops deletion, and the record of the last check stays the same.
#[test]
fn a_block_in_a_frozen_pool_stops_deletion() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let mut state = open(&config(cache.path().to_path_buf()));
    let freezes = sapling_frozen_from(4);
    append(&mut state, 5);
    startup_check(&state.db, &freezes);
    let record = read_record(&state.db);

    let fixture = v5_transactions(Network::Mainnet.block_iter())
        .find(|tx| tx.sapling_outputs().next().is_some())
        .unwrap();
    let fixture = fixture.sapling_bundle().unwrap();
    let output = sapling_crypto::Bundle::from_parts(
        Vec::new(),
        fixture.shielded_outputs()[..1].to_vec(),
        Amount::<NegativeAllowed>::zero().try_into().unwrap(),
        *fixture.authorization(),
    );
    append_with_coinbase(&mut state, |coinbase| coinbase.with_sapling_bundle(output));
    append(&mut state, 16);
    state.db.mark_ready_for_pruning();

    let error = prune_short_chain(&state.db, &freezes).unwrap_err();
    let error = error.downcast::<FrozenShieldedPoolBlockError>().unwrap();
    assert_eq!(error.height, Height(6));
    assert_eq!(floor(&state.db), Height(0));
    assert_eq!(read_record(&state.db), record);
}

/// The worker deletes bodies only after it has written the record of the check.
#[test]
fn deletion_needs_a_written_check_record() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let mut state = open(&config(cache.path().to_path_buf()));
    let freezes = sapling_frozen_from(4);
    append(&mut state, 5);
    startup_check(&state.db, &freezes);
    append(&mut state, 16);
    state.db.mark_ready_for_pruning();

    // A file can't replace a directory.
    let path = state.db.path().join(CHECKED_FREEZES_FILE_NAME);
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(prune_short_chain(&state.db, &freezes).is_err());
    assert_eq!(floor(&state.db), Height(0));

    std::fs::remove_dir(&path).unwrap();
    assert!(prune_short_chain(&state.db, &freezes).unwrap().is_some());
    assert_eq!(floor(&state.db), Height(12));
}

/// The worker keeps all bodies until a startup check has written its record.
#[test]
fn deletion_waits_for_the_startup_check_record() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let mut state = open(&config(cache.path().to_path_buf()));
    let freezes = sapling_frozen_from(4);
    append(&mut state, 16);
    state.db.mark_ready_for_pruning();

    // A file can't replace a directory.
    let path = state.db.path().join(CHECKED_FREEZES_FILE_NAME);
    std::fs::create_dir(&path).unwrap();
    startup_check(&state.db, &freezes);
    assert_eq!(prune_short_chain(&state.db, &freezes).unwrap(), None);
    assert_eq!(floor(&state.db), Height(0));

    std::fs::remove_dir(&path).unwrap();
    startup_check(&state.db, &freezes);
    assert!(prune_short_chain(&state.db, &freezes).unwrap().is_some());
    assert_eq!(floor(&state.db), Height(12));
}

/// The worker checks the finalized blocks only when it deletes a body at or above a freeze height.
#[test]
fn deletion_below_the_freeze_height_needs_no_check() {
    let _init_guard = zebra_test::init();
    for (freeze_height, is_checked) in [(12, false), (11, true)] {
        let cache = tempfile::tempdir().unwrap();
        let mut state = open(&config(cache.path().to_path_buf()));
        let freezes = sapling_frozen_from(freeze_height);
        append(&mut state, 5);
        startup_check(&state.db, &freezes);
        let record = read_record(&state.db);
        append(&mut state, 16);
        state.db.mark_ready_for_pruning();

        assert!(prune_short_chain(&state.db, &freezes).unwrap().is_some());
        assert_eq!(floor(&state.db), Height(12));
        assert_eq!(read_record(&state.db) != record, is_checked);
    }
}

/// Without a freeze height, the worker prunes at once and writes no record.
#[test]
fn deletion_without_a_freeze_height_needs_no_check() {
    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let mut state = open(&config(cache.path().to_path_buf()));
    append(&mut state, 16);
    state.db.mark_ready_for_pruning();

    assert!(
        prune_short_chain(&state.db, &ShieldedPoolFreezes::default())
            .unwrap()
            .is_some()
    );
    assert_eq!(floor(&state.db), Height(12));
    assert!(!state.db.path().join(CHECKED_FREEZES_FILE_NAME).exists());
}

/// With a freeze height, the worker keeps all bodies until the startup check passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_waits_for_the_startup_freeze_check() {
    let _init_guard = zebra_test::init();
    tokio::time::timeout(Duration::from_secs(60), async {
        let cache = tempfile::tempdir().unwrap();
        let config = config(cache.path().to_path_buf());
        let freezes = sapling_frozen_from(4);
        let populate_config = config.clone();
        tokio::task::spawn_blocking(move || drop(populated(&populate_config)))
            .await
            .unwrap();
        let (mut state, reader, _, _) =
            StateService::new_with_debug(config, &network(), Height(TIP), freezes, 1, false).await;
        while !reader.db.ready_for_pruning() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(floor(&reader.db), Height(0));

        reader
            .check_stored_chain_shielded_pool_freezes(freezes, network().checkpoint_list())
            .await
            .unwrap();
        tokio::task::spawn_blocking(move || {
            wait_for_floor(
                &reader.db,
                Height(250),
                state.pruning_task.as_mut().unwrap(),
            );
            drop(state);
        })
        .await
        .unwrap();
    })
    .await
    .unwrap();
}

/// Pruning to a checkpoint before NU5 waits for the freeze check, reclaims its backlog, and keeps
/// the bodies that the next start reads.
#[test]
fn pruning_before_nu5_with_a_freeze_height_supports_restart() {
    const NU5: Height = Height(1_000);
    const TIP: Height = Height(460);
    const CHECKPOINT: Height = Height(300);
    // Above the checkpoint, and below the first height that retention keeps.
    const FREEZE: u32 = 350;

    let _init_guard = zebra_test::init();
    let cache = tempfile::tempdir().unwrap();
    let config = config(cache.path().to_path_buf());
    let regtest = |checkpoints| {
        Network::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu5: Some(NU5.0),
                ..Default::default()
            },
            checkpoints,
            ..Default::default()
        })
    };
    let network = regtest(None);
    let state = populated_with_network(&config, &network, None, TIP);
    let checkpoint_hash = state.db.hash(CHECKPOINT).unwrap();
    drop(state);

    let network = regtest(Some(ConfiguredCheckpoints::HeightsAndHashes(vec![
        (Height(0), network.genesis_hash()),
        (CHECKPOINT, checkpoint_hash),
    ])));
    let checkpoints = network.checkpoint_list();
    let freezes = sapling_frozen_from(FREEZE);
    let open = || FinalizedState::new_with_debug(&config, &network, true, false).unwrap();
    // The worker returns when it is idle, because its wake channel is closed.
    let run_until_idle = |db: &ZebraDb| {
        let (_cancel, cancelled) = bounded(1);
        let (_, wake) = bounded(1);
        run(
            db.clone(),
            SHORT_RETENTION,
            freezes,
            &checkpoints,
            wake,
            cancelled,
            2 * MAX_PRUNING_BATCH_HEIGHTS,
        )
        .unwrap();
    };

    let state = open();
    let transactions = state.db.cf_handle("tx_by_loc").unwrap();
    state
        .db
        .set_options_cf(&transactions, &[("disable_auto_compactions", "true")])
        .unwrap();
    let body_entries = || {
        state.db.flush_cf(&transactions).unwrap();
        state
            .db
            .live_files()
            .unwrap()
            .into_iter()
            .filter(|file| file.column_family_name == "tx_by_loc")
            .map(|file| file.num_entries)
            .sum::<u64>()
    };
    let original_entries = body_entries();
    state.db.mark_ready_for_pruning();

    run_until_idle(&state.db);
    assert_eq!(floor(&state.db), Height::MIN);
    assert_eq!(body_entries(), original_entries);

    check_finalized_blocks(&state.db, &freezes, &checkpoints).unwrap();
    run_until_idle(&state.db);
    assert_eq!(floor(&state.db), CHECKPOINT);
    assert!(body_entries() < original_entries);
    drop(state);

    let state = open();
    check_finalized_blocks(&state.db, &freezes, &checkpoints).unwrap();
    let ancestors = block_iter::known_chain_ancestor_iter::<Block>(None, &state.db, TIP.into());
    assert_eq!(
        check::legacy_chain(NU5, ancestors, &network, MAX_LEGACY_CHAIN_BLOCKS).unwrap(),
        None
    );
}
