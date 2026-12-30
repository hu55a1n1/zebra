//! Checks that the finalized blocks follow the shielded pool freezes.
//!
//! Zebra doesn't verify the transactions of the blocks that it already stores when it starts. So
//! when a freeze height is set, or lowered, Zebra checks the finalized blocks at and above it
//! before it syncs. It records the freeze heights and the finalized tip of each check in a file
//! next to the database, so that later starts only check the blocks finalized since then.
//!
//! The pruning worker does the same check before it deletes the body of an unchecked block. So the
//! next start doesn't need a deleted body.

#[cfg(unix)]
use std::fs::File;
use std::{io::Write, path::Path, sync::Arc, time::Instant};

use zebra_chain::{
    block::{self, Height},
    diagnostic::task::WaitForPanics,
    parameters::{
        checkpoint::list::CheckpointList, ShieldedPoolFreeze, ShieldedPoolFreezeHeights,
        ShieldedPoolFreezes,
    },
    shielded_pool::ShieldedPool,
};

use crate::{service::ReadStateService, BoxError, TransactionLocation, ZebraDb};

/// The name of the file that records the freeze heights and the finalized tip of the last check.
///
/// It is in the database directory, next to the database format version file.
pub(crate) const CHECKED_FREEZES_FILE_NAME: &str = "shielded_pool_freeze_heights";

/// The number of blocks between the progress logs of a check.
const PROGRESS_INTERVAL: u32 = 100_000;

/// A finalized block that has a component in a shielded pool that is frozen at its height.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error(
    "the finalized block {hash} at height {} has a component in the {pool} pool, which is frozen \
     from height {} by a {} freeze height. This node followed a chain that the freeze rejects. \
     Resynchronize it from below height {}: delete the state cache directory, or copy the blocks \
     below it to a new state with `zebrad copy-state --max-source-height {} --target-config-path \
     <new-config>`, where `<new-config>` sets a different `state.cache_dir`. If the network didn't \
     enforce the freeze, see the freeze announcement for a replacement height",
    height.0,
    freeze.height.0,
    freeze.source,
    height.0,
    height.0.saturating_sub(1)
)]
pub struct FrozenShieldedPoolBlockError {
    /// The hash of the block.
    pub hash: block::Hash,
    /// The height of the block.
    pub height: Height,
    /// The frozen pool that the block has a component in.
    pub pool: ShieldedPool,
    /// The pool's freeze.
    pub freeze: ShieldedPoolFreeze,
}

/// The freeze heights that Zebra checked the finalized blocks under, and the finalized tip that it
/// checked up to.
///
/// The record is a file of `key = value` lines, which is also valid TOML.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CheckedFreezes {
    /// The finalized tip.
    tip: Option<(Height, block::Hash)>,

    /// The effective freeze height of each pool.
    freeze_heights: ShieldedPoolFreezeHeights,
}

impl CheckedFreezes {
    /// The comment at the start of the record.
    const HEADER: &'static str = "\
        # The shielded pool freeze heights that Zebra checked its finalized blocks under,\n\
        # and the finalized tip it checked up to. Zebra rewrites this file on each\n\
        # start, and before it prunes blocks that it hasn't checked.\n";

    /// Returns the record of a check of the blocks up to `tip` under `freezes`.
    fn new(freezes: &ShieldedPoolFreezes, tip: Option<(Height, block::Hash)>) -> Self {
        let height = |pool| freezes.get(pool).map(|freeze| freeze.height);

        Self {
            tip,
            freeze_heights: ShieldedPoolFreezeHeights {
                sapling: height(ShieldedPool::Sapling),
                orchard: height(ShieldedPool::Orchard),
                ironwood: height(ShieldedPool::Ironwood),
            },
        }
    }

    /// Returns the record as the contents of its file.
    fn to_file_contents(&self) -> String {
        let mut contents = Self::HEADER.to_string();
        if let Some((height, hash)) = self.tip {
            contents.push_str(&format!(
                "tip_height = {}\ntip_hash = \"{hash}\"\n",
                height.0
            ));
        }
        for pool in ShieldedPool::ALL {
            if let Some(height) = self.freeze_heights.get(pool) {
                contents.push_str(&format!("{pool} = {}\n", height.0));
            }
        }

        contents
    }

    /// Returns the record in `contents`, or `None` if it isn't a valid record.
    fn from_file_contents(contents: &str) -> Option<Self> {
        let mut tip_height = None;
        let mut tip_hash = None;
        let mut freeze_heights = ShieldedPoolFreezeHeights::default();

        for line in contents.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (key, value) = line.split_once('=')?;
            let value = value.trim();
            let height = || value.parse().ok().map(Height);
            // `false` for an unknown or repeated key.
            let is_new_key = match key.trim() {
                "tip_height" => tip_height.replace(height()?).is_none(),
                "tip_hash" => {
                    let hash: block::Hash =
                        value.strip_prefix('"')?.strip_suffix('"')?.parse().ok()?;
                    tip_hash.replace(hash).is_none()
                }
                "sapling" => freeze_heights.sapling.replace(height()?).is_none(),
                "orchard" => freeze_heights.orchard.replace(height()?).is_none(),
                "ironwood" => freeze_heights.ironwood.replace(height()?).is_none(),
                _ => false,
            };
            if !is_new_key {
                return None;
            }
        }

        let tip = match (tip_height, tip_hash) {
            (Some(height), Some(hash)) => Some((height, hash)),
            (None, None) => None,
            _ => return None,
        };

        Some(Self {
            tip,
            freeze_heights,
        })
    }

    /// Reads the record at `path`, or returns `None` if it is missing or invalid.
    fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path).ok()?;
        let checked = Self::from_file_contents(&contents);

        if checked.is_none() {
            tracing::warn!(
                ?path,
                "ignoring an invalid shielded pool freeze check record: Zebra will check all the \
                 finalized blocks at and above the freeze heights"
            );
        }

        checked
    }

    /// Writes the record next to `db`, replacing it atomically.
    ///
    /// The recorded tip is durable before the record, and the record is durable when this returns.
    fn write(&self, db: &ZebraDb) -> Result<(), BoxError> {
        db.sync_wal()?;

        let mut file = tempfile::Builder::new()
            .prefix(&format!(".tmp.{CHECKED_FREEZES_FILE_NAME}"))
            .tempfile_in(db.path())?;
        file.write_all(self.to_file_contents().as_bytes())?;
        file.as_file().sync_all()?;
        file.persist(db.path().join(CHECKED_FREEZES_FILE_NAME))?;

        // The rename is durable when the directory is. Only Unix can sync a directory.
        #[cfg(unix)]
        File::open(db.path())?.sync_all()?;

        Ok(())
    }

    /// Returns the height that the check of `pool` starts at, if `self` is the record of the
    /// previous check and is still valid for `db`, or `None` if it isn't.
    ///
    /// A previous check covers the blocks up to its tip if the tip is still in the finalized
    /// chain, and if it checked the pool from the same height or a lower one.
    fn checked_up_to(
        &self,
        db: &ZebraDb,
        pool: ShieldedPool,
        freeze_height: Height,
    ) -> Option<Height> {
        let (tip_height, tip_hash) = self.tip?;
        let checked_from = self.freeze_heights.get(pool)?;
        (checked_from <= freeze_height && db.hash(tip_height) == Some(tip_hash))
            .then_some(tip_height)
    }
}

impl ReadStateService {
    /// Checks that no finalized block at or above a freeze height in `shielded_pool_freezes` has
    /// a component in the frozen pool, and records the check next to the database.
    ///
    /// Blocks up to the highest checkpoint in `checkpoints` at or below the finalized tip aren't
    /// checked when the finalized block at that checkpoint has the checkpoint's hash, because
    /// they are in the checkpointed chain. Blocks up to the finalized tip of a previous check that
    /// is still in the finalized chain aren't checked again, for the pools that check covered from
    /// the same freeze height or a lower one.
    ///
    /// The non-finalized blocks don't need a check: Zebra doesn't restore a non-finalized block
    /// in a frozen pool from its backup.
    ///
    /// If the state was opened with a freeze height and with pruning, it deletes no block bodies
    /// until this check passes and its record is written. So the caller must run this check with
    /// the same freezes.
    ///
    /// # Errors
    ///
    /// Returns the lowest finalized block with a component in a frozen pool. Doesn't record the
    /// check then.
    pub async fn check_stored_chain_shielded_pool_freezes(
        &self,
        shielded_pool_freezes: ShieldedPoolFreezes,
        checkpoints: Arc<CheckpointList>,
    ) -> Result<(), FrozenShieldedPoolBlockError> {
        let db = self.db.clone();

        tokio::task::spawn_blocking(move || {
            check_finalized_blocks(&db, &shielded_pool_freezes, &checkpoints)
        })
        .wait_for_panics()
        .await
    }
}

/// Checks the finalized blocks in `db` when Zebra starts, records the check, and lets the pruning
/// worker start.
///
/// See [`ReadStateService::check_stored_chain_shielded_pool_freezes`].
pub(super) fn check_finalized_blocks(
    db: &ZebraDb,
    freezes: &ShieldedPoolFreezes,
    checkpoints: &CheckpointList,
) -> Result<(), FrozenShieldedPoolBlockError> {
    match check_blocks(db, freezes, checkpoints)?.write(db) {
        Ok(()) => db.mark_passed_freeze_check(),
        Err(error) => tracing::warn!(
            path = ?db.path().join(CHECKED_FREEZES_FILE_NAME),
            %error,
            "failed to write the shielded pool freeze check record: if a freeze height is set, \
             Zebra deletes no block bodies until a later start writes it"
        ),
    }

    Ok(())
}

/// Checks the finalized blocks in `db`, and records the check, if the next check would read a
/// block below `target`.
///
/// The bodies below `target` can be deleted when this returns `Ok`.
pub(super) fn check_blocks_before_pruning(
    db: &ZebraDb,
    freezes: &ShieldedPoolFreezes,
    checkpoints: &CheckpointList,
    target: Height,
) -> Result<(), BoxError> {
    let starts = check_starts(db, freezes, checkpoints, db.tip());
    if starts.iter().any(|(_, _, start)| *start < target) {
        check_blocks(db, freezes, checkpoints)?.write(db)?;
    } else if freezes.iter().any(|(_, freeze)| freeze.height < target) {
        // The deletion relies on a stored checkpoint block or recorded tip, so make it durable.
        db.sync_wal()?;
    }

    Ok(())
}

/// Returns the height that the check of each pool starts at, for the pools with blocks to check
/// up to `tip`.
fn check_starts(
    db: &ZebraDb,
    freezes: &ShieldedPoolFreezes,
    checkpoints: &CheckpointList,
    tip: Option<(Height, block::Hash)>,
) -> Vec<(ShieldedPool, ShieldedPoolFreeze, Height)> {
    let previous = CheckedFreezes::read(&db.path().join(CHECKED_FREEZES_FILE_NAME));

    // The blocks up to a checkpoint that the finalized chain has are in the checkpointed chain,
    // which follows the freezes: a configured freeze height is above the last checkpoint, and a
    // release builds in a height that the network enforced. Zebra checks the finalized blocks at
    // the checkpoint heights against the checkpoint list after it starts, so a finalized chain
    // that doesn't have the checkpoint is checked from the freeze heights here.
    let after_checkpoints = tip
        .and_then(|(tip_height, _)| checkpoints.max_height_in_range(..=tip_height))
        .filter(|&height| db.hash(height) == checkpoints.hash(height))
        .and_then(|height| height.next().ok())
        .unwrap_or(Height::MIN);

    freezes
        .iter()
        .filter_map(|(pool, freeze)| {
            let (tip_height, _) = tip?;
            let after_previous_check = previous
                .as_ref()
                .and_then(|previous| previous.checked_up_to(db, pool, freeze.height))
                .and_then(|checked_tip| checked_tip.next().ok())
                .unwrap_or(Height::MIN);

            let start = freeze
                .height
                .max(after_checkpoints)
                .max(after_previous_check);
            (start <= tip_height).then_some((pool, freeze, start))
        })
        .collect()
}

/// Checks the finalized blocks in `db`, and returns the record of the check.
fn check_blocks(
    db: &ZebraDb,
    freezes: &ShieldedPoolFreezes,
    checkpoints: &CheckpointList,
) -> Result<CheckedFreezes, FrozenShieldedPoolBlockError> {
    let tip = db.tip();
    let starts = check_starts(db, freezes, checkpoints, tip);

    if let (Some((tip_height, _)), Some(first)) =
        (tip, starts.iter().map(|(_, _, start)| *start).min())
    {
        tracing::info!(
            from = ?first,
            to = ?tip_height,
            "checking the finalized blocks against the shielded pool freeze heights"
        );
        let started = Instant::now();
        let mut last_progress = first;

        // The check reads the transactions of every block from `first`, so a block without a
        // component in a frozen pool is one that the check has read. Pruned bodies below `first`
        // are covered by a checkpoint or by a previous check.
        let history = db.history_capabilities().unwrap_or_else(|error| {
            panic!("the freeze check needs the stored block body range: {error}")
        });
        if history.is_pruned() && first < history.lowest_retained_height {
            panic!(
                "Unable to check the stored chain against the shielded pool freeze heights.\n\
                 The check starts at height {}, but block bodies below height {} are pruned.\n\
                 Hint: Restore an archive snapshot or resync in a separate cache directory.\n\
                 Database path: {:?}",
                first.0,
                history.lowest_retained_height.0,
                db.path(),
            );
        }

        let transactions = db.transactions_by_location_range(
            TransactionLocation::min_for_height(first)
                ..=TransactionLocation::max_for_height(tip_height),
        );
        for (location, transaction) in transactions {
            let height = location.height;
            if height.0 >= last_progress.0.saturating_add(PROGRESS_INTERVAL) {
                tracing::info!(?height, to = ?tip_height, "checking the finalized blocks against the shielded pool freeze heights");
                last_progress = height;
            }

            let frozen = starts
                .iter()
                .find(|(pool, _, start)| height >= *start && transaction.uses_shielded_pool(*pool));
            if let Some(&(pool, freeze, _)) = frozen {
                return Err(FrozenShieldedPoolBlockError {
                    hash: db
                        .hash(height)
                        .expect("the block of a finalized transaction is finalized"),
                    height,
                    pool,
                    freeze,
                });
            }
        }

        tracing::info!(
            elapsed = ?started.elapsed(),
            "the finalized blocks follow the shielded pool freeze heights"
        );
    }

    Ok(CheckedFreezes::new(freezes, tip))
}

#[cfg(test)]
mod tests;
