# Pruned mining nodes

Pruning saves disk space on mining and pool backends. It deletes old finalized transaction
bodies. Validation state, current UTXOs, headers, transaction IDs, address indexes, and shielded
tree data stay available. Mining, block submission, and spends of old unspent outputs still work.
Initial sync still downloads and validates the full chain.

Use an archive node for historical wallet rescans, indexer bootstrap, and full block history for
peers. Both zcashd sidecar modes require an archive, and Zebra rejects them as soon as pruning is
configured. A pool can also need an archive for payout and accounting queries.

**Deletion is permanent.** Keep an archive backup if you can need the history again. Retained
indexes and validation state continue to grow, so pruning gives no fixed database size. Keep free
disk space for initial sync, snapshot extraction, and RocksDB compaction. Disk usage decreases
only after compaction.

## What pruning deletes and keeps

The [pruning batch][pruning-batch] (`DiskWriteBatch::prepare_history_pruning`) deletes serialized
transactions from the `tx_by_loc` column family only. It deletes below the retained-body floor
and keeps genesis. All other column families stay complete:

- Full headers and the block hash and height mappings stay in `block_header_by_height`,
  `hash_by_height`, and `height_by_hash`.
- Transaction IDs and locations stay in `hash_by_tx_loc` and `tx_loc_by_hash`.
- Live transparent outputs stay in `utxo_by_out_loc`, with their coin kind. Post-quantum coins
  stay spendable after their bodies are deleted.
- Address balances, address transaction history, and live-output links stay in
  `balance_by_transparent_addr`, `tx_loc_by_transparent_addr_loc`, and
  `utxo_loc_by_transparent_addr_loc`.
- The shielded pools keep their `*_nullifiers`, `*_anchors`, `*_note_commitment_tree`, and
  `*_note_commitment_subtree` column families.
- Per-block pool records stay in `block_info`. The chain-history tree and the value pools,
  which include the lockbox balance, stay in `history_tree` and `tip_chain_value_pool`.
- The indexer spending index stays, when the build has it.

Retention is a limit on transaction-body history. It is not a limit on every state index.

[pruning-batch]: https://github.com/ZcashFoundation/zebra/blob/main/zebra-state/src/service/finalized_state/zebra_db/history.rs

## Enable pruning and choose retention

Add the option to the `[state]` section of `zebrad.toml`:

```toml
[state]
prune_blocks_older_than = 10000
```

For a cache with no state, add the setting and start Zebra. Zebra creates the database in
`state-pruned/v30/<network>`.

For an existing archive, do this procedure while the node is stopped:

1. Start Zebra with pruning disabled. Let the database upgrades and startup checks finish.
   Make sure that `getblockchaininfo` reports `pruned: false`.
2. Stop Zebra and every program that reads the database directly.
3. Make a full backup of the archive outside the cache directory.
4. Make sure that `state-pruned/v30/<network>` is absent.
5. Move the full `state/v30/<network>` directory, with its `version` file, to
   `state-pruned/v30/<network>`.
6. Add the setting and start Zebra.
7. Examine the tip and `getblockchaininfo`, then start the database readers again.

Startup refuses to prune an archive that stays in `state/v30`, before it deletes a body. If an
archive directory and a pruned directory are both in one cache, startup stops with an error. Put
the database that you want in a different cache directory. Merged directories corrupt the state.

The value is the number of recent **finalized** block bodies that Zebra keeps. Zebra counts from
the durable finalized tip. Genesis and all non-finalized blocks also stay. The minimum is 10,000
on Mainnet and Testnet, which includes custom testnets, and 1,001 on Regtest. Zebra refuses
smaller values. Without the setting, Zebra operates as an archive, which is the default.

Choose the window for the queries that your pool makes. At 75-second spacing, 10,000 blocks are
approximately 8.7 days. Allow for payout delays, accounting, outages, and retries. Keep an archive
backend for queries outside that window.

A larger retention value changes future deletion only. Deleted bodies stay deleted, so a restored
pruned snapshot can start with less history than the configured window.

## Startup and deletion

One background worker does the deletion. It starts after the database migrations, the
spending-index conversion, and the initial format checks finish successfully. A skipped,
cancelled, or failed check keeps the worker stopped.

The worker runs at startup and after each finalized-tip change. One batch deletes a maximum of
100 block heights. While the worker is behind, it compacts the deleted range after every 10,000
deleted heights. It also compacts after it clears a backlog of more than one batch. Each
compaction logs its start and its end. After startup, the worker also compacts bodies that an
earlier process deleted. All of this work is outside the block commit path. Shutdown cancels a
pending compaction and waits for a deletion or compaction in progress. A deletion failure stops
the node.

The restart check needs retained evidence that the cached chain follows the configured network
upgrades. After NU5, a V5 or later transaction with the correct branch ID is that evidence. The
check searches a maximum of 100,000 blocks. Pruning keeps the witness that this check needs, so
the floor can stay lower than the requested window until a newer witness is available.

Pruning can also start before NU5. A stored block that matches a checkpoint before NU5 proves all
its ancestors, so the worker can delete the bodies below it. The worker keeps the body of that
checkpoint block and all later bodies until a newer witness is available.

Keep the same `indexer` build feature after pruning. A change of the spending-index layout needs
full history, and Zebra rejects it on pruned state. A future migration that needs old bodies
also needs an archive snapshot or a resync.

## RPC behaviour

`getblockchaininfo` describes the stored history:

- An archive reports `pruned: false` and omits `pruneheight`. This is also the result before
  the first deletion.
- After a deletion, the response has `pruned: true` and `pruneheight`. `pruneheight` is the
  first height of the complete retained suffix. Genesis stays available below it. Zebra derives
  this floor from the first retained transaction row above genesis.

For historical queries:

- `getblock` verbosity 1 returns the full transaction-ID list. Headers, address balances,
  address transaction IDs, current UTXOs, treestates, and subtrees stay available.
- `getblock` verbosity 0, 2, or 3 fails with code `-32603` and
  `"Block not available (pruned data)"` when a necessary body is deleted.
- `getrawtransaction` for a known deleted transaction fails with code `-32603` and
  `"Transaction not available (pruned data)"`. Unknown transactions still return `-5`.
- `gettxout` returns the value, script, confirmations, and coinbase flag of an old unspent
  output. `version` is `null` when the creating transaction is deleted.

See the [RPC migration guide](zcashd-api-migration-guide.md#pruned-history) and the
[API history contract](../api.md#historical-data-availability) for the gRPC statuses.

## Peer behaviour

A node with pruning enabled stops advertising `NODE_NETWORK`. It advertises
`NODE_NETWORK_LIMITED` (bit 10) when two conditions are true:

- The retention value is 2,304 or more.
- The node holds the full 2,304-block window that ends at its tip.

A restored pruned database can be behind that window. Then new handshakes get the limited bit
after the node catches up. Regtest retention below 2,304 advertises neither bit. Zebra reads the
`NODE_NETWORK | NODE_PRUNED` advertisement of Zakura peers as a peer without full history.

A limited node answers `notfound` for blocks more than 2,304 below its best tip. It gives this
answer for bodies that it still holds, so the answer hides the retention depth. A pruned node
also answers `notfound` for each deleted body. Headers stay available.

Zebra uses a limited peer for these requests:

- Header discovery.
- Block discovery that extends its own tip.
- The download of a block that the peer announced in compact form, when the parent height is
  known locally and the block is in the 2,304-block window.

The last two need an estimated network tip within 1,152 blocks. Zebra makes this estimate from
its best-tip timestamp and the local clock. Historical block discovery and downloads at an
unknown height go to archive peers. Older nodes that do not know bit 10 can ignore these peers
for block sync.

Listeners without `NODE_NETWORK` stay in address gossip. During sync, an outbound handshake
needs an archive peer. Inbound and isolated connections are exempt. Near the network tip, peers
without full history fill a maximum of `network.peerset_initial_target_size` outbound
connections (25 of the default 75). Zebra dials candidates that can serve full history first.

`getnetworkinfo` reports the services from startup in `localservices`. A node that completes
its window after startup shows the limited bit there after a restart.

## Monitor pruning

Enable the [Prometheus endpoint](metrics.md) and monitor these metrics:

- `state.pruning.retained.height` (gauge): the retained-body floor. Zero means that the history
  is complete.
- `state.pruning.deleted.height.count` (counter): the block heights that this process deleted.
- `state.pruning.batch.duration_seconds` (histogram): the time of each successful deletion
  batch, with its safety checks. Compaction time is excluded.

Prometheus shows the dots in these names as underscores. For retention `N`, the target floor is
`max(1, finalized_tip + 1 - N)`, where `state.finalized.block.height` gives the finalized tip.

The floor moves toward that target. A floor that stays constant can mean that startup checks
are in progress, or that pruning keeps an older restart witness. Examine the startup logs and
`getblockchaininfo` first. Disk usage decreases later than the floor moves, because compaction
takes time.

## Database kinds, recovery, and copies

Archives are in `state/v30/<network>`. Pruned databases are in `state-pruned/v30/<network>`.
The two kinds have the same record layout and the same upgrade sequence.

When you remove the setting, Zebra continues to use `state-pruned/v30/<network>`. A database
with complete history then starts as an archive in that directory. A database with deleted
bodies stops at startup with an error. An inaccessible path also stops startup.

The setting `state.delete_old_database` controls the cleanup of old archive versions only. It
leaves every `state-pruned` directory on disk.

### Pruned state from a `next` beta

Zebra opens a pruned database of the current format major only. If `state-pruned/v29` is in the
cache, startup stops with an error and leaves the directory on disk. Move that directory out of
the cache, or delete it. Then sync again with pruning enabled, or restore a v30 pruned snapshot.

### Direct readers and snapshots

External readers must use a compatible `zebra-state` dependency. They get the kind from
`Config::state_database_kind(network)?` and the path from
`Config::db_path(kind, state_database_format_version_in_code().major, network)`. Stop the
readers while you move an archive. Start the writer first, then the readers.

A snapshot must keep the database kind, the format version, and the network directory. Restore a
pruned snapshot under `state-pruned`, in an empty cache directory, with pruning enabled and the
same spending-index layout. If a [shielded pool freeze](shielded-pool-freeze.md) height is set,
include the `shielded_pool_freeze_heights` file, which is next to the `version` file. See the
[snapshot guide](snapshots.md).

### Return to archive operation

If `getblockchaininfo` reports `pruned: false`, the history is complete:

1. Remove the pruning option and start Zebra. Make sure that the result is still
   `pruned: false`.
2. Stop Zebra and every direct database reader.
3. Make a backup outside the cache directory.
4. Make sure that `state/v30/<network>` is absent, then move the full
   `state-pruned/v30/<network>` directory there.
5. Start Zebra.

If `getblockchaininfo` reports `pruned: true`, restore an archive snapshot or sync again in
a different cache directory with pruning disabled. A larger retention value cannot bring
deleted bodies back.

### Copy state

`copy-state` replays available blocks. Before it opens the target for writes, it rejects a
pruned target and a source range that includes deleted bodies. It disables pruning in the target
for the copy. Use a stopped-node backup to keep a copy of a pruned database.
