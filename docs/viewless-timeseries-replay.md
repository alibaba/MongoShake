# Viewless Time-Series Replay (MongoDB 9.0)

MongoShake supports replaying MongoDB 9.0 viewless time-series collections when
the target has `featureCompatibilityVersion >= 9.0`. Viewless crud and index DDL
use the logical time-series namespace and require `rawData: true`; updates that
carry binary column diffs (`$v: 2`, `sdata.b`) are replayed with `applyOps`.
Targets behind `mongos` are rejected because `applyOps` is not available there.

## Rename limitation: no automatic idempotent resume

A viewless `renameCollection` (`old -> new`) is **not automatically resumable**
when the rename succeeded on the target but MongoShake stopped before persisting
the checkpoint.

On restart or retry, the precheck sees:

- source `old` is already missing, and
- destination `new` is an existing time-series collection.

That state is ambiguous: `new` may be the renamed source collection, or an
unrelated collection that already occupied the name. Without a trusted target
collection identity or a persisted DDL execution record, MongoShake cannot prove
the rename completed, so it fails loudly with:

```
cannot confirm whether viewless renameCollection <db>.<old> -> <db>.<new> was already applied
```

The same fail-loud rule applies when the precheck believed the rename was
runnable (for example because cached target metadata still listed `old`) but the
server rejects it with `NamespaceNotFound` (code 26) or `NamespaceExists` (code
48). Neither is passed to the generic DDL ignore path for a viewless rename:
code 26 can mean the source was already removed, and code 48 can mean an
unrelated time-series collection occupies the destination; advancing the
checkpoint on either response could skip an unapplied rename.

## Recovery steps

1. **Leave the collector stopped and preserve the checkpoint unchanged.**
   The fatal error is intentional; do not delete or rewrite the checkpoint,
   do not blindly retry, and do not drop the destination. Back up the target
   and checkpoint store before any manual intervention.
2. **Inspect source and target state.**
   - Source: does `<old>` still exist, or only `<new>`? Compare document counts,
     indexes, time-series options, and sample measurements if source access is
     still available.
   - Target: check whether `<new>` matches the source's renamed collection
     (collection type, time-series options, indexes, counts, sample documents),
     or whether it is a pre-existing/unrelated collection occupying the name.
3. **Do not advance the checkpoint merely because the rename succeeded.**
   A completed rename proves only that one DDL operation was applied; it does
   not prove that every oplog entry after the persisted checkpoint was applied
   and acknowledged. In particular:
   - a DDL barrier may complete while the persisted checkpoint is still pinned
     below in-flight or prepared transactions. Forcing the checkpoint past the
     rename can skip transaction data and make restart fail;
   - the same namespace can be renamed multiple times, so matching only the
     namespace in source `local.oplog.rs` can select the wrong entry and skip
     intervening updates.
4. **Prefer safe recovery from the original checkpoint.**
   - Restore the target to a consistent state matching the persisted checkpoint
     (for example a backup/snapshot taken before the failed replay), then
     restart from the unmodified checkpoint if the source oplog still covers
     the required range.
   - If `<new>` is an unrelated collection, resolve the naming conflict without
     rewriting the checkpoint (move/restore the unrelated destination or
     restore the source collection as appropriate), then restart from the
     original checkpoint.
   - **Do not rebuild viewless time-series targets with a logical full sync
     followed by incremental replay.** `sync_mode=all` into a viewless target
     whose scope contains time-series collections is refused by the full-sync
     guard. Splitting it into two runs is also unsafe: a logical full sync
     re-buckets the collection with target-generated bucket `_id`s, while later
     incremental replay addresses the source bucket `_id`s, so updates to
     measurements appended after the full sync cannot find the target buckets.
     If an empty-target recovery is unavoidable, use only a verified consistent
     physical seed that preserves the source bucket `_id`s, and start
     incremental replay from the source oplog position matching that seed;
     otherwise keep the collector stopped.
5. **Manual checkpoint advance is a last resort, never automatic.**
   Only if an operator can identify the exact failed oplog event—including its
   timestamp/increment, not just the namespace—and prove that every operation
   in the interval between the persisted checkpoint and that event is durably
   applied on the target, with no pending, unacknowledged, or transaction-pinned
   writes, may the checkpoint be advanced to exactly that event's timestamp.
   The checkpoint document is identified by `name` equal to the source
   replica-set name in the configured checkpoint store
   (`checkpoint.storage.db` / `checkpoint.storage.collection`, default
   `mongoshake.ckpt_default`, or the HTTP checkpoint API when that storage is
   used). The persisted `ckpt` field packs the BSON Timestamp as an int64
   (`seconds << 32 | increment`); replay resumes with `ts > ckpt`, so setting
   `ckpt` to the next entry's timestamp would skip that entry. If the exact
   event or safety of the skipped interval cannot be proven, keep the original
   checkpoint and use safe recovery from a matching backup (or a validated
   physical seed) instead.
6. **Keep evidence.** Record the fatal log, source/target checks, and any
   manual state or checkpoint change before resuming.

## Related limitations

- Full sync (`sync_mode=all`) into a viewless target that would include
  time-series collections is refused by the full-sync guard. Splitting into a
  logical full sync followed by incremental replay is also unsafe because the
  full sync re-buckets collections with target-generated bucket `_id`s while
  incremental replay uses source bucket `_id`s. An empty viewless time-series
  target can only be seeded from a verified consistent physical copy that
  preserves bucket `_id`s, followed by incremental replay from the matching
  source oplog position.
- Cross-FCV windows (legacy viewful buckets before 9.0, viewless buckets after
  9.0) and `upgradeDowngradeViewlessTimeseries` DDL are rejected rather than
  approximated.
- Viewless time-series replay onto a `mongos` target is unsupported.
