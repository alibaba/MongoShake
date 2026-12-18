# Branches and support policy

MongoShake maintains two long-lived lines. They exist because the MongoDB Go
driver v2 line refuses to talk to servers older than MongoDB 4.4, and some users
are still on 3.6 / 4.0 / 4.2.

| Branch | Go driver | Minimum MongoDB | Role |
|---|---|---|---|
| `develop` | v2.10.1 | **4.4** | Mainline. All new features land here. |
| `support/driver-v1` | v1.17.x | 3.6 | Compatibility line. Fixes only. |

`develop` is the default branch. `support/driver-v1` is not a feature branch and
is never merged into `develop`; it diverges permanently.

## What `support/driver-v1` accepts

**Accepted**

- Data-correctness fixes: anything that can lose, duplicate, reorder or corrupt
  replicated data, or stall replication.
- Security fixes, including dependency updates that address a vulnerability.
- Build and CI fixes needed to keep the line releasable.

**Not accepted**

- New features, new configuration keys, new tunnelling or fetch modes.
- Performance work that is not fixing a correctness or availability problem.
- Refactors, dependency upgrades without a security or correctness reason.
- Anything that would raise the minimum MongoDB version on this line.

If a change does not clearly fall into "accepted", it does not go to this line.
The default is **no backport**.

## How to backport

1. Land the fix on `develop` first. A fix that exists only on the compatibility
   line will be lost the next time someone syncs the two.
2. Label the `develop` PR or its issue `backport/driver-v1`. Without the label,
   no backport happens.
3. Cherry-pick with `-x` so the source commit is recorded in the message:
   ```bash
   git checkout support/driver-v1
   git cherry-pick -x <commit>
   ```
4. Open a PR **targeting `support/driver-v1`**. CI runs on pull requests against
   any branch, and on pushes to this branch, so the change is gated either way.
5. If the cherry-pick conflicts, resolve it on the compatibility line and say so
   in the PR body. Do not silently rewrite the fix.

Because the driver APIs differ between the lines, a cherry-pick will often need
adjustment: `primitive.*` versus `bson.*`, `bson.Unmarshal` versus
`utils.UnmarshalBSON`, `options.Update()` versus `options.UpdateOne()`. Treat a
conflict as a signal to re-check the semantics, not just to make it compile.

## Merge method

Do **not** squash-merge pull requests that touch either line's shared history.
Squashing collapses the mechanical / semantic separation that makes large changes
reviewable, and it breaks `cherry-pick -x` traceability between the lines. Use a
merge commit or rebase-merge.

## End of life

There is no fixed EOL date. The compatibility line is retired when **all** of the
following hold:

- MongoDB 3.6, 4.0 and 4.2 are past their official end-of-life (already true), and
- no supported deployment is known to depend on them, and
- the line has had no accepted fix for two consecutive release cycles.

Until then it stays open, with the narrow scope above. Users on those servers
should plan a server upgrade; the compatibility line is a transition aid, not a
permanent alternative.

## Release tagging

Releases from the compatibility line must be distinguishable from mainline
releases. Tag them with a `-driver-v1` suffix, for example
`release-v2.8.10-driver-v1-YYYYMMDD`, so a user can tell from the tag alone which
driver and therefore which server floor a release carries.
