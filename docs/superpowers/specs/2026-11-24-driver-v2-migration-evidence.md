# Evidence index — driver v1.17.9 → v2.10.1 migration spec

Companion to `2026-11-24-driver-v2-migration-design.md`. Every numeric or
behavioural claim in the spec resolves to one of the IDs below, and each ID
resolves to a retained, re-runnable artifact.

All measurements were taken on worktree
`/Users/zhongli/GolandProjects/MongoShake-driver-v2`, branch
`feat-948-driver-v2-migration`, baseline `a6f2f3c` (= `origin/develop` fetched
2026-11-24). Driver-side facts come from the Go module cache at
`/Users/zhongli/go/pkg/mod/go.mongodb.org`, downloaded via
`/opt/homebrew/bin/go mod download`.

| ID | Claim covered | Artifact |
|---|---|---|
| A1 | Repo footprint: 126 files referencing the driver, 285 import lines, 47 production / 79 test files, 628 `primitive.*` occurrences across 69 files, 1548 `bson.D`, 6 mtest files / 79 occurrences, 4 `DecodeBytes` sites, 6 `CompareTimestamp` sites, 106 `_test.go` total | `docs/superpowers/specs/artifacts/driver-v2-footprint.txt` section [1] |
| A2 | Import-path histogram (13 distinct paths, sums to 285); `bsontype` matches 4 files but only 3 are real imports (`collector/filter/orphan_filter.go:17` is a C++ header comment); the two `x/` internal-path references | `docs/superpowers/specs/artifacts/driver-v2-footprint.txt` sections [2][3][4] |
| A3 | Line-number-verified call sites of removed/changed APIs and of the four persistence/wire surfaces | `docs/superpowers/specs/artifacts/driver-v2-footprint.txt` section [5] |
| A4 | `readConcern` values actually passed (`""` / `local` / `majority`); the 9 distinct `mtest.*` symbols and their counts | `docs/superpowers/specs/artifacts/driver-v2-footprint.txt` sections [6][7] |
| A5 | Version pins: `go.mod:3` go 1.21, `:5` toolchain go1.27.3, `:20` driver v1.17.9; `go.work:1` go 1.27.3; `tools/go.mod` go 1.24.5 + driver v1.17.6; CI `go-version-file: go.work`; README:91 already requires Go 1.27.3; worktree `go build ./...` exit 0 | `docs/superpowers/specs/artifacts/driver-v2-footprint.txt` sections [8][9] |
| A6 | Go directive per v2 release, fetched from goproxy.cn `.mod` files: 1.18 through v2.2.3, 1.19 from v2.3.0 to v2.8.2, 1.25.0 from v2.9.0 onward | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [1] |
| A7 | Minimum server/wire version per driver version, and the fatal enforcement path (the topology fsm sets `CompatibilityErr`, and server selection returns it from every call — both quoted with driver-side file:line in the artifact) | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` sections [2][3] |
| A8 | APIs removed in v2 that the repo uses: `CompareTimestamp` (absent from the whole v2.10.1 module), `SingleResult.DecodeBytes`, `readconcern.New(Level(...))`, `mtest` moved to `internal/` | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [5] |
| A9 | APIs/paths unchanged in v2.10.1: `x/bsonx/bsoncore`, `x/mongo/driver/connstring`, `MarshalExtJSON(val, canonical, escapeHTML)`, `ErrNoDocuments` message string, nil-ctx guards in both v1 and v2 | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [6] |
| A10 | Mock-server injection still feasible without internal packages: `ClientOptions.Deployment` is an exported field and `drivertest.NewMockDeployment` is on the public `x/` path (both quoted with driver-side file:line in the artifact); copying `internal/mtest` wholesale is not viable (2750 lines, 7 internal deps); driver license is Apache-2.0 | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [7] |
| A11 | Prior driver-migration defect precedent: commit `21e6d12` (#1042) — mgo wrote ckpt as BSON timestamp(0x11), go-driver refused to decode into int64, failure in `Get()` before `Update()` so rerunning full sync cannot clear it | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [9] |
| A12 | Explicit non-verification list: no live pre-4.4 handshake experiment, no byte-level BSON equivalence measurement, no exhaustive options/bson API diff, no official migration guide consulted | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [10] |
| A13 | Cross-driver probe (both drivers required in one scratch module): `readconcern.Local()`/`Majority()` marshal identically; `writeconcern.Majority()` differs under *generic* struct marshaling (v2 emits `journal: null`) but the wire format is identical because v2's dedicated `MarshalBSONWriteConcern` only appends `j` when `Journal != nil`. Consequence: tests must compare against the same version's constructor, not via `bson.Marshal` | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [11] |
| A14 | `Timestamp.Compare` exists on both driver lines with byte-identical implementations (same `Equal`/`Before` switch, same -1/0/+1 contract); v1 marks the free function `CompareTimestamp` deprecated in favour of it. So P5 needs no repo-owned helper | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [12] |
| A15 | Neither driver line sorts `bson.M` keys (both iterate `val.MapKeys()` directly), so multi-key map encoding is non-deterministic on v1 itself — observed as 18/20 ExtJSON failures across repeated runs of one corpus case. Byte-identity gates are therefore only achievable for ordered (`bson.D`) payloads; the adopted resolution is layered assertions | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [13] |
| A16 | `SetConnectTimeout(0)` keeps meaning "no added dial timeout" under v2: each line wraps a timeout context only when the configured value is non-zero — v1.17.9 at `mongo-driver@v1.17.9/x/mongo/driver/topology/connection.go:201-213`, v2.10.1 at `mongo-driver/v2@v2.10.1/x/mongo/driver/topology/pool.go:1224-1233` (v2's `connection.go` retains the explanatory comment at `:251-252` but not the branch). Source-level verification only; no live dial experiment was run | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [14] |
| A17 | The public mock API is asymmetric: v1's mock deployment is unexported inside `mtest`, while v2 exports `drivertest.NewMockDeployment` on the public `x/` path. A repo-owned mtest replacement therefore **cannot land before the flip** | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [15] |
| A18 | The three mtest response constructors and the `WriteError`/`CommandError` structs are byte-identical between v1 and v2 (empty diff), so they can be reimplemented verbatim with Apache-2.0 attribution. Also records the exact repo usage surface the replacement must expose | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [16] |
| A19 | `bsontype.X` → `bson.X` is **not** a plain rename: v1 names constants without a prefix (`bsontype.Array`) while v2 uses `bson.TypeArray`. Only the type name `bsontype.Type` → `bson.Type` is prefix-free. A naive rule yields undefined symbols | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [17] |
| A20 | v2 has no `SetDeployment` setter (zero matches), so a mock harness must assign the exported `Deployment` field; `MockDeployment.AddResponses` confirmed on the public `x/` path (driver-side file:line quoted in the artifact) | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [18] |
| A21 | Decode type mapping is a **separate anchor class** from the byte-identity corpora: v1 propagates the destination container's Go type to nested subdocuments, and no single global v2 mode reproduces that (cross-driver probe output recorded verbatim). The corpora stayed green because `ParsedLog`'s fields are explicitly typed, while 15 `.(bson.M)` assertion sites at the pre-flip commit `9155096` and four tests went red. The approved unconditional `DefaultDocumentM()` remedy was **refuted by experiment** (it newly broke the lazy/v2-diff writer test and DDL field ordering for `dropIndexes` / `refineCollectionShardKey`); the shipped remedy uses the public `Decoder.SetRegistry` with per-container decoders (`common/bson_decode.go`), and a further regression — BSON `Undefined` no longer rejected into document containers — was found and fixed. Anchors: `common/bson_decode_test.go` (`TestUnmarshalBSONNestedDocumentType`, `TestUnmarshalBSONRejectsUndefined`) | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [19] |
| A22 | G3 version matrix on the migrated code: 8.0.10 full suite 20/20 ok; 7.0.48 and 8.0.4 subsets clean; 4.4/5.0/6.0 fail only on features those servers lack, and none reproduces on the 7.0 baseline, so no migration regression. Floor verified empirically — 4.0.28 (wire 7) and 4.2.24 (wire 8) rejected with "requires at least 9 (MongoDB 4.4)", 4.4.30 accepted. Also records a product limitation independent of the driver: `applyOps` DDL `dropIndexes` replay returns ok but silently no-ops below 7.0. Coverage caveats: sharding/config env vars pointed at 7.0 for every target, and 5.0/6.0/7.0/8.0.4 ran a subset only | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [20] |
| A23 | G4 upgrade takeover: four end-to-end legs (v1→v2 and v2→v1, each covering lazy and eager decode) all pass — 12590/12590 documents, canonical EJSON byte-identical, zero duplicate `_id`, v2 resumes from the v1 checkpoint via `incr`. A cross-version harness ran each side's production parser over the other's spool with 0 decode errors. One failure (restart onto an un-drained spool) is pre-existing: the v1→v1 control fails identically and `StartDiskApply()` has a single call site unreachable from the `incr` restart path | `docs/superpowers/specs/artifacts/driver-v2-version-matrix.txt` section [21] |

## Correction log

The three research subagents initially measured the **main checkout**
(`/Users/zhongli/GolandProjects/MongoShake`, then on branch
`fix-1046-oplog-first-read-gap` at `0e90b74`), which reported 117 files / 265
import lines / 616 `primitive.*` / 1458 `bson.D` / 96 test files. Those numbers
are **stale for this work**. Every count in the spec was re-measured on the
worktree baseline `a6f2f3c` and the values in A1 supersede them.

One subagent inference was also corrected by direct measurement: it was
initially assumed that v2.8.2 still supported MongoDB 3.6 (because its Go floor
is unchanged). Section [2] of the version-matrix artifact shows v2.8.2 already
requires wire 8 / MongoDB 4.2. The server-floor cliff therefore begins at
**v2.2.0**, not at v2.9.0 — the Go-floor cliff and the server-floor cliff are
two different boundaries.