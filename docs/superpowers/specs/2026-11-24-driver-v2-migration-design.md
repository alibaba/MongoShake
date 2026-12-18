# Migration: MongoDB Go driver v1.17.9 → v2.10.1

Aone requirement 80425687 · GitHub issue #948 · design spec (SDD)

Tracking: **#1070** is the umbrella issue for this migration and the two-branch
maintenance policy. #948 is the originating community question and will be
answered and closed once a release carrying the v2 driver ships. The pre-existing
un-drained-spool restart stall found during G4 is filed as **#1069**.

Worktree `/Users/zhongli/GolandProjects/MongoShake-driver-v2`, branch
`feat-948-driver-v2-migration`, baseline `a6f2f3c`. Every numeric claim below
resolves to an evidence ID in
`docs/superpowers/specs/2026-11-24-driver-v2-migration-evidence.md`, which in
turn resolves to a retained, re-runnable artifact.

## Decision record

| Decision | Choice | Rationale |
|---|---|---|
| Target driver | **v2.10.1** | Newest v2. Chosen by the requirement owner with full knowledge of both costs below. |
| Go floor | `go.mod` go directive **1.21 → 1.25.0** | v2.9.0+ requires go 1.25.0 (A6). CI is unaffected: it reads `go-version-file: go.work`, already 1.27.3 (A5). `README.md:91` already declares Go 1.27.3, and `GOTOOLCHAIN=auto` lets older toolchains download it — so the user-facing build story barely changes. |
| Server floor | **MongoDB ≥ 4.4**, losing 3.6 / 4.0 / 4.2 | v2.10.1 hard-enforces wire ≥ 9 (A7). Accepted explicitly, mitigated by the v1 branch below. |
| Old-server users | **Retain a v1 maintenance branch** | Matches the requirement text ("必要时保留2个驱动版本的开发分支"). |
| Migration mechanics | **Scripted mechanical rewrite + semantic fixes in separate commits** | Go type identity forces an atomic flip; reviewability comes from separating mechanical from semantic, not from a permanent shim. |
| Spec location | `docs/superpowers/specs/` | Keeps this multi-phase program apart from the per-issue `docs/fix-*.md` specs. |

Two alternatives were rejected: a repo-owned type-alias layer (touches all 126
files twice and leaves a permanent indirection), and dual build tags in one tree
(doubles the CI matrix and duplicates the chosen branch strategy).

## Why now

v1.x is deprecated and stops receiving security patches, bug fixes and feature
updates after 31 January 2026 (issue #948). The repo is on v1.17.9 (A5).

## Compatibility verdict

The driver's minimum server version is **enforced in code, fatally** — not a
documentation statement. `fsm.go` sets `CompatibilityErr` when the server's wire
version is below the floor, and `topology.go` returns that error from *every*
server selection, so no operation can proceed (A7).

| Driver | Go directive | min wire | Server floor |
|---|---|---|---|
| v1.17.9 (current) | 1.21 (repo) | 6 | 3.6 |
| v2.0.0 – v2.1.0 | 1.18 | 6 | 3.6 |
| v2.2.0 – v2.3.1 | 1.18 / 1.19 | 7 | 4.0 |
| v2.4.0 – v2.8.2 | 1.19 | 8 | 4.2 |
| **v2.9.0 – v2.10.1** | **1.25.0** | **9** | **4.4** |

Source: A6, A7. Two consequences worth stating plainly:

1. **The Go-floor cliff and the server-floor cliff are different boundaries.**
   The server floor starts rising at v2.2.0, long before the Go floor rises at
   v2.9.0. v2.1.0 is the only v2 line whose server coverage is identical to
   today's.
2. **MongoShake already cannot talk to 2.6 / 3.0 / 3.2 / 3.4**, despite
   `cmd/collector/sanitize.go:649` advertising `>= 2.6.0` and
   `common/define.go:86` defining `VarMongoVersion26`. That inconsistency is
   pre-existing and **out of scope** here (see below).

Legacy `isMaster` / OP_QUERY handshake support is retained in all three driver
lines examined, so the loss of 3.6–4.2 is purely the wire-version floor, not a
handshake-protocol removal (A7 artifact, section [2] discussion).

## Scope

**In scope**

- Main module: all 126 files referencing the driver (47 production, 79 test),
  285 import lines (A1).
- `tools/` module: `tools/pre-split/pre_split.go` is the single most
  driver-coupled file in the repo and carries its own UUID registry/codec. It
  lives in a second workspace module (`tools/go.mod`, go 1.24.5, driver
  v1.17.6 — A5) and is migrated as a separate stage with its own `go.mod` edit.
- Test infrastructure that the driver change breaks (L3 below).
- Cross-driver format-compatibility anchors (L4 below).
- Branch split, backport rules, and the user-facing announcement.

**Out of scope** (do not fix opportunistically — one issue, one commit)

- The `>= 2.6.0` claim in `cmd/collector/sanitize.go:649`.
- Pre-existing error-handling fragility that v2 does not change:
  `err.Error() == mongo.ErrNoDocuments.Error()` string comparison, and
  value-vs-pointer type switches on `mongo.BulkWriteException`.
- Any unrelated bug found along the way. Record it, file it separately.

**Follow-up discovered during G4 verification — filed as #1069, since fixed
upstream:** restarting onto an **un-drained disk spool** hung at `store disk and no
apply` with the target frozen. `StartDiskApply()` had exactly one production call
site (`collector/coordinator/replication.go:376`) inside the document-replication
completion path, but a restart whose checkpoint carries a spool name always
selects `incr`, so the spool was never drained. This was **pre-existing**: a v1→v1
control failed identically and the relevant logic was unchanged by the migration
(A23).

Upstream commit `a241640` ("fix: Pebble spool recovery and prevent missed writes
during replay handoff", #1069 / PR #1073) fixes it, touching exactly the files the
diagnosis named (`collector/coordinator/utils.go`, `collector/persister.go`,
`collector/syncer.go`). Both branches here are rebased onto a develop that
contains it, so the G4 b1/b2 stall shape is no longer expected to reproduce. The
A23 record is kept as the historical finding, not as a current defect.

## Branch strategy

Decided with the requirement owner:

- **`develop` carries driver v2.10.1.** A long-lived compatibility branch
  **`support/driver-v1`** carries driver v1.17.x for users on MongoDB 3.6 / 4.0 /
  4.2. This is a new naming namespace; the repo's existing conventions are
  `feature-<version>`, `bugfix-<version>` and `fix-<issue>-<slug>`.
- **Fork point:** cut `support/driver-v1` from `develop` **after the pre-flip work
  has merged but before the flip commit**. Cutting it earlier would strand the
  compatibility branch on an older baseline and lose the six dual-version
  improvements (corpus guards, `Raw` rename, named concern constructors,
  one-step `Connect`, `Timestamp.Compare`).
- **Backport rule:** data-correctness and security fixes go to both branches; new
  features land only on the v2 mainline.
- **Maintenance boundary (no hard EOL date):** `support/driver-v1` accepts only
  data-correctness and security fixes, never new features. The announcement must
  state that MongoDB 3.6 / 4.0 / 4.2 are themselves past official end-of-life, so
  the branch is a transition aid and users should plan a server upgrade. A dated
  EOL was considered and rejected in favour of a scoped mandate.
- **Announcement** (README + Release Note) must state: source and target MongoDB
  **≥ 4.4**, build requires **Go ≥ 1.25**, and users on 3.6 / 4.0 / 4.2 should
  stay on `support/driver-v1`.

## Design

The work is split into **pre-flip** commits (valid on *both* drivers, therefore
individually mergeable and testable on a working driver) and the **atomic flip**.
This split was derived from direct verification: v1 already exposes
`mongo.Connect(ctx, …)`, `writeconcern.Majority()`, `readconcern.Local()` /
`Majority()`, and `SingleResult.Raw()` alongside the v1-only forms. Maximising
the pre-flip set is what keeps the atomic flip small.

Layer mapping: the originally approved L1 (connection factory) and L2 (removed
APIs) layers are refined into **P1–P5** below, because verification showed most
of their content is expressible on both drivers and therefore does not belong
inside the atomic flip. L0 (mechanical), L3 (test infrastructure) and L4
(format anchors) are unchanged.

### P1 — connection construction (pre-flip)

`common/community_client.go:95` uses `mongo.NewClient(clientOps)` followed by
`client.Connect(ctx)` at `:99`. v2 removes both. Replace with the one-step
`mongo.Connect(ctx, clientOps)`, which is valid on v1 today; the flip then only
drops the `ctx` argument.

### P2 — write concern (pre-flip)

`common/community_client.go:62`:
`writeconcern.New(writeconcern.WMajority())` → `writeconcern.Majority()`.
v2 deletes `New` / `Option` / `WMajority`; `Majority()` exists in both.

**Wire-safe, verified by probe (A13).** Both constructors are literally
`&WriteConcern{W: "majority"}` with `Journal` nil. Generic `bson.Marshal` of the
struct *does* differ (v2 has no `MarshalBSONValue`, so it emits `journal: null`),
but the driver does not use generic marshaling for the wire: v2's dedicated
`MarshalBSONWriteConcern` appends `j` only when `Journal != nil`. The command
document is `{w: "majority"}` on both lines.

**Test-design consequence:** do **not** assert concern equivalence with
`bson.Marshal` — that measures the wrong layer and yields a false red. Compare
against the same driver version's constructor instead
(`assert.Equal(t, writeconcern.Majority(), opts.WriteConcern)`), which works on
both lines because testify uses `reflect.DeepEqual`.

### P3 — read concern (pre-flip)

`common/community_client.go:56`:
`readconcern.New(readconcern.Level(readConcern))` → a switch mapping to the named
constructors. The repo only passes `""`, `"local"`, `"majority"` today (A4), but
v1's `Level(x)` accepts any string, so map **all five** levels v2 can express
(`local`, `majority`, `linearizable`, `available`, `snapshot`) to avoid narrowing
the accepted range. `""` keeps leaving the read concern unset. All five
constructors exist in v1 too, and `readconcern.Local()` marshals identically on
both lines (A13).

**Boundary requirement:** an unrecognised non-empty value must return an error,
not silently fall through to "no read concern". Today `Level(x)` accepts any
string; a naive switch would quietly drop it. This is a system boundary
(config-derived input), so it warrants validation.

### P4 — `DecodeBytes` → `Raw` (pre-flip)

Four sites (A3): `common/community_client.go:158`, `:288`, `:301`, and
`common/db_opertion.go:53`. v1 declares both methods with the identical
signature `(bson.Raw, error)`; v2 keeps only `Raw()`. This is a pure rename with
no semantic change, and all four callers already consume the result via
`res.Lookup(...)`.

### P5 — timestamp comparison (pre-flip)

`primitive.CompareTimestamp` is **absent from the entire v2.10.1 module** (A8).
Six production call sites, all in `collector/batcher.go` on the
checkpoint / batching boundary path (A3).

No repo-owned helper is needed. v1 deprecates `CompareTimestamp` in favour of the
method `Timestamp.Compare`, and **both driver lines implement that method
identically** (A14) — same `Equal` / `Before` switch, same -1/0/+1 contract. So
the fix is `primitive.CompareTimestamp(a, b)` → `a.Compare(b)`, which compiles on
v1 today and on v2 after the flip, with provably unchanged semantics.

Adding a wrapper would be an abstraction with a single caller pattern and no
behaviour of its own; it is deliberately not introduced.

### L0 — the atomic mechanical flip

Everything that cannot be expressed on both drivers at once:

1. Import path rewrite `go.mongodb.org/mongo-driver/…` →
   `go.mongodb.org/mongo-driver/v2/…` (285 lines, A2).
2. `primitive.X` → `bson.X` (628 occurrences across 69 files, A1); drop the
   `bson/primitive` import and ensure `bson` is imported.
3. `bsontype.X` → `bson.X` in the **3** files that really import it (A2 — the
   fourth match, `collector/filter/orphan_filter.go:17`, is a comment about a
   MongoDB C++ header and must not be touched).
4. `bsoncodec` / `bsonrw` → `bson` in `tools/pre-split/pre_split.go`; v2 merges
   those packages into `bson` and removes `RegistryBuilder`.
5. `mongo.Connect(ctx, opts)` → `mongo.Connect(opts)` (P1's residue).
6. `go.mod`: require `go.mongodb.org/mongo-driver/v2 v2.10.1`, raise the go
   directive to `1.25.0`, drop the v1 require. `tools/go.mod` separately.

**What does NOT change:** `bson.D` / `M` / `A` / `E` / `Raw` / `RawValue` /
`Marshal` / `Unmarshal` / `MarshalExtJSON` keep their names, so the 1548 `bson.D`
occurrences (A1) need no edit. `x/bsonx/bsoncore` (used by `oplog/lazy.go:11`)
and `x/mongo/driver/connstring` (used by `common/retry_writes_test.go:8`) keep
their paths (A9). `MarshalExtJSON(val, canonical, escapeHTML)` is signature-
identical (A9). The repo uses none of `SetMaxTime` / `SetSnapshot` /
`SetSocketTimeout`, so those removals are moot (A9 artifact, section [8]).

**Proof of mechanical purity:** the rewrite is generated by a re-runnable
script. Re-running it on the flipped tree must produce an **empty diff**. That
is the evidence a reviewer needs to trust the mechanical bulk — 285 import lines
plus 628 symbol occurrences (A1, A2) — without reading each edit individually.

### L3 — test infrastructure

**mtest (6 files, 79 occurrences, 9 distinct symbols — A1, A4).** v2 moves
`mongo/integration/mtest` to `internal/integration/mtest`, so these files cannot
compile. Copying it wholesale is not viable: 2750 lines dragging 7 internal
packages (A10).

Instead build a small repo-owned helper on the **public** API that mtest itself
uses: `ClientOptions.Deployment` is an exported field, and
`drivertest.NewMockDeployment` remains on the public `x/` path (A10, which quotes
both with their driver-side locations). Reimplement the three response
constructors plus `WriteError` / `CommandError` (upstream keeps them in a
120-line `deployment_helpers.go`), preserving the nine call shapes so the six
test files need **only an import change**. Driver license is Apache-2.0 (A10);
attribute any copied code.

**Session.** v2 turns `Session` from an interface into a struct and removes
`SessionContext`. Session/transaction APIs appear only in tests
(`integration/txn_pin_test.go`, `tests/integration/barrier/barrier_live_test.go`),
so production is unaffected.

**Timing constraint (A17):** this replacement **cannot land before the flip**.
v1's mock deployment is unexported inside `mtest`; only v2 exposes
`drivertest.NewMockDeployment` on a public path. So L3 belongs in the same commit
as the flip, not in the pre-flip stage.

**What the replacement must expose (A18, measured):** nine symbols, and only six
`mtest.T` members — `AddMockResponses`, `Run`, `Client`, `GetAllStartedEvents`,
`GetStartedEvent`, plus the embedded `*testing.T`. Nothing uses `Coll`, `DB`,
`Options`, `Close`, `ClearMockResponses` or failpoints, and all nine
`NewOptions()` calls are `.ClientType(mtest.Mock)` with no other configuration.
The three response constructors and the two error structs are byte-identical
between driver lines, so they can be reimplemented verbatim with attribution.

**Sensitivity requirement.** After replacement, each of the six files must be
mutation-tested: deliberately break the behaviour under test and confirm the
test goes red. A mock helper that silently accepts everything would turn real
coverage into fake green. Five of the six files genuinely require injected
responses — a real server cannot deterministically produce a write error at
batch index 7 or 99, an arbitrary command code 13/66, or a spoofed
`collStats.timeseries` field.

### L4 — format-compatibility anchors

This is the largest hidden risk. Four surfaces are visible **across processes
and across versions**, and a driver change can alter their bytes:

| Surface | Site | Failure mode |
|---|---|---|
| pebble disk queue | `collector/syncer.go:700` writes, `:673` reads (`bson.Marshal(&log.ParsedLog)`) | After upgrade, restart cannot read the v1-written queue → **incremental data loss** |
| checkpoint document | `collector/ckpt/ckpt_operation.go:29` + custom `UnmarshalBSON` | Taking over an existing checkpoint fails |
| Kafka tunnel | `tunnel/kafka_writer.go:148`, `MarshalExtJSON(…, true, true)` | **Downstream-visible wire format change** |
| applyOps payload | `oplog/oplog.go:76`, `:297` | Target-server-visible change |

The precedent is #1042 (A11): mgo wrote `ckpt` as BSON timestamp `0x11`, the
go-driver struct declared `int64` and refused to decode it, and the collector
exited at the full→incremental handover. Crucially the failure happened in
`Get()` **before** `Update()` ever wrote, so rerunning full sync could not clear
it. A format regression here is not self-healing.

**Design: golden corpus, generated pre-flip.**

1. Before the flip, while v1 is still the dependency, generate a corpus of
   representative values and serialize them through the **three** surfaces the
   corpora actually anchor: the disk-queue BSON round trip, the Kafka ExtJSON
   string, and the checkpoint document. Commit the bytes as `testdata`. The
   fourth surface, the applyOps payload (`oplog/oplog.go:76`, `:297`), has no
   dedicated golden: both sites marshal through the same `ParsedLog.MarshalBSON`
   (`oplog/lazy.go:281`, promoted onto `PartialLog`) that the corpus already pins,
   so it is covered transitively rather than by an anchor of its own. A dedicated
   applyOps golden, if wanted, belongs to the flip stage.
2. After the flip, assert (a) v2 decodes every golden losslessly, and (b) **layered
   encoding assertions**: for cases whose documents are all ordered (`bson.D`),
   v2 re-encodes to byte-identical output, for both the disk-queue round trip and
   the ExtJSON string; for a dedicated multi-key-map case, compare semantically
   (decode, then compare values) instead of by bytes.

**Why layered rather than uniformly byte-identical (A15):** neither driver line
sorts `bson.M` keys — both iterate `val.MapKeys()` directly, and Go randomizes map
iteration order. A multi-key map therefore encodes differently across runs of the
*same* driver. This was discovered empirically while building the corpus: one case
with a two-key `UniqueIndexes` failed its ExtJSON assertion 18 times out of 20
repeated runs on v1 itself. `ParsedLog`'s only map field is `UniqueIndexes`;
`Object`, `Query` and `DocumentKey` are `bson.D`. A uniform byte-identity gate is
unachievable, and dropping multi-key maps from the corpus would lose coverage of a
shape production actually produces (`UniqueIndexes` is generated by the collision
matrix).

This avoids keeping v1 in `go.mod` permanently.

**Corpus coverage must include every dangerous field of `ParsedLog`:**
`Timestamp`; `*Binary` (`ui`); `bson.Raw` (`lsid`, `prevOpTime`); the `omitempty`
`*int64` fields (`h`, `txnNumber`) in both nil and non-nil states, plus `Term`
(`t`), which is also `*int64` but tagged `bson:"t"` **without** `omitempty`
(`oplog/oplog.go:29`); `bson.M` (`uk`); `bson.D` key ordering; and the 8.0-era
`MultiOpType` / `Upsert`.
Also cover the BSON types the collision matrix and hasher switch on:
`MinKey`, `MaxKey`, `Decimal128`, `DateTime`, `Regex`, `CodeWithScope`,
`Undefined`, `ObjectID`.

**Why this is necessary rather than paranoid:** byte-level BSON equivalence
between v1 and v2 has **not** been measured (A12). Type definitions and `IsZero`
methods were compared statically only. The corpus exists to convert that
assumption into evidence.

#### L4 addendum — byte identity covers ENCODING only (A21)

The corpora above assert marshal round-trip bytes. They say nothing about the Go
type a decoder picks for a **nested** subdocument, and they cannot: `ParsedLog`'s
fields are explicitly typed (`bson.D`, `bson.M`, `bson.Raw`), so no dynamic type
choice is exercised. The flip showed this is a separate failure surface — v1
propagated the destination container's type to nested subdocuments, v2 does not,
and 15 `.(bson.M)` assertion sites plus four tests went red while both corpora
stayed green (A21).

**A decode-type-mapping anchor is therefore a required anchor class of its own:**
decode a document with nested subdocuments into `bson.M`, `bson.D` and
`map[string]interface{}` and assert the nested dynamic types — plus a mixed
struct, because production shapes mix both containers in one document. Such
anchors now exist at `common/bson_decode_test.go`:
`TestUnmarshalBSONNestedDocumentType` and `TestUnmarshalBSONRejectsUndefined`.
They pin `common/bson_decode.go`, which restores v1 nesting through the public
`Decoder.SetRegistry` with per-container decoders; an unconditional
`DefaultDocumentM()` was refuted by experiment because it forces `bson.M` even
inside `bson.D` destinations (A21).

**Two mechanisms are required, not one.** The helper above only covers
package-level `bson.Unmarshal`. Driver-mediated decodes — `SingleResult.Decode`,
`Cursor.Decode`, `Cursor.All` — use the **client's** registry and are unaffected by
it. A rebase onto an advanced develop exposed this: new upstream
`collector/ckpt/anchor_adjust.go` reads through `.Decode()` / `cursor.All()` and
then asserts `.(bson.M)`, so the anchor guard's fail-closed behaviour silently
broke — a production correctness bug, not merely a red test. The fix installs the
same registry on the client via `ClientOptions.SetRegistry`, at every production
client construction site (`utils.V1DecodeRegistry()`).

So the anchor class must cover **both** paths: package-level unmarshal AND
client-mediated decode. `common.TestClientDecodeNestedDocumentType` and
`quorum.TestMakeSessionClientRestoresV1Nesting` pin the second path; mutation
showed the quorum site had no coverage at all before it was added. When new
upstream code constructs a mongo client, it must install the registry too.

## Invariants

1. Retry classification must not change silently. `executor/operation.go:140`
   decides retryability via `mongo.IsNetworkError(err) || mongo.IsTimeout(err)`.
   v2 removes `topology.ErrServerSelectionTimeout` from `IsTimeout`'s sentinel
   list (the sentinel no longer exists) and produces `context.DeadlineExceeded`
   through CSOT instead. A test must prove server-selection timeout is still
   classified retryable.
2. Persisted state written by v1 must remain readable by v2 (L4).
3. Downstream-visible ExtJSON must not change **for ordered documents**: the bytes
   of `bson.D` payloads must be identical across the migration. Map key order is
   unspecified behaviour on both driver lines and was never stable, so
   map-containing payloads are guarded by semantic equality instead (A15, L4).
4. The defensive copies around `Cursor.Current` in
   `collector/docsyncer/doc_reader.go` and `collector/reader/oplog_reader.go`
   are a documented contract about buffer reuse. **Keep them**, even though v2
   leaves the signature unchanged.
5. Every semantic change carries a red/green test.
6. One issue, one commit. Mechanical and semantic changes never share a commit.

## Tests — red/green anchors

| Anchor | Red before | Green after |
|---|---|---|
| timestamp ordering at the batcher boundary | table-driven cases pinning the -1/0/+1 contract: equal `T` differing `I`, cross-second, zero value | P5 |
| read-concern boundary | unknown non-empty value must error, not silently drop | P3 |
| connection factory | assert the options actually handed to the driver for each connectMode × concern combination | P1–P3 |
| `DecodeBytes` → `Raw` | each of the 4 callers keeps its original lookup semantics | P4 |
| golden corpus | v2 cannot yet decode / re-encode identically (generated pre-flip, asserted post-flip) | L0 + L4 |
| `IsTimeout` classification | server-selection timeout treated as non-retryable | flip |
| mtest replacement | mutation of the behaviour under test must turn each of the 6 files red | L3 |
| upgrade takeover | v1-written checkpoint + disk queue, v2 collector takes over | G4 |

## Verification gates

| Gate | Command | When |
|---|---|---|
| G0 | `go build ./...` · `(cd tools && go build ./...)` · gofmt · `go vet -composites=false ./...` · the no-server CI subset (`.github/workflows/ci.yml:74-91`) | **every commit** |
| G1 | `source .env.test` → unset the two SSL vars → `go test -p 1 ./... -timeout 40m` | after each semantic commit |
| G2 | `go test -tags integration ./integration -run <relevant>`; full `./integration` at the end | semantic commits + final |
| G3 | version matrix **4.4 / 5.0 / 6.0 / 7.0 / 8.0** | final |
| G4 | upgrade takeover: v1 worktree `go run ./cmd/collector` writes checkpoint + disk queue, then the v2 collector takes over; assert no loss and no duplication | final |

Notes that materially affect execution:

- **G1 failures must be attributed before any code change**: targeted single
  test → single package → the *same command* on a `develop` baseline worktree.
  Package-level parallelism produces false failures; `-p 1` is mandatory.
- **G3 must include 4.4** — it is the new floor, so it becomes a required test
  target rather than an optional legacy one. Locally available images are 4.4,
  7.0, 8.0.4, 8.0.10; 5.0 and 6.0 need pulling. **Pin 8.0 patch numbers**: the
  floating `mongo:8.0` tag hits the SERVER-121912 kernel guard on this host and
  exits immediately.
- **G4 must use `go run` on both sides.** Executing freshly built standalone
  binaries on this host gets them SIGKILLed by endpoint security; the failure
  masquerades as an empty log plus `exit status 1`.
- Servers below 4.4 **cannot be tested with v2 at all**. Any legacy-server
  regression coverage belongs to the v1 branch.

## Risks and open items

| Item | Status |
|---|---|
| BSON byte equivalence v1 ↔ v2 | **Unproven** (A12). L4 is the mechanism that proves it. If the corpus shows a difference, the flip is blocked until a compatibility shim or a format migration is designed. |
| `SetConnectTimeout(0)` at `common/community_client.go:84` (baseline line) | **Closed — source-verified (A16).** Each line wraps a dial timeout only when the configured value is non-zero: v1.17.9 guards `if c.config.connectTimeout != 0` at `mongo-driver@v1.17.9/x/mongo/driver/topology/connection.go:201-213`, and v2.10.1 keeps the same guard at `mongo-driver/v2@v2.10.1/x/mongo/driver/topology/pool.go:1224-1233`, with an explicit comment that `connectTimeout=0` means "infinite". So `0` still means "no added dial timeout" after the flip. Scope limit: this is a reading of the two implementations, **not** a live dial experiment. |
| Reading exported `clientOps` fields (`common/change_stream.go`, `community_client.go`) | v2 keeps the fields examined so far, but the options surface was not diffed exhaustively (A12). Compile + behaviour test at the flip. |
| `options.Lister` builder change | Expected source-compatible for the 36 options import sites, but unverified per-site. The flip's compile step is the check. |
| Losing 3.6 / 4.0 / 4.2 users | Accepted decision; mitigated by the v1 branch and the announcement. |
| v1 branch maintenance cost | Real and ongoing. Needs an EOL condition, not an open-ended promise. |
| Old-server verification host | Pre-4.4 images are amd64-only; this host is arm64. Legacy coverage may need an x86 host or the internal cluster. |
| Decode type mapping for nested documents | **Found and fixed during the flip (A21).** v2 changed the Go type used for nested subdocuments decoded into `interface{}` / map elements; 15 `.(bson.M)` assertion sites and four tests went red while both golden corpora stayed green. Fixed by `common/bson_decode.go` (public `Decoder.SetRegistry`, per-container decoders) and anchored by `common/bson_decode_test.go`. **Why the design missed it:** L4 was framed as format compatibility — bytes on disk and on the wire — so decode-side dynamic typing was never enumerated as a surface, and the corpora could not expose it because `ParsedLog`'s fields are explicitly typed. |

## TDD declaration

No production code changes in this spec phase. Implementation follows
red → green per anchor: write the failing test first, confirm it fails for the
intended reason, then make it pass. The pre-flip commits (P1–P5) are each
independently testable on the working v1 driver, which is what makes strict TDD
practical for a migration of this size. The atomic flip (L0) is validated by the
golden corpus and the full gate stack rather than by new unit tests, because its
content is mechanical by construction and proven so by script re-run.

Per the project's standing rule, an independent adversarial review must pass
before any push or PR, and its findings must be re-verified rather than accepted
on authority.