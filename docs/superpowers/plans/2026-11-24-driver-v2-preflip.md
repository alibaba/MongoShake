# Driver v2 Migration — Pre-Flip Stage Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Land every driver-migration change that is expressible on *both* driver lines, so the later atomic v1→v2 flip contains only mechanical rewrites.

**Architecture:** Six independent commits on top of `develop`, all still using `go.mongodb.org/mongo-driver v1.17.9`. Each is separately testable and mergeable. The stage ends by generating a golden BSON corpus with v1, which becomes the red/green gate for the flip.

**Tech Stack:** Go 1.27.4 (`/opt/homebrew/bin/go`), mongo-driver v1.17.9, testify, local Docker MongoDB (`mshake-*`).

**Spec:** `docs/superpowers/specs/2026-11-24-driver-v2-migration-design.md` (P1–P5, L4). Evidence IDs A1–A14 resolve through the companion evidence index.

## Global Constraints

- Worktree: `/Users/zhongli/GolandProjects/MongoShake-driver-v2`, branch `feat-948-driver-v2-migration`. Never work in the main checkout.
- `go` is NOT on PATH in non-interactive shells. Prefix every command with `export PATH=/opt/homebrew/bin:$PATH`.
- Driver stays at **v1.17.9** for this entire plan. Do NOT edit `go.mod`'s driver require or go directive.
- Do NOT touch `cmd/collector/sanitize.go`'s `>= 2.6.0` claim, error-string comparisons, or value-vs-pointer type switches — explicitly out of scope.
- One issue, one commit. Every commit subject ends with `(#948)`.
- Commit trailers are mandatory and written explicitly (the hook does not reliably fill them): `Co-Authored-By: Claude Code <noreply@anthropic.com>`, `AI-Model: qoder-agent`, `AI-Contributed/Feature: <n>/<n>`, `AI-Contributed/UT: <n>/<n>` (UT line LAST). Compute counts with `git diff --cached --numstat`; `_test.go` files count as UT, everything else Feature.
- Write the marker before each commit: `printf '%s' '{"tool":"qoder","model":"qoder-agent","files":[...]}' > "$(git rev-parse --git-dir)/.cr-ai-session"`.
- Never execute a freshly built standalone binary on this host — endpoint security SIGKILLs it. Use `go run` / `go test`.
- MongoDB-backed tests need all four env vars, and `-p 1`. Without them tests fail with nil-client panics rather than skipping:
  ```bash
  export MONGOSHAKE_TEST_URL='mongodb://127.0.0.1:27030'
  export MONGOSHAKE_TEST_URL_SHARDING='mongodb://127.0.0.1:27018'
  export MONGOSHAKE_TEST_URL_CONFIG_SERVER='mongodb://127.0.0.1:27020'
  export MONGOSHAKE_TEST_URL_SERVERLESS='mongodb://127.0.0.1:27030'
  unset MONGOSHAKE_TEST_URL_SSL MONGOSHAKE_TEST_CA_PEM
  ```
- Containers must be up: `docker start mshake-cs-src mshake-mongos mshake-cfg mshake-sh1 mshake-sh2 mshake-txn-tgt`.
- Concern assertions must compare against the same driver version's constructor (`assert.Equal(t, writeconcern.Majority(), got)`), **never** via `bson.Marshal` — generic struct marshaling differs across driver lines while the wire format does not (A13), so marshaling produces a false red.

## File Structure

| File | Responsibility | Task |
|---|---|---|
| `collector/batcher.go` (modify, 6 sites) | use `Timestamp.Compare` instead of the removed free function | 1 |
| `oplog/timestamp_compare_test.go` (create) | pin the -1/0/+1 ordering contract the batcher relies on | 1 |
| `common/community_client.go` (modify) | `DecodeBytes`→`Raw`; extract option building; concern constructors; one-step `Connect` | 2, 3, 4 |
| `common/db_opertion.go` (modify, 1 site) | `DecodeBytes`→`Raw` | 2 |
| `common/raw_result_test.go` (create) | characterization guard for the four raw-result callers | 2 |
| `common/client_options_test.go` (create) | pure unit tests for option building and concern mapping | 3 |
| `oplog/corpus_gen_test.go` (create) | env-gated generator producing the v1 golden corpus | 5 |
| `oplog/corpus_compat_test.go` (create) | decode + re-encode byte-identity assertions | 5 |
| `oplog/testdata/driver_corpus/` (create) | committed golden bytes | 5 |
| `collector/ckpt/corpus_gen_test.go` (create) | checkpoint golden generator | 6 |
| `collector/ckpt/corpus_compat_test.go` (create) | checkpoint decode assertions | 6 |
| `collector/ckpt/testdata/driver_corpus/` (create) | committed checkpoint goldens | 6 |

---

### Task 1: Timestamp comparison method (P5)

**Files:**
- Modify: `collector/batcher.go` — lines 206, 290, 291, 297, 311, 495
- Test: `oplog/timestamp_compare_test.go` (create)

**Interfaces:**
- Consumes: `primitive.Timestamp` (v1) with method `Compare(tp2 Timestamp) int`.
- Produces: nothing new. The method already exists on both driver lines with identical bodies (A14), so no helper is introduced.

- [ ] **Step 1: Write the failing test**

Create `oplog/timestamp_compare_test.go`:

```go
package oplog

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// The batcher's checkpoint boundary logic depends on this ordering contract.
// primitive.CompareTimestamp is gone in driver v2; Timestamp.Compare replaces it.
func TestTimestampCompareContract(t *testing.T) {
	cases := []struct {
		name string
		a, b primitive.Timestamp
		want int
	}{
		{"equal", primitive.Timestamp{T: 100, I: 5}, primitive.Timestamp{T: 100, I: 5}, 0},
		{"same second lower increment", primitive.Timestamp{T: 100, I: 1}, primitive.Timestamp{T: 100, I: 5}, -1},
		{"same second higher increment", primitive.Timestamp{T: 100, I: 9}, primitive.Timestamp{T: 100, I: 5}, 1},
		{"earlier second wins over increment", primitive.Timestamp{T: 99, I: 99}, primitive.Timestamp{T: 100, I: 1}, -1},
		{"later second wins over increment", primitive.Timestamp{T: 101, I: 1}, primitive.Timestamp{T: 100, I: 99}, 1},
		{"zero versus zero", primitive.Timestamp{}, primitive.Timestamp{}, 0},
		{"zero versus one", primitive.Timestamp{}, primitive.Timestamp{T: 0, I: 1}, -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, c.a.Compare(c.b))
			assert.Equal(t, c.want, primitive.CompareTimestamp(c.a, c.b),
				"the deprecated free function must agree with the method")
		})
	}
}
```

- [ ] **Step 2: Run the test**

```bash
export PATH=/opt/homebrew/bin:$PATH
go test ./oplog -run TestTimestampCompareContract -count=1 -v
```

Expected: PASS. This task is a behaviour-preserving substitution, so the test is a
**contract pin**, not a red-first test — it must pass before the edit and still pass
after. Stating this honestly matters: manufacturing a red here would be fake TDD.
The genuine red for this change arrives at the flip, when `primitive.CompareTimestamp`
stops compiling.

- [ ] **Step 3: Substitute the six call sites**

In `collector/batcher.go`, replace each `primitive.CompareTimestamp(x, y)` with `x.Compare(y)`:

```go
// line 206
log.Timestamp.Compare(batcher.syncer.fullSyncFinishPosition) <= 0 &&
// line 290
lastOplog.Timestamp.Compare(batcher.syncer.fullSyncFinishPosition) > 0 &&
// line 291
exitPoint.Compare(lastOplog.Timestamp) < 0 {
// line 297
if exitPoint.Compare(mergeBatch[i].Parsed.Timestamp) < 0 {
// line 311
if firstOplog.Timestamp.Compare(batcher.syncer.fullSyncFinishPosition) > 0 {
// line 495
if rawLast.Parsed.Timestamp.Compare(batcher.lastOplog.Parsed.Timestamp) > 0 {
```

Then remove the now-unused `primitive` import from `collector/batcher.go` **only if**
no other `primitive.` reference remains in that file. Check first:

```bash
grep -c 'primitive\.' collector/batcher.go
```

If the count is 0, delete the import line; otherwise leave it.

- [ ] **Step 4: Verify**

```bash
export PATH=/opt/homebrew/bin:$PATH
go build ./...
go test ./oplog -run TestTimestampCompareContract -count=1
go test ./collector -run '^(TestBarrier.*|TestCheckCheckpointUpdate.*|TestCalculateWorkerLowestCheckpoint|TestDispatchBatches)$' -count=1
gofmt -l collector/batcher.go oplog/timestamp_compare_test.go
```

Expected: build OK, both test runs `ok`, gofmt output empty.

- [ ] **Step 5: Commit**

```bash
git add collector/batcher.go oplog/timestamp_compare_test.go
git diff --cached --numstat   # compute Feature / UT counts
git commit -m "fix: use Timestamp.Compare at the batcher boundary (#948)"
```

---

### Task 2: `DecodeBytes` → `Raw` (P4)

> **Stale snippet — the shipped implementation supersedes it.** The `CurrentDate`
> guard below (`assert.NotZero(t, ts.T)`) is the pre-review version. Commit `ffea95b`
> ("test: catch the CurrentDate time.Now fallback via its I=0") replaced it: the
> fallback hardcodes `I=0` while a live replica set reports `I>=1`, and the test
> container shares the host clock, so `T` alone cannot discriminate. Shipped
> `common/raw_result_test.go` reads the server's `operationTime` independently,
> requires a nonzero `serverI`, and asserts `ts.I` is nonzero (the `T` tolerance is
> kept). Do not treat the snippet as authoritative.

**Files:**
- Modify: `common/community_client.go:158`, `:288`, `:301`; `common/db_opertion.go:53`
- Test: `common/raw_result_test.go` (create)

**Interfaces:**
- Consumes: `*mongo.SingleResult.Raw() (bson.Raw, error)` — present in v1 alongside `DecodeBytes()` with the identical signature; v2 keeps only `Raw()`.
- Produces: unchanged signatures for `GetDBVersion`, `AcquireReplicaSetName`, `CurrentDate`, `IsTimeSeriesCollection`.

- [ ] **Step 1: Write the characterization guard**

Create `common/raw_result_test.go`:

```go
package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Guards the four callers that read a raw command result. DecodeBytes and Raw
// have identical signatures on v1; v2 removes DecodeBytes. Behaviour must not move.
func TestRawResultCallers(t *testing.T) {
	_ = InitialLogger("", "", "debug", true, 1)

	conn, err := NewMongoCommunityConn(testMongoAddress, VarMongoConnectModeSecondaryPreferred,
		true, ReadWriteConcernDefault, ReadWriteConcernDefault, "")
	require.NoError(t, err)
	defer conn.Close()

	t.Run("GetDBVersion", func(t *testing.T) {
		ver, err := GetDBVersion(conn)
		require.NoError(t, err)
		assert.NotEmpty(t, ver)
	})

	t.Run("AcquireReplicaSetName", func(t *testing.T) {
		assert.NotEmpty(t, conn.AcquireReplicaSetName())
	})

	t.Run("CurrentDate", func(t *testing.T) {
		ts := conn.CurrentDate()
		assert.NotZero(t, ts.T)
	})

	t.Run("IsTimeSeriesCollection", func(t *testing.T) {
		assert.False(t, conn.IsTimeSeriesCollection("admin", "system.version"))
	})
}
```

- [ ] **Step 2: Run the guard against the current code**

```bash
export PATH=/opt/homebrew/bin:$PATH
export MONGOSHAKE_TEST_URL='mongodb://127.0.0.1:27030'
export MONGOSHAKE_TEST_URL_SHARDING='mongodb://127.0.0.1:27018'
export MONGOSHAKE_TEST_URL_CONFIG_SERVER='mongodb://127.0.0.1:27020'
export MONGOSHAKE_TEST_URL_SERVERLESS='mongodb://127.0.0.1:27030'
unset MONGOSHAKE_TEST_URL_SSL MONGOSHAKE_TEST_CA_PEM
go test ./common -run TestRawResultCallers -count=1 -v
```

Expected: PASS (all four subtests). If `IsTimeSeriesCollection` returns true, the
fixture collection choice is wrong — pick a plain collection and re-run; do not
weaken the assertion.

- [ ] **Step 3: Rename the four call sites**

In `common/community_client.go` replace `.DecodeBytes()` with `.Raw()` at lines 158,
288, 301; in `common/db_opertion.go` at line 53. Example (line 158):

```go
	res, err := conn.Client.Database("admin").
		RunCommand(conn.ctx, bson.D{{"replSetGetStatus", 1}}).Raw()
```

- [ ] **Step 4: Verify**

```bash
export PATH=/opt/homebrew/bin:$PATH
go build ./...
grep -rn '\.DecodeBytes(' --include='*.go' .    # expect: no matches (comments may name it)
go test ./common -run TestRawResultCallers -count=1
gofmt -l common/community_client.go common/db_opertion.go common/raw_result_test.go
```

Expected: build OK, zero `DecodeBytes` **call sites**, test `ok`, gofmt empty.
Grep for the call form, not the bare identifier: the guard test's comment names
`DecodeBytes` on purpose, and a bare-identifier gate would trip on it. The same
applies to any later flip-stage gate.

- [ ] **Step 5: Commit**

```bash
git add common/community_client.go common/db_opertion.go common/raw_result_test.go
git diff --cached --numstat
git commit -m "fix: read raw command results through SingleResult.Raw (#948)"
```

---

### Task 3: Extract option building; concern constructors (P2, P3)

**Files:**
- Modify: `common/community_client.go:39-87` (extract into `buildClientOptions`), `:56`, `:62`
- Test: `common/client_options_test.go` (create)

**Interfaces:**
- Consumes: `readconcern.Local/Majority/Linearizable/Available/Snapshot`, `writeconcern.Majority`, `readpref.Primary/SecondaryPreferred/Nearest`, constants `ReadWriteConcernDefault/Local/Available/Majority/Linearizable` (`common/session.go:10-14`), `VarMongoConnectModePrimary/SecondaryPreferred/Standalone/Nearset`.
- Produces:
  - `func buildClientOptions(encodedURL, connectMode string, timeout bool, readConcern, writeConcern, sslRootFile string) (*options.ClientOptions, error)`
  - `func readConcernFor(level string) (*readconcern.ReadConcern, error)` — returns `(nil, nil)` for `""`.

- [ ] **Step 1: Write the failing tests**

Create `common/client_options_test.go`:

```go
package utils

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

func TestReadConcernFor(t *testing.T) {
	cases := []struct {
		level string
		want  *readconcern.ReadConcern
	}{
		{ReadWriteConcernDefault, nil},
		{ReadWriteConcernLocal, readconcern.Local()},
		{ReadWriteConcernMajority, readconcern.Majority()},
		{ReadWriteConcernLinearizable, readconcern.Linearizable()},
		{ReadWriteConcernAvailable, readconcern.Available()},
		{"snapshot", readconcern.Snapshot()},
	}
	for _, c := range cases {
		t.Run("level="+c.level, func(t *testing.T) {
			got, err := readConcernFor(c.level)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
}

func TestReadConcernForRejectsUnknown(t *testing.T) {
	got, err := readConcernFor("bogus")
	require.Error(t, err)
	assert.Nil(t, got)
	assert.Contains(t, err.Error(), "bogus")
}

func TestBuildClientOptionsConcerns(t *testing.T) {
	opts, err := buildClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModePrimary,
		true, ReadWriteConcernLocal, ReadWriteConcernMajority, "")
	require.NoError(t, err)
	assert.Equal(t, readconcern.Local(), opts.ReadConcern)
	assert.Equal(t, writeconcern.Majority(), opts.WriteConcern)
	assert.Equal(t, readpref.Primary(), opts.ReadPreference)
	require.NotNil(t, opts.ConnectTimeout)
	assert.Equal(t, 20*time.Minute, *opts.ConnectTimeout)
}

func TestBuildClientOptionsDefaultConcernsUnset(t *testing.T) {
	opts, err := buildClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModePrimary,
		true, ReadWriteConcernDefault, ReadWriteConcernDefault, "")
	require.NoError(t, err)
	assert.Nil(t, opts.ReadConcern)
	assert.Nil(t, opts.WriteConcern)
}

func TestBuildClientOptionsStandaloneSetsDirect(t *testing.T) {
	opts, err := buildClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModeStandalone,
		false, ReadWriteConcernDefault, ReadWriteConcernDefault, "")
	require.NoError(t, err)
	require.NotNil(t, opts.Direct)
	assert.True(t, *opts.Direct)
	assert.Equal(t, readpref.Nearest(), opts.ReadPreference)
	require.NotNil(t, opts.ConnectTimeout)
	assert.Equal(t, time.Duration(0), *opts.ConnectTimeout)
}

func TestBuildClientOptionsSecondaryPreferred(t *testing.T) {
	opts, err := buildClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModeSecondaryPreferred,
		true, ReadWriteConcernDefault, ReadWriteConcernDefault, "")
	require.NoError(t, err)
	assert.Equal(t, readpref.SecondaryPreferred(), opts.ReadPreference)
}

func TestBuildClientOptionsRejectsUnknownReadConcern(t *testing.T) {
	_, err := buildClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModePrimary,
		true, "bogus", ReadWriteConcernDefault, "")
	require.Error(t, err)
}
```

- [ ] **Step 2: Run to verify failure**

```bash
export PATH=/opt/homebrew/bin:$PATH
go test ./common -run 'TestReadConcernFor|TestBuildClientOptions' -count=1
```

Expected: FAIL to compile — `undefined: readConcernFor`, `undefined: buildClientOptions`.

- [ ] **Step 3: Implement the extraction**

In `common/community_client.go`, replace the body from `clientOps := options.Client().ApplyURI(encodedURL)` (line 39) through the timeout block (line 87) with a call, and add the two new functions. The resulting `NewMongoCommunityConn` head becomes:

```go
	clientOps, err := buildClientOptions(encodedURL, connectMode, timeout, readConcern, writeConcern, sslRootFile)
	if err != nil {
		return nil, err
	}
```

Add above `NewMongoCommunityConn`:

```go
// readConcernFor maps a concern level to a constructor. Driver v2 removes
// readconcern.New(Level(...)), so only named levels can be expressed.
func readConcernFor(level string) (*readconcern.ReadConcern, error) {
	switch level {
	case ReadWriteConcernDefault:
		return nil, nil
	case ReadWriteConcernLocal:
		return readconcern.Local(), nil
	case ReadWriteConcernMajority:
		return readconcern.Majority(), nil
	case ReadWriteConcernLinearizable:
		return readconcern.Linearizable(), nil
	case ReadWriteConcernAvailable:
		return readconcern.Available(), nil
	case "snapshot":
		return readconcern.Snapshot(), nil
	default:
		return nil, fmt.Errorf("unsupported read concern %q", level)
	}
}

func buildClientOptions(encodedURL, connectMode string, timeout bool, readConcern,
	writeConcern, sslRootFile string) (*options.ClientOptions, error) {

	clientOps := options.Client().ApplyURI(encodedURL)

	if sslRootFile != "" {
		tlsConfig, err := NewChainVerifyingTLSConfig(sslRootFile)
		if err != nil {
			return nil, fmt.Errorf("load rootCaFile[%v] failed: %v", sslRootFile, err)
		}
		clientOps.SetTLSConfig(tlsConfig)
	}

	rc, err := readConcernFor(readConcern)
	if err != nil {
		return nil, err
	}
	if rc != nil {
		clientOps.SetReadConcern(rc)
	}

	if writeConcern == ReadWriteConcernMajority {
		clientOps.SetWriteConcern(writeconcern.Majority())
	}

	readPreference := readpref.Primary()
	switch connectMode {
	case VarMongoConnectModePrimary:
		readPreference = readpref.Primary()
	case VarMongoConnectModeSecondaryPreferred:
		readPreference = readpref.SecondaryPreferred()
	case VarMongoConnectModeStandalone:
		clientOps.SetDirect(true)
		readPreference = readpref.Nearest()
	case VarMongoConnectModeNearset:
		readPreference = readpref.Nearest()
	default:
		readPreference = readpref.Primary()
	}
	clientOps.SetReadPreference(readPreference)

	if !timeout {
		clientOps.SetConnectTimeout(0)
	} else {
		clientOps.SetConnectTimeout(20 * time.Minute)
	}

	return clientOps, nil
}
```

Keep the `//clientOps.SetMaxConnIdleTime(1 * time.Hour)` comment where it was; do not
delete unrelated comments.

- [ ] **Step 4: Verify**

```bash
export PATH=/opt/homebrew/bin:$PATH
go build ./...
go test ./common -run 'TestReadConcernFor|TestBuildClientOptions' -count=1 -v
go test ./common -run '^TestNewChainVerifyingTLSConfig' -count=1
gofmt -l common/community_client.go common/client_options_test.go
```

Expected: build OK, all new subtests PASS, TLS test still `ok`, gofmt empty.

- [ ] **Step 5: Commit**

```bash
git add common/community_client.go common/client_options_test.go
git diff --cached --numstat
git commit -m "refactor: extract client option building and use named concern constructors (#948)"
```

---

### Task 4: One-step client construction (P1)

**Files:**
- Modify: `common/community_client.go` — the `mongo.NewClient` / `client.Connect(ctx)` pair (originally lines 95-102; re-locate after Task 3)

**Interfaces:**
- Consumes: `buildClientOptions` from Task 3; `mongo.Connect(ctx context.Context, opts ...*options.ClientOptions) (*mongo.Client, error)` — the v1 form. The flip later drops `ctx`.
- Produces: unchanged `NewMongoCommunityConn` signature and error messages.

- [ ] **Step 1: Confirm the existing connection tests pass**

```bash
export PATH=/opt/homebrew/bin:$PATH
export MONGOSHAKE_TEST_URL='mongodb://127.0.0.1:27030'
export MONGOSHAKE_TEST_URL_SHARDING='mongodb://127.0.0.1:27018'
export MONGOSHAKE_TEST_URL_CONFIG_SERVER='mongodb://127.0.0.1:27020'
export MONGOSHAKE_TEST_URL_SERVERLESS='mongodb://127.0.0.1:27030'
unset MONGOSHAKE_TEST_URL_SSL MONGOSHAKE_TEST_CA_PEM
go test ./common -run 'TestCommonFunctions|TestRawResultCallers' -count=1
```

Expected: PASS. These are the guard for this task; the change preserves behaviour,
so there is no honest red first.

- [ ] **Step 2: Replace the two-step construction**

Locate the pair:

```bash
grep -n 'mongo.NewClient\|client.Connect(ctx)' common/community_client.go
```

Replace:

```go
	client, err := mongo.NewClient(clientOps)
	if err != nil {
		return nil, fmt.Errorf("new client failed: %v", err)
	}
	if err := client.Connect(ctx); err != nil {
		disconnect(client)
		return nil, fmt.Errorf("connect to %s failed: %v", BlockMongoUrlPassword(url, "***"), err)
	}
```

with:

```go
	client, err := mongo.Connect(ctx, clientOps)
	if err != nil {
		return nil, fmt.Errorf("connect to %s failed: %v", BlockMongoUrlPassword(url, "***"), err)
	}
```

Note the `disconnect(client)` call disappears: `mongo.Connect` returns a nil client
on error, so there is nothing to disconnect. Do not add a nil-guard — the driver
guarantees it.

- [ ] **Step 3: Verify**

```bash
export PATH=/opt/homebrew/bin:$PATH
go build ./...
grep -rn 'mongo.NewClient' --include='*.go' common/    # expect: no matches
go test ./common -run 'TestCommonFunctions|TestRawResultCallers|TestBuildClientOptions' -count=1
gofmt -l common/community_client.go
```

Expected: build OK, zero `mongo.NewClient` matches **in `common/`**, tests `ok`,
gofmt empty. Scope the grep: `oplog/change_stream_event_test.go:91` has a test
helper `newMongoClient` that still uses the two-step form. It is outside this
task's allowed files and belongs to the flip stage (see the deferred L0 item).

- [ ] **Step 4: Commit**

```bash
git add common/community_client.go
git diff --cached --numstat
git commit -m "refactor: construct the mongo client in one step (#948)"
```

---

### Task 5: ParsedLog golden corpus (L4, part 1)

> **Stale snippet — the shipped implementation supersedes it.** Commits `f7a3520`
> (initial corpus) and `346b200` ("test: harden driver corpus gate and widen BSON
> coverage") changed the generator below: shipped `corpusCases` takes `*testing.T`
> and requires both fixture marshals to succeed; `TestGenerateDriverCorpus` carries a
> `debug.ReadBuildInfo` guard that refuses to write unless the build links driver v1
> (a missing v1 dependency after the flip fails too); and `rich_bson_types`
> additionally covers bool, double, `[]byte`, in-document Binary and Timestamp. The
> layered `semantic` comparison for multi-key maps is shipped as shown. Goldens were
> regenerated on v1.17.9; only the `rich_bson_types` bytes changed.

**Files:**
- Create: `oplog/corpus_gen_test.go`, `oplog/corpus_compat_test.go`
- Create: `oplog/testdata/driver_corpus/*.bson`, `*.extjson`

**Interfaces:**
- Consumes: `oplog.ParsedLog` (`oplog/oplog.go`), `bson.Marshal`, `bson.Unmarshal`, `bson.MarshalExtJSON`.
- Produces: `oplog/corpusCases()` returning `[]corpusCase` where
  `type corpusCase struct { name string; log ParsedLog }`, and the helper
  `corpusDir(t *testing.T) string`. Task 6 mirrors this shape for checkpoints.

- [ ] **Step 1: Write the corpus definition and generator**

Create `oplog/corpus_gen_test.go`:

```go
package oplog

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type corpusCase struct {
	name string
	log  ParsedLog
	// semantic marks a payload containing a multi-key bson.M. Neither driver
	// line sorts map keys, so its byte order is random even on the same driver;
	// such cases compare values, not bytes.
	semantic bool
}

func corpusDir(t *testing.T) string {
	t.Helper()
	return filepath.Join("testdata", "driver_corpus")
}

func i64(v int64) *int64 { return &v }
func intp(v int) *int    { return &v }

// corpusCases covers every ParsedLog field whose BSON encoding could differ
// between driver lines: timestamps, binary, raw subdocuments, omitempty
// pointers in both states, maps, and the 8.0-era fields.
func corpusCases() []corpusCase {
	lsid, _ := bson.Marshal(bson.D{{Key: "id", Value: primitive.Binary{Subtype: 0x04, Data: []byte("0123456789abcdef")}}})
	prev, _ := bson.Marshal(bson.D{{Key: "ts", Value: primitive.Timestamp{T: 90, I: 1}}, {Key: "t", Value: int64(3)}})

	base := ParsedLog{
		Timestamp: primitive.Timestamp{T: 1700000000, I: 7},
		Version:   2,
		Operation: "i",
		Namespace: "db.coll",
		Object:    bson.D{{Key: "_id", Value: int32(1)}, {Key: "x", Value: "hello"}},
	}

	withPtrs := base
	withPtrs.Operation = "u"
	withPtrs.Term = i64(4)
	withPtrs.Hash = i64(-1234567890123)
	withPtrs.TxnNumber = i64(99)
	withPtrs.Gid = "gid-1"
	withPtrs.FromMigrate = true
	withPtrs.Upsert = true
	withPtrs.MultiOpType = intp(1)
	withPtrs.Query = bson.D{{Key: "_id", Value: int32(1)}}
	withPtrs.DocumentKey = bson.D{{Key: "_id", Value: int32(1)}}
	withPtrs.UniqueIndexes = bson.M{"x": int32(1)}
	withPtrs.LSID = bson.Raw(lsid)
	withPtrs.PrevOpTime = bson.Raw(prev)
	withPtrs.UI = &primitive.Binary{Subtype: 0x04, Data: []byte("abcdef0123456789")}

	zeroTs := base
	zeroTs.Timestamp = primitive.Timestamp{}

	richTypes := base
	richTypes.Object = bson.D{
		{Key: "min", Value: primitive.MinKey{}},
		{Key: "max", Value: primitive.MaxKey{}},
		{Key: "oid", Value: primitive.ObjectID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
		{Key: "dt", Value: primitive.NewDateTimeFromTime(time.Unix(1700000000, 0).UTC())},
		{Key: "dec", Value: primitive.NewDecimal128(123, 456)},
		{Key: "re", Value: primitive.Regex{Pattern: "^a", Options: "i"}},
		{Key: "code", Value: primitive.CodeWithScope{Code: "function(){}", Scope: bson.M{"a": int32(1)}}},
		{Key: "undef", Value: primitive.Undefined{}},
		{Key: "arr", Value: bson.A{int32(1), "two", bson.D{{Key: "k", Value: "v"}}}},
		{Key: "nested", Value: bson.D{{Key: "b", Value: bson.D{{Key: "c", Value: int32(3)}}}}},
	}

	multiKeyUK := withPtrs
	multiKeyUK.UniqueIndexes = bson.M{"x": int32(1), "_id": int32(1), "z": int32(3)}

	return []corpusCase{
		{name: "insert_minimal", log: base},
		{name: "update_all_pointers", log: withPtrs},
		{name: "zero_timestamp", log: zeroTs},
		{name: "rich_bson_types", log: richTypes},
		{name: "multi_key_uk", log: multiKeyUK, semantic: true},
	}
}

// Regenerate with:
//   MSHAKE_GEN_CORPUS=1 go test ./oplog -run TestGenerateDriverCorpus -count=1
// Run it while go.mod still pins driver v1.17.9. The committed bytes are the
// cross-driver compatibility baseline; do not regenerate them after the flip.
func TestGenerateDriverCorpus(t *testing.T) {
	if os.Getenv("MSHAKE_GEN_CORPUS") != "1" {
		t.Skip("set MSHAKE_GEN_CORPUS=1 to regenerate the golden corpus")
	}
	dir := corpusDir(t)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, c := range corpusCases() {
		raw, err := bson.Marshal(c.log)
		require.NoError(t, err, c.name)
		require.NoError(t, os.WriteFile(filepath.Join(dir, c.name+".bson"), raw, 0o644))

		ext, err := bson.MarshalExtJSON(c.log, true, true)
		require.NoError(t, err, c.name)
		require.NoError(t, os.WriteFile(filepath.Join(dir, c.name+".extjson"), ext, 0o644))
	}
}
```

Add `"time"` to the import block (used by `richTypes`).

**Note on the encoding path:** `ParsedLog` implements `MarshalBSON`
(`oplog/lazy.go:281`), so `bson.Marshal` here goes through that custom marshaller.
That is intentional — it is the same path `collector/syncer.go:700` uses to write
the disk queue.

- [ ] **Step 2: Generate the corpus on v1**

```bash
export PATH=/opt/homebrew/bin:$PATH
grep -n 'mongo-driver v1' go.mod    # MUST show v1.17.9 before generating
MSHAKE_GEN_CORPUS=1 go test ./oplog -run TestGenerateDriverCorpus -count=1 -v
ls oplog/testdata/driver_corpus/
```

Expected: PASS, and 10 files (5 `.bson` + 5 `.extjson`).

**Do not proceed if `go.mod` no longer pins v1** — the whole point is that these
bytes come from the old driver.

- [ ] **Step 3: Write the compatibility assertions**

Create `oplog/corpus_compat_test.go`:

```go
package oplog

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
)

// The disk queue (collector/syncer.go) round-trips ParsedLog through
// bson.Marshal/Unmarshal, and the Kafka tunnel emits MarshalExtJSON. Ordered
// documents must stay byte-identical across the driver migration, or a restart
// after upgrade loses data or changes the downstream wire format. Multi-key maps
// are compared semantically: neither driver line sorts map keys (A15).
func TestDriverCorpusRoundTrip(t *testing.T) {
	dir := corpusDir(t)
	for _, c := range corpusCases() {
		t.Run(c.name, func(t *testing.T) {
			golden, err := os.ReadFile(filepath.Join(dir, c.name+".bson"))
			require.NoError(t, err, "golden missing: regenerate on driver v1 before the flip")

			var got ParsedLog
			require.NoError(t, bson.Unmarshal(golden, &got), "v2 must decode v1-written bytes")

			if c.semantic {
				assert.Equal(t, c.log, got, "multi-key map payload must round-trip by value")
				return
			}
			remarshalled, err := bson.Marshal(got)
			require.NoError(t, err)
			assert.Equal(t, golden, remarshalled, "re-encoding must be byte-identical")
		})
	}
}

func TestDriverCorpusExtJSON(t *testing.T) {
	dir := corpusDir(t)
	for _, c := range corpusCases() {
		t.Run(c.name, func(t *testing.T) {
			golden, err := os.ReadFile(filepath.Join(dir, c.name+".extjson"))
			require.NoError(t, err)

			ext, err := bson.MarshalExtJSON(c.log, true, true)
			require.NoError(t, err)

			if c.semantic {
				var want, got interface{}
				require.NoError(t, json.Unmarshal(golden, &want))
				require.NoError(t, json.Unmarshal(ext, &got))
				assert.Equal(t, want, got, "downstream-visible ExtJSON must not change by value")
				return
			}
			assert.Equal(t, string(golden), string(ext), "downstream-visible ExtJSON must not change")
		})
	}
}
```

- [ ] **Step 4: Verify green on v1**

```bash
export PATH=/opt/homebrew/bin:$PATH
go test ./oplog -run 'TestDriverCorpus' -count=1 -v
go test ./oplog -run 'TestDriverCorpus' -count=5
gofmt -l oplog/corpus_gen_test.go oplog/corpus_compat_test.go
```

Expected: all 10 subtests PASS on v1, and the `-count=5` repeat is **also fully
green**. The repeat is mandatory, not optional: the first version of this corpus
passed once by luck and then failed 18 of 20 runs because a multi-key map's byte
order is random (A15). A single green run does not establish determinism.

Every value in `corpusCases()` is deterministic — the ObjectID is a fixed byte
array and the DateTime is built from a fixed Unix second — so the corpus is
reproducible across runs. Keep it that way: a random value here would make
`TestDriverCorpusExtJSON` fail on every run for the wrong reason.

**Known limitation:** `ParsedLog` has a custom `MarshalBSON` (`oplog/lazy.go:281`),
so these assertions exercise that marshaller, not the default struct codec. The
corpus cases all leave the unexported `objectRaw` / `queryRaw` nil, i.e. they cover
the struct-field path only. The lazy zero-copy path (`oplog.ParseRaw`, which
borrows the caller's buffer) needs its own anchor in the L0 plan.

- [ ] **Step 5: Commit**

```bash
git add oplog/corpus_gen_test.go oplog/corpus_compat_test.go oplog/testdata/driver_corpus/
git diff --cached --numstat
git commit -m "test: pin the ParsedLog BSON and ExtJSON wire format with a v1 golden corpus (#948)"
```

---

### Task 6: Checkpoint golden corpus (L4, part 2)

> **Stale snippet — the shipped implementation supersedes it.** Commit `9036862`
> ("test: pin the checkpoint BSON format with a v1 golden corpus") adds a
> `debug.ReadBuildInfo` driver-v1 guard to `TestGenerateCkptCorpus` that the snippet
> below lacks. It runs before any `MkdirAll` / `WriteFile`, so a rejected run cannot
> touch the goldens, and a missing v1 dependency (post-flip) fails too. The shipped
> decode assertions also state that the goldens are v1 bytes and must not be
> regenerated to force a pass.

**Files:**
- Create: `collector/ckpt/corpus_gen_test.go`, `collector/ckpt/corpus_compat_test.go`
- Create: `collector/ckpt/testdata/driver_corpus/*.bson`

**Interfaces:**
- Consumes: `ckpt.CheckpointContext` (`collector/ckpt/ckpt_operation.go:29`) with fields `Name string`, `Timestamp int64`, `Version int`, `FetchMethod string`, `OplogDiskQueue string`, `OplogDiskQueueFinishTs int64`, `FullFinishTs int64`; its custom `UnmarshalBSON` tolerating the mgo-era timestamp encoding (#1042).
- Produces: `ckptCorpusCases()` returning `[]struct{ name string; cc CheckpointContext }`.

- [ ] **Step 1: Write the generator**

Create `collector/ckpt/corpus_gen_test.go`:

```go
package ckpt

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
)

func ckptCorpusDir(t *testing.T) string {
	t.Helper()
	return filepath.Join("testdata", "driver_corpus")
}

func ckptCorpusCases() []struct {
	name string
	cc   CheckpointContext
} {
	return []struct {
		name string
		cc   CheckpointContext
	}{
		{"typical", CheckpointContext{
			Name: "repl-1", Timestamp: 1700000000<<32 | 7, Version: 2,
			FetchMethod: "oplog", OplogDiskQueue: "queue-1",
			OplogDiskQueueFinishTs: 1700000000<<32 | 5, FullFinishTs: 1700000000<<32 | 3,
		}},
		{"zero_finish_ts", CheckpointContext{
			Name: "repl-2", Timestamp: 1, Version: 2, FetchMethod: "change_stream",
		}},
		{"init_checkpoint", CheckpointContext{
			Name: "repl-3", Timestamp: InitCheckpoint, Version: 2, FetchMethod: "oplog",
		}},
	}
}

// Regenerate with:
//   MSHAKE_GEN_CORPUS=1 go test ./collector/ckpt -run TestGenerateCkptCorpus -count=1
// Run while go.mod still pins driver v1.17.9.
func TestGenerateCkptCorpus(t *testing.T) {
	if os.Getenv("MSHAKE_GEN_CORPUS") != "1" {
		t.Skip("set MSHAKE_GEN_CORPUS=1 to regenerate the checkpoint corpus")
	}
	dir := ckptCorpusDir(t)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, c := range ckptCorpusCases() {
		raw, err := bson.Marshal(c.cc)
		require.NoError(t, err, c.name)
		require.NoError(t, os.WriteFile(filepath.Join(dir, c.name+".bson"), raw, 0o644))
	}
}
```

- [ ] **Step 2: Generate on v1**

```bash
export PATH=/opt/homebrew/bin:$PATH
grep -n 'mongo-driver v1' go.mod    # MUST show v1.17.9
MSHAKE_GEN_CORPUS=1 go test ./collector/ckpt -run TestGenerateCkptCorpus -count=1 -v
ls collector/ckpt/testdata/driver_corpus/
```

Expected: PASS, 3 `.bson` files.

- [ ] **Step 3: Write the decode assertions**

Create `collector/ckpt/corpus_compat_test.go`:

```go
package ckpt

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
)

// A collector taking over an existing checkpoint must decode what the previous
// release wrote. #1042 is the precedent: the failure happened in Get() before
// Update(), so rerunning full sync could not clear it.
func TestCkptCorpusDecode(t *testing.T) {
	dir := ckptCorpusDir(t)
	for _, c := range ckptCorpusCases() {
		t.Run(c.name, func(t *testing.T) {
			golden, err := os.ReadFile(filepath.Join(dir, c.name+".bson"))
			require.NoError(t, err, "golden missing: regenerate on driver v1 before the flip")

			var got CheckpointContext
			require.NoError(t, bson.Unmarshal(golden, &got))
			assert.Equal(t, c.cc, got)
		})
	}
}
```

- [ ] **Step 4: Verify**

```bash
export PATH=/opt/homebrew/bin:$PATH
go test ./collector/ckpt -run TestCkptCorpusDecode -count=1 -v
gofmt -l collector/ckpt/corpus_gen_test.go collector/ckpt/corpus_compat_test.go
```

Expected: 3 subtests PASS.

- [ ] **Step 5: Commit**

```bash
git add collector/ckpt/corpus_gen_test.go collector/ckpt/corpus_compat_test.go collector/ckpt/testdata/driver_corpus/
git diff --cached --numstat
git commit -m "test: pin the checkpoint BSON format with a v1 golden corpus (#948)"
```

---

## Stage exit gate

Run before declaring the pre-flip stage done:

```bash
export PATH=/opt/homebrew/bin:$PATH
go build ./... && (cd tools && go build ./...)
git ls-files -z '*.go' | xargs -0 gofmt -l          # expect empty
go vet -composites=false ./...                       # expect empty
go test -count=1 -p 1 ./collector/configure ./collector/filter ./collector/transform ./collector/spool
go test ./common -run '^TestNewChainVerifyingTLSConfig' -count=1
go test -race ./collector -run '^(TestBarrier.*|TestCheckCheckpointUpdate.*|TestWorkerACKNotifications.*|TestWorkerProbeInterval.*|TestCalculateWorkerLowestCheckpoint|TestDispatchBatches)$' -count=3 -shuffle=on -timeout=10m
go test ./oplog -run 'TestTimestampCompareContract|TestDriverCorpus' -count=1
go test ./collector/ckpt -run TestCkptCorpusDecode -count=1
# full MongoDB-backed suite
export MONGOSHAKE_TEST_URL='mongodb://127.0.0.1:27030'
export MONGOSHAKE_TEST_URL_SHARDING='mongodb://127.0.0.1:27018'
export MONGOSHAKE_TEST_URL_CONFIG_SERVER='mongodb://127.0.0.1:27020'
export MONGOSHAKE_TEST_URL_SERVERLESS='mongodb://127.0.0.1:27030'
unset MONGOSHAKE_TEST_URL_SSL MONGOSHAKE_TEST_CA_PEM
go test -p 1 ./... -timeout 40m
```

Any failure must be attributed before changing code: targeted single test →
single package → the same command on a `develop` baseline worktree.

Then, per the project's standing rule, dispatch an independent read-only
adversarial review before any push or PR, and re-verify its findings rather than
accepting them on authority.

## What this plan deliberately does NOT cover

Later plans, each written after this stage lands:

1. **L3** — replace `mtest` in the 6 test files with a repo-owned helper built on `ClientOptions.Deployment` + `drivertest.NewMockDeployment` (A10). Requires reading those 6 files first; their assertion intent must be preserved and mutation-tested.
2. **L0** — the atomic flip: import-path rewrite, `primitive.*`→`bson.*`, `bsontype.*`→`bson.*`, drop `ctx` from `mongo.Connect`, `go.mod` to v2.10.1 + go 1.25.0. Validated by the corpora from Tasks 5-6 plus the full gate stack. Must also add a golden anchor for the **lazy zero-copy path** (`oplog.ParseRaw` / `objectRaw` borrowing), which Tasks 5-6 deliberately leave uncovered. **And must remove or replace the second assertion in `oplog/timestamp_compare_test.go`** (the one calling `primitive.CompareTimestamp`): it is a deliberate compile tripwire for the flip, so the flip owns updating it — otherwise L0 goes red in a file that is not part of its mechanical rewrite. **And must convert the test helper `newMongoClient` at `oplog/change_stream_event_test.go:91`**, the last remaining `mongo.NewClient` + `Client.Connect(ctx)` pair in the repo, which Task 4 was not allowed to touch.
3. **tools module** — `tools/pre-split/pre_split.go` registry/codec migration, separate `go.mod`.
4. **G3/G4** — version matrix 4.4/5.0/6.0/7.0/8.0 and the v1→v2 upgrade-takeover end-to-end test.
5. **Branch split and announcement** — cut the v1 maintenance branch before the flip, define backport rules and an EOL condition, update README and Release Note.