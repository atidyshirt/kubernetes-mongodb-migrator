# MongoDB Kubernetes Operator — Design

## Context

This operator manages MongoDB schema migrations, with:
- a clean, reversible up/down migration mechanism
- a way to link MongoDB databases to the workloads that depend on them
- a mechanism to tell dependent workloads to go read-only during a migration
- a way to point at a Mongo connection and *select* which real databases matter, rather than hand-declaring one Kubernetes object per database

The vocabulary is anchored in concepts a Mongo user already has: connect, database, collection, migrate, pause. See the table in section A.

Status at time of writing: the full model described here is implemented and running, validated both against `envtest` + a real `testcontainers` MongoDB, and against a real `kind` cluster with a real in-cluster MongoDB. Section H lists first-cut gaps that are known and deliberate, not oversights.

---

## A. Custom Resources (CRDs)

| What you're thinking | What we call it | One sentence |
|---|---|---|
| "Here's my Mongo cluster" | `MongoDBConnection` | Where to connect, and with what credentials. |
| "These are my tenant databases" | `MongoDBTarget` | A pattern over database names on one connection — matches one DB or thousands, discovered live. |
| "Here's a migration, and which collections it touches" | `SchemaMigration` | Up/down steps, a `collections: [...]` list, and which `MongoDBTarget`(s) it applies to. |
| "What actually happened to ONE real database" | `SchemaMigrationRun` | One concrete attempt against one matched database: lock → pause → run → resume → unlock. |
| "How my app and the database talk about pausing" | `MongoDBWorkloadBinding` | Links a workload to the database(s) it depends on; carries the pause/resume handshake. |

Collections deliberately do **not** get their own discovery/selector mechanism. Databases are genuinely dynamic — tenants get created and destroyed, so matching them by pattern is doing real work. Collections, by contrast, are something the migration author already knows by name when they write the migration (same as naming a table in a SQL migration tool) — so `SchemaMigration.spec.collections` is just a plain list field.

### A.1 `MongoDBConnection`

One connection string and credential, shared by every `MongoDBTarget` that selects databases within it.

```yaml
apiVersion: mongodb.example.com/v1alpha1
kind: MongoDBConnection
metadata:
  name: primary-cluster
spec:
  connectionSecretRef:
    name: string            # required. Secret must have a "uri" key.
    namespace: string       # optional. Defaults to this object's namespace.
  tlsCaSecretRef:
    name: string             # optional. Not wired up yet - see section H.
status:
  observedGeneration: integer
  conditions: [...]
```

### A.2 `MongoDBTarget`

A live selector over the database names found on one `MongoDBConnection`. One `MongoDBTarget` can match one database or thousands; the set is discovered, not pre-declared. See section F for how discovery actually works.

```yaml
apiVersion: mongodb.example.com/v1alpha1
kind: MongoDBTarget
metadata:
  name: customer-dbs
  labels:
    migration-group: orders   # SchemaMigration selects targets by this label
spec:
  connectionRef:
    name: string              # required. Name of a MongoDBConnection.
  databaseSelector:
    names: [string]            # optional. Exact database names.
    namePattern: string        # optional. Regular expression over database names.
  readPreference: enum          # optional. Used only by migration Jobs, never the app.
status:
  matchedDatabases:
    <realDatabaseName>:
      phase: enum              # Idle | Locked | Degraded
      activeRunRef: {name: string}
      lockAcquiredAt: string
      appliedVersion: integer
  lastDiscoveredAt: string
  conditions: [...]            # Ready: True/False, reason Discovered or DiscoveryFailed
```

`admin`, `local`, and `config` are never matched, even by an overly broad pattern.

### A.3 `SchemaMigration`

States one migration, which collections it touches, and which targets it applies to. Never runs migration steps itself; creates one `SchemaMigrationRun` per `(target, matched database)` pair — always, even when there is only one match, so there is one fan-out code path regardless of fleet size.

```yaml
apiVersion: mongodb.example.com/v1alpha1
kind: SchemaMigration
metadata:
  name: add-customer-index-v12
spec:
  targetSelector:
    matchLabels: {}            # required. Selects MongoDBTarget objects.
  collections: [string]        # required, at least one. Collections this migration touches.
  version: integer              # required, positive. Ordering key, like golang-migrate's N_description.
  image: string                  # required. Container image for the migration Job.
  steps:
    up:   {args: [string]}
    down: {args: [string]}
  backoffLimit: integer          # default 2
  activeDeadlineSeconds: integer # default 600
  rollbackPolicy: enum           # Automatic | Manual, default Manual
  quiesce:
    required: boolean            # default true
    ackTimeoutSeconds: integer   # default 90
    bindingSelector: {}           # optional. Selects MongoDBWorkloadBinding objects.
  maxFailures: integer           # optional. Stop creating new runs after this many runs fail.
status:
  total, succeeded, failed, pending, rollingBack: integer
  runRefs: [{name, targetName, databaseName, phase}]
  conditions: [...]              # AllSucceeded, HasFailures
```

### A.4 `SchemaMigrationRun`

Runs the full migration lifecycle for exactly one real database matched by one `MongoDBTarget`. Created by the `SchemaMigration` controller; not meant to be created directly.

```yaml
apiVersion: mongodb.example.com/v1alpha1
kind: SchemaMigrationRun
metadata:
  name: add-customer-index-v12-customer-dbs-customera-db   # sanitized; see section G
spec:
  targetRef: {name: string}       # required. The MongoDBTarget whose selector matched databaseName.
  databaseName: string            # required. The real database name, exact case preserved.
  collections: [string]           # copied from the parent SchemaMigration.
  version, image, steps, backoffLimit, activeDeadlineSeconds, rollbackPolicy: ...
  rollbackApproved: boolean        # default false. A person sets true to approve a down step when Manual.
  quiesce: {required, ackTimeoutSeconds, bindingRefs: [string]}
status:
  phase: enum   # Pending, Quiescing, Quiesced, Running, Verifying, Succeeded,
                 # Failed, RollingBack, RolledBack, RollbackFailed, ReadyToResume
  appliedVersion: integer
  currentJobRef: {name: string}
  attempts: integer
  failureReason: enum   # QuiesceTimeout, UpJobFailed, VerificationFailed
  bindingStates: {<bindingName>: {readonlyState: string}}
  startedAt, completedAt: string
  conditions: [...]
```

### A.5 `MongoDBWorkloadBinding`

Links one or more `MongoDBTarget` objects to the Pods that use them, and runs the two-phase read-only handshake (section E). `spec.targetRefs` names targets, not databases directly — the binding controller resolves each target's live match set on every reconcile, so ack state is tracked per real database name (`status.perDatabase`), not per target.

```yaml
apiVersion: mongodb.example.com/v1alpha1
kind: MongoDBWorkloadBinding
metadata:
  name: orders-api-binding
spec:
  targetRefs: [{name: string}]     # required, at least one.
  workloadSelector: {}              # required. Selects the Pods for this workload.
  signalChannel: enum               # Watch | DownwardAPI, default Watch
  readonlyAnnotationKey: string     # used only when signalChannel is DownwardAPI
  ackTimeoutSeconds: integer        # default 90
status:
  observedPodCount: integer
  perDatabase:
    <realDatabaseName>:
      readonlyState: enum   # Clear, SignalSent, Acked, AckTimeout, ClearSignalSent
      ackedPods: [string]
      pendingPods: [string]
      lastTransitionTime: string
  conditions: [...]          # AllAcked
```

A dedicated CRD rather than a bare label convention, because the handshake needs a persisted, queryable, watchable home for per-database ack state — a label has nowhere to put that. It also makes quiesce-eligibility an explicit opt-in by the workload owner, not an accident of a loosely-matching label.

---

## B. Diagrams

### B.1 Object relationships

```mermaid
flowchart TD
    CONN["MongoDBConnection<br/>(connection string + creds)"]
    MT["MongoDBTarget<br/>(selector, discovers real databases, holds the lock)"]
    SM["SchemaMigration<br/>(one migration, many targets)"]
    SMR["SchemaMigrationRun<br/>(one migration, one real database)"]
    WB["MongoDBWorkloadBinding<br/>(links targets to Pods)"]
    JOB["Job<br/>(runs the migration image)"]
    SECRET["Secret<br/>(DB connection data)"]
    POD["Pod<br/>(the app)"]
    MONGO[("Real MongoDB<br/>(many real databases)")]

    CONN -- "connectionSecretRef" --> SECRET
    MT -- "connectionRef" --> CONN
    MT -- "lists real databases, matches selector" --> MONGO
    SM -- "selects by label" --> MT
    SM -- "creates one run per (target, matched db), always" --> SMR
    SMR -- "locks one entry in" --> MT
    SMR -- "creates" --> JOB
    SMR -- "reads bindingRefs, requests quiesce" --> WB
    WB -- "resolves targets' matched databases" --> MT
    WB -- "selects by label" --> POD
    WB -- "signals and waits for ack" --> POD
    JOB -- "uses" --> SECRET
    JOB -- "runs against" --> MONGO
```

### B.2 Interaction sequence (one real database)

```mermaid
sequenceDiagram
    participant Ops as GitOps / person
    participant TargetCtl as MongoDBTarget controller
    participant Mongo as Real MongoDB
    participant SMCtl as SchemaMigration controller
    participant RunCtl as SchemaMigrationRun controller
    participant BindCtl as WorkloadBinding controller
    participant App as App Pod
    participant Job as Migration Job

    Ops->>TargetCtl: apply MongoDBTarget (selector)
    TargetCtl->>Mongo: listDatabaseNames (read-only)
    Mongo-->>TargetCtl: real database names
    TargetCtl->>TargetCtl: merge matches into status.matchedDatabases

    Ops->>SMCtl: apply SchemaMigration, version 1, collections [orders]
    SMCtl->>TargetCtl: read matchedDatabases
    SMCtl->>RunCtl: create one SchemaMigrationRun per matched database
    RunCtl->>TargetCtl: try to lock this database's entry
    TargetCtl-->>RunCtl: lock acquired
    RunCtl->>BindCtl: request quiesce for this database
    BindCtl->>App: send read-only signal
    App-->>BindCtl: send ack
    BindCtl-->>RunCtl: all acks received
    RunCtl->>Job: create Job, direction up, version 1, database <name>
    Job-->>RunCtl: exit code 0
    RunCtl->>TargetCtl: set this database's appliedVersion to 1
    RunCtl->>BindCtl: request clear
    BindCtl->>App: send read-write signal
    App-->>BindCtl: send ack
    BindCtl-->>RunCtl: clear confirmed
    RunCtl->>TargetCtl: release this database's lock
```

### B.3 Failure and rollback path

Unchanged in shape from the single-database design — see section D. The only difference is that the lock, version, and quiesce state all live under one entry of `MongoDBTarget.status.matchedDatabases`, keyed by the real database name, instead of as flat fields.

---

## C. Migration State Machine (per `SchemaMigrationRun`)

```
Pending
  -> try the lock on this run's (target, databaseName) entry.
     Guard: version must equal that entry's appliedVersion + 1.
Quiescing -> Quiesced
  -> ask each listed binding to signal read-only for this database. Wait for all acks.
  -> on timeout or a missing ack: Failed (reason QuiesceTimeout)
Running
  -> create the up Job (args include --database=<exact name>). Watch it.
  -> on Job failure past the retry limit: Failed (reason UpJobFailed)
Verifying -> Succeeded
  -> trust the Job's exit code (no separate verify step in this cut).
ReadyToResume
  -> ask each binding to clear read-only for this database. Wait for confirmation.
  -> release the lock. Final state.

Failed -> RollingBack -> RolledBack -> clear quiesce -> release lock (final state)
       -> or RollingBack fails too -> RollbackFailed (final state, lock stays held on purpose)
```

Every run is independent. One database's `RollbackFailed` never blocks or slows any other database's run, even under the same `MongoDBTarget`.

---

## D. Failure and Rollback

Unchanged from the original design:
- Job-level retries absorb transient failures before the controller acts.
- `rollbackPolicy: Automatic` creates the down Job immediately on `Failed`; if the down Job also fails, the run goes to terminal `RollbackFailed` and deliberately keeps the lock held and the workload read-only — the real schema state is unknown, and guessing further is worse than stopping.
- `rollbackPolicy: Manual` waits for a person to set `spec.rollbackApproved: true`.
- `SchemaMigration.spec.maxFailures` stops *new* runs from being created once that many have failed; runs already in progress are never touched by it.

---

## E. Two-Phase Read-Only Handshake

Unchanged in mechanism from the original design (controller signals, then waits for every workload to ack before running the Job, and symmetrically waits for a clear ack before resuming) - what changed is only the key: ack state is tracked per real database name (`status.perDatabase`), resolved by the binding controller through each `TargetRef`'s live `matchedDatabases`, not declared directly on the binding.

A Pod that disappears mid-signal drops out of the count. A Pod that never acks causes a timeout event, not a forced Pod restart. Fixing a stuck app is a person's job, not this operator's.

---

## F. Discovery (`MongoDBTargetReconciler`)

This is the piece that makes `MongoDBTarget` a live selector instead of a static declaration.

- Connects **read-only** to the `MongoDBConnection` a target references (resolves the Secret, pulls its `uri` key, opens a Mongo client for the duration of one reconcile only — no persistent connection is held).
- Runs `listDatabaseNames` against the real cluster, excludes `admin`/`local`/`config`, and matches the rest against `spec.databaseSelector` (`names` exact list, or `namePattern` regular expression).
- Merges newly matched names into `status.matchedDatabases`, adding each at `{phase: Idle, appliedVersion: 0}`. Existing entries' lock/version state is never touched by a discovery pass.
- Re-polls every 30 seconds, and also re-triggers immediately when the referenced `MongoDBConnection` object changes.
- On a connection error (bad credentials, unreachable host, missing `uri` key), records `Ready: False` with the error message and retries on the same interval — it does not clear existing matches.

This was deliberately **not** done as a separate discovery Job (unlike migrations): it is read-only, so it doesn't carry the same blast-radius concern that migration writes do, and a direct client keeps the feedback loop tight.

---

## G. Migration Job and Ledger

Unchanged in spirit from the original design, with two additions now that one migration can span many real databases:

- The Job's container args now include `--database=<exact real name>` alongside `--direction` and `--version`, so the same image can be pointed at any matched database via its connection Secret.
- Job (and `SchemaMigrationRun`) object **names** cannot contain the real database name verbatim — Mongo allows uppercase letters and other characters a Kubernetes object name (lowercase RFC 1123) does not. `runNameFor`/`sanitizeForK8sName` lossily sanitize the name used for the Kubernetes object only; `spec.databaseName` and the `--database` Job argument always carry the exact, unmodified real name. This was caught by live-cluster validation, not by the test suite, and is now covered by a unit test (`TestRunNameFor_SanitizesUppercaseDatabaseNames`) and an acceptance test using a mixed-case tenant name.

The ledger recommendation (a collection inside the target database itself is the correctness source of truth; `MongoDBTarget.status` is the fast orchestration mirror) is unchanged.

---

## H. Known First-Cut Gaps

These are deliberate scope decisions for this cut, not bugs:

- **No removal of stale `matchedDatabases` entries.** A database that stops matching a selector is never removed from status. Safe (it just means an orphaned entry lingers) but not self-cleaning yet.
- **No Secret-change watch.** Only changes to the `MongoDBConnection` object itself re-trigger discovery immediately; a credential rotation that only touches the Secret's contents takes effect on the next 30-second poll, not instantly.
- **No TLS/CA support wired up.** `tlsCaSecretRef` exists on both `MongoDBConnection` and `MongoDBTarget.spec.readPreference` is defined but neither is consumed by the discovery client yet.
- **No verification step.** `Verifying` currently just trusts the up Job's exit code; a dedicated verify step (re-running a check, not just trusting `0`) can be layered in later without changing any other phase.
- **Per-collection locking (not implemented).** Today the lock is per `(target, database)`, not per `(target, database, collection)`. Two migrations touching disjoint collections in the same database still serialize through one lock. Discussed and deliberately deferred.
- **Expand-contract ordering (not implemented).** A `requires: [migration names]` dependency mechanism was discussed for both cross-collection ordering and expand/migrate/contract phase gating, but not built.

---

## Suggested File Layout (implemented)

Standard `kubebuilder` layout.

- `api/v1alpha1/mongodbconnection_types.go` — `MongoDBConnection` types.
- `api/v1alpha1/mongodbtarget_types.go` — `MongoDBTarget` types, selector + map-shaped lock/version status.
- `api/v1alpha1/schemamigration_types.go` — `SchemaMigration` types, the fan-out controller's state.
- `api/v1alpha1/schemamigrationrun_types.go` — `SchemaMigrationRun` types, the state machine in section C.
- `api/v1alpha1/mongodbworkloadbinding_types.go` — `MongoDBWorkloadBinding` types, per-database ack status.
- `internal/controller/mongodbtarget_controller.go` — discovery: read-only Mongo client, selector matching, status merge.
- `internal/controller/schemamigration_controller.go` — fan-out: list targets, create/own runs per matched database, aggregate status, `maxFailures` circuit breaker.
- `internal/controller/schemamigrationrun_controller.go` — the lock, the quiesce wait, the Job, the rollback path.
- `internal/controller/mongodbworkloadbinding_controller.go` — Pod discovery, resolving targets' matched databases, per-database signal/ack aggregation (both channels), timeout handling.
- `internal/controller/acceptance_test.go`, `helpers_test.go`, `suite_test.go` — `envtest` + `testcontainers` acceptance suite; see the file header comments for the Tier 1 (real discovery)/Tier 2 (discovery bypassed) split.
- `cmd/main.go` — wires all four controllers into a `controller-runtime` manager.
