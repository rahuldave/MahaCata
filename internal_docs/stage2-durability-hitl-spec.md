# Stage 2 spec: local durability with checkpoints and typed HITL

## Summary

Stage 2 adds crash-safe durability, checkpoints for workflows and agents, and typed human-in-the-loop (HITL) waits to MahaCata. Every component runs on one machine with SQLite (`executions.db`), local epoch-prefixed NDJSON logs, and local sandboxes (`bwrap`, `sandbox-exec`, or Docker) alongside `provui`, `provr`, and `provclient`. It also defines narrow abstractions (`ExecutionStore`, `JournalBackend`, `ui_doc`, and `provrun_sessions`). With those abstractions, Stage 5 plugs in PostgreSQL, S3 or Azure Blob epoch logs, Entra ID drivers, and Microsoft Teams Adaptive Cards. Core `provrun` and `provevi` contracts do not change.

The work ships as four independent pull requests:

1. **PR 2A (Single ACID `ExecutionStore` with transactional outbox, fenced leases, checkpoints, effects, sessions, and Seal-on-Pause recovery).** `SqliteExecutionStore` (`executions.db`) is the single atomic commit point for live coordination state. It turns on `PRAGMA foreign_keys=ON` and adds `provrun_worker_leases` (`fencing_epoch` and `recovered_from_epoch`), thin `provrun_checkpoints` pointers, `provrun_effects`, `provrun_waits`, `provrun_wait_events`, `provrun_steer_inbox`, `provrun_sessions`, and `provrun_journal_outbox`. Committed outbox rows drain idempotently into `JournalBackend` (`LocalFileJournalBackend`) through `flush_journal_outbox()`, so no hot-path dual-write exists between SQL and disk or S3. Every park and status transition passes through one state-machine gate inside `ExecutionStore`. PR 2A also adds `waiting_human` and `paused` execution statuses, plus `run_paused` and `execution_id` linkage in `provevi` (Schema v10). Last, it adds `Orchestrator.park()` and `resume()`, `delivery_semantics` on `mcp.yaml`, shim epoch fencing, Seal-on-Pause recovery, and an exhaustive state-transition conformance suite.
2. **PR 2B (Mixed runtime checkpoints, `WorkflowContext.step()`, `ProfilePolicy.human_in_loop`, core `hitl.py` and `ui_doc.py` validators, and HITL entry paths).** Wire per-turn checkpoints into `PydanticAIBackend` (`DeferredToolRequests` and Stage 1.5 Code Mode `/scratch/turns/` snapshots) and `provrun-worker-v1` checkpoint and pause frames. Add backwards-compatible `WorkflowContext.step()` and `async_step()` memoization over `provrun_effects`. Add `provrun/hitl.py` (built-in Pydantic models) and `provrun/ui_doc.py` (fail-closed `ui_doc` parser) before any wait writes `ui_doc`. Compile `ProfilePolicy.human_in_loop`, add `BrokerGateway` `202 waiting_human` interception and `/human/ask`, replace the Stage 1.5 `human.ask()` stub, and register HITL and recovery events in `provevi`.
3. **PR 2C (`provui` wait API and React renderer, `provr` CLI, and `provclient` SDK).** Expose `/api/v1/waits*`, `/steer`, and `/resume` routes guarded by `@require` and resource confinement, plus numbered broadcast-and-dismiss SSE events backed by `provrun_wait_events`. PR 2C adds optional `input_schema` and `ui_doc` on `AppManifest` and the `provui` `/waits` form renderer. It also adds `provclient` wait and `waiting_human` helpers, plus `provr waits`, `provr steer`, and `provr attach`.
4. **PR 2D (Local testable HITL examples, example updates, and site docs).** Add a gated Code Mode approval example (`examples/code_mode/sql_hitl_approval.py` with `profile_hitl.yaml`). Add a reviewer override flow in `examples/benefits_navigator/` (`code+pkg://` worker plus `provclient` web UI). Ship a minimal zero-React form-filling app (`examples/hitl_form_app/`) that tests `WorkflowContext.step()` and `SIGKILL` crash recovery, and update site documentation.

## 1. Motivation and local-first scope

Stage 1 and Stage 1.5 established isolated sandboxes, host relays, the extensible Host LLM Egress Proxy, and Code Mode. Yet a single-run crash still discards all in-flight turns, and deterministic Python workflows cannot resume mid-function. Asking a human for approval or structured input also has no durable pause state or UI contract.

These three gaps close on one developer machine within two boundaries:

- **Everything runs locally without cloud services.** A developer can test crash recovery, Seal-on-Pause bundles, Code Mode checkpoint resume, and multi-tab HITL forms with local SQLite, local disk files, and `provu serve`. The setup needs no PostgreSQL server, object store, Redis, or cloud identity provider.
- **Agent-built interactive apps use pure-data primitives and zero executable UI scripts.** Domain users who do not write React or CSS can ask an agent to build a governed workflow or form-filling `app://` for structured human input. Each form pairs Pydantic JSON Schema (`response_schema` and `input_schema`) with a small, pure-data Markdown layout (`ui_doc`). Because the layout is pure data, `provui`, `provr` CLI, external web apps, and future Teams bots render the same form safely. Server-side validation and `provevi` provenance still apply.

### Out of scope for Stage 2

Six capabilities stay deferred so Stage 2 remains compact and reviewable:

1. **Cloud and multi-machine stores (Stage 5).** `PostgresExecutionStore`, `ObjectStoreJournalBackend` (S3 or Azure Blob), `PostgresEvidenceStore`, `BlobPayloadStore`, and remote SSH or mTLS workers stay in Stage 5 behind the Stage 2 ABCs.
2. **Real RBAC, Entra ID, quorum voting tables, and `room://` drivers (Stages 4 and 5).** Stage 2 keeps `scope_id` bound to existing `project://` and `session://` URIs and enforces `"first"` wait resolution. Multi-voter `quorum` and `all` tables stay reserved for Stage 4, and Stage 2 runs over existing `@require` guards (`AllowAllBroker` plus `PasswordFileAuthProvider`).
3. **Stratified context trace decomposition (Stage 4).** Checkpoints record `messages_sha256` and reserve `context_view_sha256`. Splitting `provevi` traces into `system_frame`, `turn_message`, `tool_output`, and `compaction_derivation` stays in Stage 4 (Spec 2 Step 4).
4. **External CLI harnesses and child spawning (Stage 3).** `ClaudeHarness`, `CodexHarness`, `AgyHarness`, and `provrun.spawn_run` stay in Stage 3. Checkpoints reserve `external_session_id` so `--resume` plugs straight in.
5. **Interactive `--shell` PTY attachment (Stages 3 to 5).** Stage 2 ships semantic event attach (`provr attach <exec_id>` over SSE plus `/steer`) and omits interactive container shells.
6. **Live-reloading JS plugins and CRDT co-editing (excluded).** `ui_doc` forbids executable JavaScript. MahaCata omits Lua UI runtimes, Cloudflare Durable Objects, and real-time CRDT document editing.

## 2. Security and evidentiary invariants

Stage 2 preserves the Stage 1 and Stage 1.5 zero-credential worker boundary and adds six durability and HITL invariants:

- **Sealed `provevi` runs stay immutable.** Mutable queues, worker leases, active waits, and steering rows never enter `evidence.db` or sealed `run://` bundles. Pausing or recovering seals attempt `N` (`run_paused` or `run_failed`) and opens linked attempt `N+1` with a new `run_id` sharing `execution_id` and `session_id`.
- **One ACID commit point and no hot-path dual-writes.** `ExecutionStore` holds small relational state tables, thin checkpoint URI pointers, and `provrun_journal_outbox`. Every transition commits state and its coarse outbox milestone in one SQL transaction. `JournalBackend` drains committed outbox rows idempotently to disk (and later S3 or Azure Blob), and MahaCata never rebuilds SQL coordination tables by replaying logs.
- **Fenced single-writer ownership and rotated shim tokens.** Every mutating write from a worker or shim requires the current `fencing_epoch`. A stalled worker whose lease expired receives `ExecutionFencedError` (`409 Conflict`) and cannot overwrite checkpoints, effects, or terminal status. Resuming attempt `N+1` rotates `shim_token_sha256` so attempt `N` shims cannot mutate attempt `N+1`.
- **Unsafe effects fail closed on crash.** Any tool or workflow step with `delivery_semantics: unsafe_to_retry` that entered `started` before a worker died transitions to `ambiguous` on recovery. Automatic retry stops with `unsafe_effect_ambiguous` until an operator or reviewer intervenes.
- **Host-only checkpoint custody and `O_NOFOLLOW` snapshot handling.** Serialized `messages` blobs live in a host-only `0o700` directory outside every sandbox mount so workers cannot tamper with LLM history before resume. Host snapshot and restore of `/scratch` and `/workspace` enforce `O_NOFOLLOW`, regular-file checks (`S_ISREG`, `st_nlink == 1`), and byte and file-count caps. They also reject tar-slip paths and escape symlinks and restore Docker `uid_differs` modes.
- **Zero executable code in `ui_doc` and non-spoofable waits.** `ui_doc` validation runs before saving or rendering and rejects raw HTML, `<script>`, `<iframe>`, `on*` attributes, unsafe URL schemes, external images, and unknown tags. Untrusted sandbox code cannot spoof policy approvals, downgrade `required_roles` or `forbid_self_approval`, or trigger a pause without a host-committed `provrun_waits` row.

## 3. Single-ACID `ExecutionStore` with outbox and archive `JournalBackend` (PR 2A)

A durable execution engine needs one atomic commit point and one state-machine gate. Writing live state to SQL and a separate log file in two steps creates dual-write crash windows. Stage 2 commits live coordination rows and coarse milestone records together in `ExecutionStore` (`packages/provrun/src/provrun/orchestrator.py`), then drains committed outbox rows idempotently into `JournalBackend` (`packages/provrun/src/provrun/journal.py`). Shared conformance suites (`packages/provrun/tests/conformance_journal.py` and `packages/provrun/tests/conformance_durability.py`) verify both interfaces across an exhaustive transition matrix.

```text
+-------------------------------------------------------------------------------+
| BrokerGateway + Orchestrator + bwrap / sandbox-exec / Docker Workers          |
| (All transitions pass through ONE ExecutionStore state-machine gate)          |
+-------+-------------------------------------------------------+---------------+
        | (Single ACID SQL commit:                              | (Immutable audit
        |  state + waits + effects + outbox)                    |  sealed on pause)
        v                                                       v
+---------------------------------------+              +---------------------------+
| ExecutionStore (Single ACID SQL)      |              | provevi (EvidenceStore)   |
|  * SqliteExecutionStore (Stage 2)     |  idempotent  |  * Seal-on-Pause Linked   |
|  * PostgresExecutionStore (Stage 5)   |  outbox      |    run:// bundles         |
|  * leases (epoch, recovered_from)     |  flush       |    (Schema v10)           |
|  * checkpoints, effects, waits,       +------------->+---------------------------+
|    wait_events, steer, sessions       |              | JournalBackend (Archive)  |
|  * provrun_journal_outbox             |              |  * LocalFileJournalBackend|
+---------------------------------------+              |  * ObjectStoreJournal     |
                                                       |    (Stage 5 S3 / Blob)    |
                                                       +---------------------------+
```

The diagram above shows the boundary between the three stores. `ExecutionStore` is the single transactional commit point for queues, worker leases, approval inboxes, effect barriers, and outbox rows. `JournalBackend` and host `0o700` blob directories hold only immutable payloads and idempotent archives exported from committed outbox rows. `provevi` keeps sealed hash-chained compliance evidence separate from mutable execution state.

### 3.0 PR 2A implementation split and seam invariants

PR 2A lands in seven small, stacked pull requests cut along module seams. Each slice stays reviewable and never leaves a half-wired Stage 1/Stage 2 boundary:

| Slice | Module boundary | Must not modify | Key invariant |
|---|---|---|---|
| **PR 2A-1** | `provcat.mcp`, `provevi` Schema v10 (`run_paused`, `execution_id`), `RunContext.finish(status="paused")`, `runner.py` `attempt_index` | `executions.db`, `orchestrator.py`, `journal.py` | Immutable `provevi` bundles seal cleanly on pause and index by `execution_id`. |
| **PR 2A-2a** | Standalone `provrun/journal.py` (`JournalBackend`, `JournalRecord`, `LocalFileJournalBackend`), `__init__.py` journal exports, `JournalBackendConformance` | `orchestrator.py`, `docker_orchestrator.py`, `provui` | Zero SQLite or orchestrator dependencies; atomic `O_NOFOLLOW`/`O_EXCL`/`0o600` batches, strict `from_dict()`, per-batch seq monotonicity, and verified `.idem-*.json` receipts. |
| **PR 2A-2b** | Dedicated `provrun/durability_store.py` (self-validating `__post_init__` dataclasses + 8 durability tables CRUD/fencing + `flush_journal_outbox()`) wired as a mixin into `SqliteExecutionStore` | Stage 1 `reconcile()`, `cancel()`, `list_reconcilable()`, `provui` | Every record dataclass validates non-empty strings, positive non-bool ints, and finite JSON once in `__post_init__`; `_safe_wait_event_payload()` keeps authoritative keys immutable; zero Stage 1 orchestrator behavior changes. |
| **PR 2A-2c** | Single state-machine gate in `SqliteExecutionStore` (`_park_in_tx`, `park_execution`, `prepare_resume`, `transition_status`, `claim_next_queued`, `report_execution_status`, epoch-keyed `provrun_execution_event_seqs` + atomic Stage 1 migration) plus matching guards in `http_execution_client.py`, `internal_executions_api.py`, and Stage 1 `reconcile()`/`cancel()` | Orchestrator `park()`/`resume()` runtime and crash-sealing | The state-machine gate and every Stage 1 caller that touches parked or mid-recovery rows land atomically in one PR so no half-wired seam exists. |
| **PR 2A-3a** | `provrun/__init__.py` (`FENCING_EPOCH_ENV`), `orchestrator.py` (`PROVRUN_FENCING_EPOCH` in `_NEVER_FORWARD_ENV_KEYS`, `_is_current_attempt_epoch()`), `sandbox_uv.py` (`PROVRUN_FENCING_EPOCH`), `http_execution_client.py` (`FENCING_EPOCH_ENV`, epoch-fenced shims, parked status, `/checkpoints`/`/effects`/`/waits` client), `orchestrator_worker.py` (paused and `waiting_human` outcomes), `guard.py`/`jobs_api.py` (`..` traversal guard), `jobs.py` (`JobSupervisor` parked and epoch-checked lifecycle), `internal_executions_api.py` (durability HTTP routes) | Orchestrator `park()`/`resume()` and crash-sealing | Every remote shim, worker entrypoint, internal HTTP route, and `JobSupervisor` watcher propagates `fencing_epoch` and preserves parked states before orchestrators begin acquiring leases on every launch. |
| **PR 2A-3b** | `Orchestrator.park()`/`resume()`, `LocalProcessOrchestrator` and `LocalDockerOrchestrator` lease acquisition, epoch-fenced `_stop_parked_runtime()`, multi-run crash sealing across all `run_ids`, fail-closed SQLite/UTF-8 evidence sealing | Already-tested store/journal/HTTP shims except orchestrator wiring | Epoch-fenced parked-runtime teardown, multi-run crash sealing across all `run_ids`, fail-closed SQLite/UTF-8 evidence sealing, and rotated shim tokens. |
| **PR 2A-4** | Non-blocking polish and follow-up hardening collected from 2A-1 through 2A-3 | Core contracts | Hardening and extra edge-case coverage without blocking Stage 2B. |

### 3.1 Data stored across the three stores

| Data class | Committed in SQL outbox? | Authoritative store | Purpose |
|---|---|---|---|
| Live coordination state (queues, worker leases, active waits, wait event sequence, effect lookup, steer inbox) | No (direct SQL tables) | `ExecutionStore` (`executions.db` SQLite tables in Stage 2; PostgreSQL in Stage 5) | Single ACID source of truth; validated through one state-machine gate |
| Coarse orchestration milestones (park, wait opened, resume, cancel) | Yes (`provrun_journal_outbox`) | `ExecutionStore` first, exported idempotently to `JournalBackend` (`flush_journal_outbox()`) | Crash-safe archive with zero dual-write races between SQL and disk or S3 |
| Large checkpoint payloads (`messages.json`, `/scratch`, `/workspace` snapshots) | No (thin URI pointer in SQL) | Host `0o700` blob directory (Stage 2) or S3 / Azure Blob (Stage 5) | Written once by content hash before SQL records the pointer |
| Sealed audit evidence (`events.jsonl`, `payloads/`, `manifest.json`) | No (separate chain) | `provevi` (`SqliteStore` and `FileStore` `run://` bundles) | Tamper-evident compliance proof sealed on pause or completion |
| Ephemeral streaming UI data (token deltas, live progress ticks) | No | SSE only | Delivered live without writing per-token rows to SQL or disk |

### 3.2 `ExecutionStore` SQLite schema additions

Stage 2 updates `EXECUTION_STATUSES` in `packages/provrun/src/provrun/orchestrator.py` to `("queued", "running", "waiting_human", "paused", "completed", "failed", "cancelled")`, while `TERMINAL_EXECUTION_STATUSES` stays `{"completed", "failed", "cancelled"}`.

`SqliteExecutionStore._connect()` turns on `PRAGMA foreign_keys=ON` alongside `WAL` and `busy_timeout`. Standalone `run_agent()` runs that turn on durability or HITL without an outer `Orchestrator` register a canonical `provrun_executions` row through `new_execution_id()`. They never pass a hashed `gw_exec_id` into foreign-key tables. `packages/provui/src/provui/jobs.py:_EXEC_ID_RE` aligns with `orchestrator.py` and `guard.py` (up to 128 characters), and every path join on `execution_id` (including `LocalFileJournalBackend`) keeps an explicit `".." not in execution_id` guard.

`SqliteExecutionStore` adds eight small tables beside `provrun_executions` (preserving Stage 1's `provrun_execution_event_seqs` dedup table):

```sql
-- 1. Fenced worker lease using {fencing_epoch, recovered_from_epoch}.
--    Initial claim sets fencing_epoch = 1 and recovered_from_epoch = 1 (no prior epoch).
--    Crash takeover CAS-bumps fencing_epoch = old + 1 while keeping recovered_from_epoch = old.
--    When recovered_from_epoch != fencing_epoch, recovery of the prior epoch is unfinished.
CREATE TABLE IF NOT EXISTS provrun_worker_leases (
    execution_id         TEXT PRIMARY KEY REFERENCES provrun_executions(execution_id),
    attempt_id           TEXT NOT NULL,
    attempt_index        INTEGER NOT NULL DEFAULT 1,
    worker_node_id       TEXT NOT NULL,
    fencing_epoch        INTEGER NOT NULL DEFAULT 1,
    recovered_from_epoch INTEGER NOT NULL DEFAULT 1,
    claimed_at           TEXT NOT NULL,
    heartbeat_at         TEXT NOT NULL,
    lease_expires_at     TEXT NOT NULL
);

-- 2. Thin per-turn checkpoint pointer written AFTER host blobs land on disk
CREATE TABLE IF NOT EXISTS provrun_checkpoints (
    execution_id           TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    attempt_id             TEXT NOT NULL,
    step_seq               INTEGER NOT NULL,
    fencing_epoch          INTEGER NOT NULL,
    run_id                 TEXT NOT NULL,
    backend_kind           TEXT NOT NULL, -- pydantic_ai | workflow | code_pkg | harness
    messages_sha256        TEXT,
    messages_uri           TEXT,          -- host-only 0o700 blob outside sandbox mounts
    context_view_sha256    TEXT,          -- reserved for Stage 4 stratified context
    external_session_id    TEXT,          -- reserved for Stage 3 CLI --resume UUID
    scratch_snapshot_uri   TEXT,          -- Stage 1.5 /scratch/turns/ snapshot blob
    workspace_snapshot_uri TEXT,          -- /workspace delta tarball/patch blob
    journal_seq            INTEGER NOT NULL DEFAULT 0,
    created_at             TEXT NOT NULL,
    PRIMARY KEY (execution_id, attempt_id, step_seq)
);

-- 3. External effect barrier and WorkflowContext.step() memoization lookup (epoch-fenced)
CREATE TABLE IF NOT EXISTS provrun_effects (
    effect_key       TEXT PRIMARY KEY,
    execution_id     TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    attempt_id       TEXT NOT NULL,
    fencing_epoch    INTEGER NOT NULL,
    server_uri       TEXT NOT NULL,
    tool_name        TEXT NOT NULL,
    semantics        TEXT NOT NULL CHECK (semantics IN (
        'idempotent_with_key', 'connector_deduplicated', 'at_least_once', 'unsafe_to_retry'
    )),
    status           TEXT NOT NULL CHECK (status IN (
        'planned', 'started', 'completed', 'failed', 'ambiguous'
    )),
    request_sha256   TEXT NOT NULL,
    response_sha256  TEXT,
    response_uri     TEXT,
    grant_id         TEXT,
    grant_consumed   INTEGER NOT NULL DEFAULT 0,
    updated_at       TEXT NOT NULL
);

-- 4. Durable typed HITL waits (at most one active wait per execution)
CREATE TABLE IF NOT EXISTS provrun_waits (
    wait_id                  TEXT PRIMARY KEY,
    execution_id             TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    attempt_id               TEXT NOT NULL,
    fencing_epoch            INTEGER NOT NULL,
    run_id                   TEXT NOT NULL,
    step_seq                 INTEGER NOT NULL,
    wait_key                 TEXT,          -- host-prefixed: "policy:..." | "deferred:..." | "worker:..."
    kind                     TEXT NOT NULL CHECK (kind IN (
        'approval', 'clarification', 'artifact_review', 'form', 'timer', 'external_event'
    )),
    prompt_text              TEXT NOT NULL,
    context_json             TEXT NOT NULL DEFAULT '{}',
    response_schema_json     TEXT NOT NULL,
    ui_doc_text              TEXT,
    ui_doc_ast_json          TEXT,
    ui_hints_json            TEXT NOT NULL DEFAULT '{}',
    policy_rule              TEXT,
    required_roles_json      TEXT NOT NULL DEFAULT '[]',
    quorum_policy            TEXT NOT NULL DEFAULT 'first' CHECK (quorum_policy IN ('first')),
    forbid_self_approval     INTEGER NOT NULL DEFAULT 0,
    requested_by_principal_id TEXT NOT NULL,
    requested_by_actor       TEXT NOT NULL,
    status                   TEXT NOT NULL CHECK (status IN (
        'active', 'approved', 'rejected', 'answered', 'timed_out', 'cancelled'
    )),
    deadline_at              TEXT,
    resolved_by_principal_id TEXT,
    resolved_by_actor        TEXT,
    decision                 TEXT,
    response_json            TEXT,
    grant_id                 TEXT,
    created_at               TEXT NOT NULL,
    resolved_at              TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_provrun_waits_one_active
    ON provrun_waits(execution_id) WHERE status = 'active';
CREATE UNIQUE INDEX IF NOT EXISTS idx_provrun_waits_key
    ON provrun_waits(execution_id, wait_key) WHERE wait_key IS NOT NULL;

-- 5. Monotonic SSE sequence log for GET /api/v1/waits/events across server restarts.
--    payload_json stores non-body summary metadata only (never prompt/context/ui_doc/response).
CREATE TABLE IF NOT EXISTS provrun_wait_events (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    wait_id      TEXT NOT NULL REFERENCES provrun_waits(wait_id),
    execution_id TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    event_type   TEXT NOT NULL CHECK (event_type IN ('wait_opened', 'wait_resolved', 'wait_expired')),
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at   TEXT NOT NULL
);

-- 6. Crash-safe steering inbox drained between agent turns or workflow steps
CREATE TABLE IF NOT EXISTS provrun_steer_inbox (
    steer_id            TEXT PRIMARY KEY,
    execution_id        TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    seq                 INTEGER NOT NULL,
    author_principal_id TEXT NOT NULL,
    author_actor        TEXT NOT NULL,
    body_text           TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    consumed_attempt_id TEXT,
    consumed_at         TEXT,
    UNIQUE (execution_id, seq)
);

-- 7. Lightweight multi-run session head pointer
CREATE TABLE IF NOT EXISTS provrun_sessions (
    session_id           TEXT PRIMARY KEY,
    scope_id             TEXT NOT NULL DEFAULT '', -- project:// or session:// URI in Stage 2
    app_uri              TEXT,
    latest_execution_id  TEXT REFERENCES provrun_executions(execution_id),
    latest_run_id        TEXT,
    latest_checkpoint_at TEXT,
    context_pack_uri     TEXT,
    updated_at           TEXT NOT NULL
);

-- 8. Transactional outbox committed atomically with execution state transitions.
--    flush_journal_outbox() drains pending rows idempotently into JournalBackend.
CREATE TABLE IF NOT EXISTS provrun_journal_outbox (
    outbox_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id     TEXT NOT NULL REFERENCES provrun_executions(execution_id),
    fencing_epoch    INTEGER NOT NULL DEFAULT 1,
    seq              INTEGER NOT NULL,
    attempt_id       TEXT NOT NULL DEFAULT '',
    event_type       TEXT NOT NULL,
    payload_json     TEXT NOT NULL DEFAULT '{}',
    domain_refs_json TEXT NOT NULL DEFAULT '[]',
    idempotency_key  TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    flushed_at       TEXT,
    UNIQUE (execution_id, idempotency_key),
    UNIQUE (execution_id, fencing_epoch, seq)
);
CREATE INDEX IF NOT EXISTS idx_provrun_outbox_pending
    ON provrun_journal_outbox(execution_id, outbox_id)
    WHERE flushed_at IS NULL;
```

### 3.3 `JournalBackend` contract and `LocalFileJournalBackend`

`packages/provrun/src/provrun/journal.py` defines the narrow `JournalBackend(ABC)`:

```python
@dataclass(frozen=True)
class JournalRecord:
    """One append-only orchestration milestone inside an execution epoch."""

    execution_id: str
    fencing_epoch: int
    seq: int
    attempt_id: str
    event_type: str
    payload: dict[str, Any] = field(default_factory=dict)
    domain_refs: tuple[str, ...] = ()
    idempotency_key: str | None = None
    created_at: str = ""


class JournalBackend(ABC):
    """Append-only per-execution log decoupled from ExecutionStore SQL queries."""

    @abstractmethod
    def append_batch(
        self,
        execution_id: str,
        fencing_epoch: int,
        records: Sequence[JournalRecord],
        *,
        expected_seq: int | None = None,
        idempotency_key: str | None = None,
    ) -> int:
        """Append records under fencing_epoch and return the highest committed seq."""

    @abstractmethod
    def read_since(
        self,
        execution_id: str,
        *,
        after_seq: int = 0,
        fencing_epoch: int | None = None,
    ) -> list[JournalRecord]:
        """Read committed records after after_seq in sequence order."""
```

`LocalFileJournalBackend` validates `execution_id`, `fencing_epoch`, and `seq` formats and opens parent directories with `O_DIRECTORY | O_NOFOLLOW` (mode `0o700` when created). Under `fcntl.flock(LOCK_EX)` on the epoch directory, it writes immutable epoch-scoped files at `<work_dir>/<execution_id>/journal/epoch-<fencing_epoch>/batch-<first_seq>.ndjson`. It stages each batch in a temp file with `O_CREAT | O_EXCL | O_NOFOLLOW` (`0o600`) and links it into place through `os.link()`. If `os.link` lacks `dir_fd`, it writes directly with `O_CREAT | O_EXCL | O_NOFOLLOW`. It enforces `expected_seq` and calls `os.fsync()` on the batch file, the `.idem-*.json` receipt, and the epoch directory.

Receipts verify `content_sha256`, `first_seq`, and `highest_seq`. When a caller sets `idempotency_key` and a crash interrupts receipt writing, an existing `batch-<first_seq>.ndjson` with matching content SHA-256 counts as an idempotent replay. Without `idempotency_key`, an existing batch raises `ExecutionFencedError`. In Stage 5, `ObjectStoreJournalBackend` writes the same epoch-prefixed gzipped batches to S3 or Azure Blob with `If-None-Match: *` and requires no changes to `ExecutionStore` or `Orchestrator`.

### 3.4 `provevi` Schema v10 and `delivery_semantics` for Seal-on-Pause

PR 2A makes three foundational runtime updates so Seal-on-Pause works end to end without breaking verification:

- **`run_paused` and `execution_id` in `provevi` (Schema v10).** PR 2A adds `"run_paused"` alongside `"run_completed"` and `"run_failed"` in `ENDINGS`. It updates `packages/provevi/src/provevi/checks.py`, `packages/provevi/src/provevi/sqlite.py` (which maps `run_paused` to `provevi_runs.status = "paused"`), `packages/provevi/src/provevi/telemetry.py`, and `packages/provevi/src/provevi/_cli_ops.py`. It also updates `packages/provrun/src/provrun/context.py` (`RunContext.finish(..., status="paused")`), `packages/provrun/src/provrun/evidence.py`, and `packages/provrun/src/provrun/live.py`. It records `execution_id` and `attempt_index` in `run_created` data and adds an indexed `execution_id` column on `provevi_runs` with a clean migration from Schema v9.
- **`McpPolicyConfig.delivery_semantics`.** PR 2A adds an optional `delivery_semantics` field under `policy:` in `packages/provcat/src/provcat/mcp.py` (`_POLICY_KEYS`). The field accepts `"idempotent_with_key"`, `"connector_deduplicated"`, `"at_least_once"`, and `"unsafe_to_retry"`. When YAML omits the field, `McpPolicyConfig.to_dict()` omits the key to preserve existing manifest digests. At runtime, omitted values default to `"idempotent_with_key"` when `read_only: true` and `"unsafe_to_retry"` when `read_only: false`.
- **Internal shim epoch fencing and `Orchestrator.park()` / `resume()`.** PR 2A extends `Orchestrator(ABC)` with `park(execution_id, *, reason, wait_id=None)` and `resume(execution_id)`. It updates `LocalProcessOrchestrator`, `LocalDockerOrchestrator`, `orchestrator_worker.py`, and ABC test subclasses. `ExecutionReporter` (`http_execution_client.py`) and `internal_executions_api.py` pass `fencing_epoch` on mutating shim calls and return `409 ExecutionFencedError` on mismatch. Those endpoints also accept non-terminal `waiting_human` and `paused` status transitions plus internal checkpoint, effect, and wait calls.

Both `LocalProcessOrchestrator` and `LocalDockerOrchestrator` implement the same Seal-on-Pause and recovery flow:

1. **Normal pause (`waiting_human` or `paused`).** The host writes checkpoint blobs (`messages` in the host-only `0o700` dir, plus `/scratch/turns/` and `/workspace` snapshots with `O_NOFOLLOW` and size caps). It commits `provrun_checkpoints` and a `wait_opened` row in `provrun_journal_outbox` in one SQL transaction fenced by `WHERE fencing_epoch = ?`. It then drains pending outbox rows idempotently into `JournalBackend` through `flush_journal_outbox()`. Last, it seals attempt `N`'s `provevi` bundle with `run_paused`, stops any local subprocess or Docker container, and sets `provrun_executions.status = "waiting_human"` (keeping `ok = True` in `orchestrator_worker.py`).
2. **Crash recovery (`reconcile()`).** Reconcile skips any worker that exited cleanly into an active `provrun_waits` row (`waiting_human`). For dead workers or expired leases, `reconcile()` claims recovery with an atomic SQL CAS (`UPDATE provrun_worker_leases SET fencing_epoch = fencing_epoch + 1, ... WHERE execution_id = ? AND fencing_epoch = ?`). That update keeps `recovered_from_epoch` at the old value so concurrent reconcilers cannot race. Next, `reconcile()` scans `provrun_effects WHERE execution_id = ? AND status = 'started'` directly in SQLite alongside previous-epoch `JournalBackend` records. It transitions `unsafe_to_retry` rows to `ambiguous` and other started rows to `failed`, fenced by epoch. It then writes `observed` closing events (`tool_called` `status="interrupted"`, `attempt_recovered`, `unsafe_effect_ambiguous`) into attempt `N`, seals attempt `N` with `run_failed`, and CAS-sets `recovered_from_epoch = fencing_epoch` (`WHERE fencing_epoch = ? AND recovered_from_epoch != fencing_epoch`). If a crash interrupts recovery, the next reconciler sees `recovered_from_epoch != fencing_epoch` and finishes sealing safely.
3. **Resume (`attempt N+1`).** Resolving an active wait or calling `Orchestrator.resume()` rotates `shim_token_sha256`, bumps `attempt_index`, and transitions `waiting_human` or `paused` back to `queued` with `metadata_json.queued_for_dispatch = 1` (so `claim_next_queued()` dispatches it). Attempt `N+1` opens a new `run_id` sharing `execution_id` and `session_id` (linked through `parent_run`) and restores the latest checkpoint blobs before continuing.

## 4. Mixed runtime checkpoints and HITL entry paths (PR 2B)

### 4.1 Runtime checkpoints across agent and workflow backends

Three runtime shapes execute on Stage 2 durability without OS heap serialization:

- **`PydanticAIBackend` (direct, code, and hybrid modes).** When `human_in_loop` or durability is active, `Agent(...)` includes `DeferredToolRequests` in `output_type`, and `pa.run(...)` passes saved `message_history` and `deferred_tool_results` on resume. After each model and tool turn, the host serializes the message history into the host-only `0o700` blob store (`messages_sha256`, `messages_uri`). When present, it also snapshots `<scratch_dir>/turns/` (`scratch_snapshot_uri`) and the `/workspace` delta (`workspace_snapshot_uri`) and commits a fenced `provrun_checkpoints` row. Between turns, the runner drains `provrun_steer_inbox`, emits `observed` `human_steered` events in `provevi`, and injects steering messages into the next turn.
- **`WorkflowBackend` (`WorkflowContext.step()` and `async_step()`).** Existing callers pass `step(name, args, fn)` and `async_step(name, args, coro_fn)` (`packages/provrun/src/provrun/backends/workflow.py`). PR 2B extends both signatures backwards-compatibly with optional `*, key: str | None = None, semantics: str = "idempotent_with_key"`, routed through a small `ContextVar`-scoped `EffectInterpreter` supporting `live`, `recovery`, and `historical_replay` modes. When a caller sets `key`, `step()` computes `effect_key = sha256(f"{execution_id}:{key}")` and `request_sha256 = sha256(canonical_json(args))`. If `provrun_effects` holds `status == "ambiguous"` (or `status == "started"` for `unsafe_to_retry`), it fails closed with `unsafe_effect_ambiguous`. If `status == "completed"`, it verifies that `request_sha256` matches and fails closed when a caller reuses `key` with different arguments. It then reads `response_uri` with `O_NOFOLLOW`, checks `response_sha256`, and returns the cached result without calling `fn()` again. In `historical_replay` mode, unrecorded external effects fail closed instead of calling `fn()`.
- **Sandboxed `code+pkg://` workers (`provrun-worker-v1`).** `TraceImporter` (`packages/provrun/src/provrun/worker_protocol.py`) extends accepted `kind` values with `"checkpoint"` and `"paused"` in the existing `{"schema": "provrun-worker-v1", "seq": <int>, "kind": ..., "data": ...}` envelope. `sandbox_uv.py`, `docker_orchestrator.py`, and `code_sandbox.py` treat exit code `75` as a clean pause only when `ExecutionStore` confirms an active `provrun_waits` row for `(execution_id, attempt_id, fencing_epoch)`. Without that row, exit `75` fails the run so untrusted code cannot spoof pauses. Inside Code Mode, a turn subprocess that exits `75` after `human.ask()` signals `CodeSandboxSession` and `CodeModeToolset`. They pass a pause signal to `PydanticAIBackend`, which checkpoints and parks the run. On resume, host staging supplies `/input/_checkpoint.json` and `/input/_wait_response.json` read-only.

### 4.2 `ProfilePolicy.human_in_loop` compilation

`packages/provevi/src/provevi/profiles.py` already lists `"human_in_loop"` as an allowed section. PR 2B compiles and enforces it monotonically across inherited and stacked profiles:

```yaml
human_in_loop:
  enabled: true
  default_deadline_seconds: 86400
  forbid_self_approval: false
  approval_rules:
    - id: write-sql-export
      mcp_server: "mcp://acme/*/dev/sql-write"
      tools: ["export_*", "delete_*"]
      required_roles: ["compliance", "systems"]
      forbid_self_approval: true
      quorum_policy: "first"
```

Monotonic inheritance rules enforce safe narrowing. Child profiles may turn on `human_in_loop`, set `forbid_self_approval: true`, lower `default_deadline_seconds`, or append stricter `approval_rules`. In `strict` mode, validation fails closed if a child profile removes a parent approval rule, loosens `forbid_self_approval` from `true` to `false`, or raises `default_deadline_seconds`.

### 4.3 Core `hitl.py` and `ui_doc.py` validators (PR 2B)

PR 2B ships `packages/provrun/src/provrun/hitl.py` and `packages/provrun/src/provrun/ui_doc.py` so every wait validates its schema and `ui_doc` before saving to SQLite.

**Built-in Pydantic HITL models (`hitl.py`):**

- `ApprovalResponse(approved: bool, comment: str = "", conditions: list[str] = [])`
- `QuestionResponse(answer: str)`
- `ChoiceResponse(selected: list[str], other_text: str = "")`

Any `PydanticAIBackend` tool, `WorkflowBackend` step, or Code Mode script may pass a custom Pydantic `BaseModel` or JSON Schema mapping. Schema validation uses `jsonschema.Draft202012Validator` with remote `$ref` resolution disabled, bounded schema depth and byte size, and safe regex pattern checks.

**Pure-data `ui_doc` layout specification (`ui_doc.py`):**

Domain authors and agents need interactive forms and review screens that work without React code. These screens must render across `provui`, external web apps, CLI terminals, and future Microsoft Teams Adaptive Cards. To support those clients, `provrun_waits.ui_doc_text` and optional `AppManifest` start screens (`input_schema` and `ui_doc` in `apps:` config) accept a constrained Markdown document (`ui_doc`).

- **Allowed Markdown.** Standard headings, paragraphs, bold, italic, code spans, bullet lists, and Markdown tables. Markdown links accept only `http://` and `https://` URLs and reject `javascript:`, `data:`, `vbscript:`, and `file:`. The parser also blocks external Markdown image embeds (`![alt](url)`) to prevent tracking beacons or SSRF.
- **Seven allowlisted declarative tags (zero JavaScript):**

| Tag | Required attributes | Purpose |
|---|---|---|
| `<Callout kind="info\|warning\|danger">...</Callout>` | `kind` | Highlights policy gates, risk summaries, or instructions |
| `<Table from="context.key" columns="a,b,c" />` | `from` | Renders structured rows from `wait.context_json` (rejects `__proto__`, `constructor`, `prototype`; caps row and cell counts) |
| `<Artifact ref="output:path" label="..." />` | `ref` | Links or previews a staged `/output` or `run://` artifact read-only |
| `<Diff ref="output:workspace.patch" />` | `ref` | Displays a unified diff from a run artifact |
| `<Field name="field_name" label="..." help="..." />` | `name` | Binds one input control to a property in `response_schema` or `input_schema` |
| `<Choice name="field_name" mode="single\|multi" />` | `name` | Renders radio buttons, select dropdown, or checkboxes from schema `enum` |
| `<Confirm name="approved" approve-label="Approve" reject-label="Reject" />` | `name` | Renders primary approve and reject controls for boolean approval fields |

- **Fail-closed parser and artifact confinement.** `ui_doc.py` parses `ui_doc` into a typed JSON AST (`ui_doc_ast_json`) at wait creation and `AppManifest` validation. It rejects raw HTML, `<script>`, `<iframe>`, `on*` event attributes, template expressions (`{...}` outside backtick code spans), and unknown tags. `<Artifact>` and `<Diff>` refs reject `..`, `%2f`, `\`, any leading `/`, NUL bytes, and symlinks or hardlinks. `output:` refs bind to the wait's own `(execution_id, run_id)`. At serve time, `run://` refs require `evidence.read` and `evidence.bodies` checks with `X-Content-Type-Options: nosniff` and plain-text or `Content-Disposition: attachment` headers. Any required property in `response_schema` omitted from `<Field>`, `<Choice>`, or `<Confirm>` automatically appends a generated fallback control.

### 4.4 Unified HITL entry paths

Every HITL pause lands in one `provrun_waits` row, one `provevi` event stream, and one `Orchestrator.park()` flow:

1. **`BrokerGateway` pre-tool interception.** When a tool call matches a compiled `ProfilePolicy.human_in_loop` rule (or requires `L4_APPROVED_HIGH_IMPACT_ACTION` authority without an active grant), `BrokerGateway` skips upstream dispatch. It writes `provrun_effects(status="planned", fencing_epoch=...)`, opens a `provrun_waits` row (`kind="approval"`, `wait_key="policy:<effect_key>"`), records `observed` `human_approval_requested` in `provevi`, and returns `HTTP 202 Accepted` with `{"status": "waiting_human", "wait_id": ..., "effect_key": ...}`. On resume, `BrokerGateway` verifies that the resolved grant matches `(execution_id, server_uri, tool_name, request_sha256)` and marks `grant_consumed = 1` atomically (never trusting a worker-supplied `grant_id` alone). Both `broker_gateway_toolset` and `_direct_host_mcp_toolset` in `pydantic_ai.py`, plus `mcp-call` and `provrun_tools.mcp.call()`, handle `HTTP 202` by surfacing a pause or deferral instead of raising a hard error.
2. **`PydanticAIBackend` deferred tools (`ApprovalRequired` and `CallDeferred`).** `PydanticAIBackend` waits for `pa.run()` to return `DeferredToolRequests` (so parallel deferred calls batch cleanly into one wait row under `idx_provrun_waits_one_active` without leaving unpaired `ToolCallPart`s). It opens a `provrun_waits` row (`wait_key="deferred:<turn>:<hash>"`), checkpoints messages, and exits cleanly so `Orchestrator.park()` seals attempt `N`. On resume, `PydanticAIBackend` passes `message_history` and `DeferredToolResults` built from `wait.response_json`.
3. **Explicit `human.ask()` from workflows, `code+pkg://` workers, and Code Mode.** PR 2B replaces the Stage 1.5 stub in `/tools/py/provrun_tools.py` (`human.ask(prompt, *, schema=..., ui_doc=None, kind="form", wait_key=None, deadline_seconds=None)`). It adds `POST /api/v1/broker/{execution_id}/human/ask` in `BrokerGateway._parse_route()` (no query string, no encoded slashes, `allow_api_key=False`), `/tools/bin/mcp-call human ask`, and `WorkflowContext.human_ask()`. Untrusted sandbox code cannot request `kind="approval"`, cannot weaken `required_roles` or `forbid_self_approval` below profile policy, and always receives a host-prefixed `wait_key="worker:<key>"` disjoint from `policy:` gates. On attempt `N+1` replay, `human.ask()` returns the already-resolved validated response for `(execution_id, wait_key)`. Otherwise it opens the wait, returns `HTTP 202`, and exits with code `75` so the host parks and seals attempt `N`.

### 4.5 New `provevi` evidence events and `live.py` visibility

PR 2B registers eight new event types across `packages/provrun/src/provrun/evidence.py`, `packages/provrun/src/provrun/otel.py` (`_OPERATION`/`_ATTRIBUTES`), `packages/provevi/src/provevi/live.py`, `packages/provevi/src/provevi/_cli_ops.py`, and `packages/provevi/src/provevi/mlflow_copy.py`:

- `human_approval_requested`, `human_approval_granted`, `human_approval_denied`
- `human_wait_opened`, `human_wait_resolved`, `human_steered`
- `attempt_recovered`, `unsafe_effect_ambiguous`

Visibility rules in `packages/provevi/src/provevi/live.py`:

- **`names`.** Exposes `wait_id`, `kind`, `decision`, `policy_rule`, and `grant_id` (already in `_NAME_KEYS`). Because `_NAME_KEYS` rejects numbers, it adds explicit integer allowlist entries for `attempt_index` and `fencing_epoch` (matching `_CODE_EXECUTED_INT_NAME_KEYS`).
- **`usage`.** Adds `response_schema_sha256` and `response_sha256` (validated with `_SHA256.fullmatch()`).
- **`bodies`.** Adds `resolved_by_principal_id`, `resolved_by_actor`, `prompt_text`, `ui_doc`, `context_json`, `response_json`, and `body_text` (with host-path scrubbing applied in `provui/jobs.py` and `provui/worker.py`).

## 5. Wait API and client surfaces (PR 2C)

### 5.1 `provui` HTTP and numbered SSE routes

`packages/provui/src/provui/waits_api.py` mounts wait and steering endpoints with `GET /api/v1/waits/events` registered before `GET /api/v1/waits/{wait_id}` so FastAPI never matches `"events"` as a `wait_id`:

| Method and path | Guard (`@require`) | Behavior |
|---|---|---|
| `GET /api/v1/waits` | `run.read` | Lists waits filtered by `status`, `execution_id`, `session_id`, `kind`, and `required_role`, applying `_check_handle_access()` per wait and gating body fields behind `evidence.bodies` |
| `GET /api/v1/waits/events` | `run.read` | Numbered SSE stream (`id: <seq>`) backed by `provrun_wait_events` with `Last-Event-ID` and `?after=` replay across restarts, filtered by `_check_handle_access()`. `payload_json` carries only non-body metadata (`wait_id`, `execution_id`, `kind`, `status`, `decision`, `required_roles`) and never `prompt_text`, `context_json`, `ui_doc`, or `response_json` (clients fetch body fields from `GET /api/v1/waits/{wait_id}` under `evidence.bodies`) |
| `GET /api/v1/waits/{wait_id}` | `run.read` | Returns wait metadata, `response_schema`, parsed `ui_doc_ast`, and linked execution and run IDs after `_check_handle_access()` and `evidence.bodies` checks |
| `POST /api/v1/waits/{wait_id}/resolve` | `run.approve` | Checks `_check_handle_access()`, `required_roles`, and `forbid_self_approval` (`principal.id != requested_by_principal_id` AND `principal.actor != requested_by_actor`, failing closed if requester identity is blank). Validates `response_json` against `response_schema` (and verifies `decision` matches `response_json.approved` for approval waits). Runs atomic CAS `UPDATE provrun_waits ... WHERE wait_id = ? AND status = 'active' AND (deadline_at IS NULL OR deadline_at > ?)`, writes `provevi` event and `provrun_wait_events` (`wait_resolved`), and calls `Orchestrator.resume()` |
| `POST /api/v1/executions/{execution_id}/steer` | `run.steer` | Enforces `_check_handle_access()`, 16 KiB `body_text` cap, and per-execution rate limit before writing a durable row in `provrun_steer_inbox` |
| `POST /api/v1/executions/{execution_id}/resume` | `run.resume` | Checks `_check_handle_access()` and resumes a `paused` or crash-recovered execution |

**Expiry handling and `/executions/{id}/events` behavior.** Both lazy checks (on `GET /waits*` and `POST /resolve`) and periodic `JobSupervisor` or `Orchestrator.reconcile()` sweeps transition overdue waits with an atomic CAS (`UPDATE provrun_waits SET status = 'timed_out' WHERE wait_id = ? AND status = 'active' AND deadline_at <= ?`). They append `wait_expired` to `provrun_wait_events` only when `rowcount == 1`. `GET /api/v1/executions/{execution_id}/events` emits an explicit `waiting_human` or `paused` SSE event and closes cleanly when an attempt parks so streaming clients never hang.

### 5.2 `provui` forms and `provclient` / `provr` clients

- **`AppManifest` start forms (`provevi/apps.py`, `provevi/_cli_ops.py`, `provui/catalog_api.py`).** PR 2C adds optional `input_schema` (Draft 2020-12 JSON Schema) and `ui_doc` (validated through `ui_doc.py`) to `AppManifest`, `cmd_app_write`, and `catalog_api.py` (with `_reject_interpolations`). When present, `provui` renders a ready-to-run form inside the App view so domain users can start runs without custom frontend code.
- **`provui` React frontend (`packages/provui/frontend/` and `web_guard.py`).** PR 2C registers `"waits"` in `DECLARED_SPA_PREFIXES` and `resolve_web_route_requirements()` (`web_guard.py`), `types.ts`, `urlState.ts`, and `AppShell.tsx`. It adds a `/waits` **Approvals & Forms** view (with a live unread badge fed by `/api/v1/waits/events`) and an inline waiting-action card in Run Detail. `UiDocRenderer` renders the validated `ui_doc_ast` and JSON Schema controls natively in React. When any tab, external app, or CLI resolves a wait, the `wait_resolved` SSE event dismisses or updates the open card across other open browser tabs.
- **`provclient` SDK (`packages/provclient/src/provclient/client.py`).** PR 2C adds `list_waits()`, `get_wait()`, `stream_waits()` (with `Last-Event-ID`), `resolve_wait()`, `steer_execution()`, and `resume_execution()`. It updates `submit_and_wait()` with `on_wait: Literal["return", "raise"] = "return"`. That option returns a `waiting_human` outcome with `wait_id` instead of raising `ExecutionError`, so external apps handle parked runs without HTTP `502`.
- **`provr` CLI (`packages/provrun/src/provrun/cli.py`).** PR 2C adds `provr waits list`, `provr waits show <wait_id>`, and `provr waits answer <wait_id>`. The answer command strips ANSI and OSC escape sequences from rendered `ui_doc` text before prompting field by field, and it also accepts `--json`. PR 2C also adds `provr steer <exec_id> "<message>"` and `provr attach <exec_id>` for semantic SSE event tailing with live wait notices.

## 6. Local testable examples and example updates (PR 2D)

Every Stage 2 capability ships with offline, single-machine examples testable in both the CLI and `provui`:

1. **Code Mode HITL approval (`examples/code_mode/sql_hitl_approval.py` + `examples/code_mode/profile_hitl.yaml`).**
   - Uses a dedicated `profile_hitl.yaml` (leaving `examples/code_mode/profile.yaml`, `sql_composition.py`, and `rlm_map_reduce.py` unchanged) that sets `execution.allow_code_mode: true` and `human_in_loop.approval_rules` on a local `export_payouts` MCP tool (`read_only: false`, `delivery_semantics: unsafe_to_retry`). Also runs a mid-script `human.ask()` clarification form (`ui_doc` table of flagged rows plus `ApprovalResponse`).
   - Supports `--workspace DIR` so you can run it and watch it park in `waiting_human` with `/scratch/turns/` snapshotted. You can then approve it in `provui /waits` or `provr waits answer` and inspect the two linked sealed `run://` attempts in `provui` Evidence.
2. **Benefits Navigator reviewer override (`examples/benefits_navigator/`).**
   - Extends the existing pure-stdlib `code+pkg://` worker (`worker_v2.py` speaking `provrun-worker-v1`) with a `high_value_override` scenario. When estimated out-of-pocket cost exceeds a threshold, the worker calls `provrun_tools.human.ask()` with a structured `OverrideReviewForm` schema and `ui_doc`.
   - Updates the stateless `benefits_navigator.web` FastAPI adapter (`:8010`) to handle `waiting_human` from `provclient.submit_and_wait()`, stream `/api/v1/waits/events` through `provclient.AsyncPlatformClient.stream_waits()`, render the `ui_doc` form inline, and call `resolve_wait()`. Open both `http://127.0.0.1:8010` and `http://127.0.0.1:8765/waits` to approve in either UI and watch the other tab dismiss the card live. You can then verify both linked `run://` bundles with `verify_run(require_bundle=True)`.
3. **Agent-built zero-React form app (`examples/hitl_form_app/`).**
   - Uses the portable non-UI-expert primitive with zero custom React or CSS. A cataloged `app://acme/ops/dev/vendor-review/web` declares `input_schema` and `ui_doc` for its start screen. It runs a mixed `WorkflowBackend` and `PydanticAIBackend` (offline mock model by default) that calls `WorkflowContext.step()` and pauses on a custom Pydantic `VendorDecisionForm` and `ui_doc`.
   - Includes `crash_and_resume_demo.py`, which sends `SIGKILL` to the worker mid-run and runs `Orchestrator.reconcile()`. The script verifies the `fencing_epoch` bump, `recovered_from_epoch`, and sealed attempt 1 (`run_failed`, `attempt_recovered`). It then resumes attempt 2 without re-running completed `WorkflowContext.step()` calls.

## 7. Delivery plan and verification criteria

Stage 2 lands in four PRs, each updating its own tests and docs before the next PR opens:

1. **PR 2A (Single ACID `ExecutionStore`, transactional outbox, archive `JournalBackend`, SQLite tables, `provevi` Schema v10, `delivery_semantics`, Seal-on-Pause, conformance tests).**
   - Scope: `provcat/mcp.py`, `provevi/checks.py`, `provevi/sqlite.py`, `provevi/telemetry.py`, `provevi/_cli_ops.py`, `provrun/context.py`, `provrun/evidence.py`, `provrun/live.py`, `provrun/journal.py`, `provrun/durability_store.py`, `provrun/orchestrator.py`, `provrun/docker_orchestrator.py`, `provrun/orchestrator_worker.py`, `provrun/http_execution_client.py`, `provrun/sandbox_uv.py`, `provui/guard.py`, `provui/jobs_api.py`, `provui/internal_executions_api.py`, `provui/jobs.py` (`_EXEC_ID_RE`), ABC test subclasses, `provrun/tests/conformance_journal.py`, and `provrun/tests/conformance_durability.py`.
   - Verification: Conformance tests cover `SqliteExecutionStore` (`PRAGMA foreign_keys=ON`) and `LocalFileJournalBackend` (`fsync`, `O_NOFOLLOW`, crash-before-receipt idempotency), stale-epoch `409 ExecutionFencedError` rejection, and rotated `shim_token_sha256` on resume. Tests also cover concurrent double-reconcile CAS, double-crash mid-recovery (`recovered_from_epoch != fencing_epoch`), the `unsafe_to_retry` -> `ambiguous` auto-retry block, `run_paused` verification in `provevi.verify_run()`, and single-active-wait uniqueness.
2. **PR 2B (Mixed runtime checkpoints, `WorkflowContext.step()`, `ProfilePolicy.human_in_loop`, `hitl.py` + `ui_doc.py` validators, `BrokerGateway` interception, `human.ask()`, `provevi` events).**
   - Scope: `provrun/hitl.py`, `provrun/ui_doc.py`, `provevi/profiles.py`, `provevi/live.py`, `provevi/_cli_ops.py`, `provevi/mlflow_copy.py`, `provrun/evidence.py`, `provrun/otel.py`, `provrun/mcp_gateway.py`, `provrun/mcp_cli.py`, `provrun/_tools_scripts.py`, `provrun/worker_protocol.py`, `provrun/sandbox_uv.py`, `provrun/docker_orchestrator.py`, `provrun/code_sandbox.py`, `provrun/backends/pydantic_ai.py`, `provrun/backends/workflow.py`, and `provrun/runner.py`.
   - Verification: Local `bwrap` and Docker tests check `PydanticAIBackend` `DeferredToolRequests` turn checkpoints and Code Mode `/scratch/turns/` pause and resume. They also verify host-only `messages` blobs and `O_NOFOLLOW` snapshot checks. Tests also cover `WorkflowContext.step()` replay (`request_sha256` mismatch fail-closed and `ambiguous` block), non-spoofable exit code `75`, and `BrokerGateway` `202` single-use `request_sha256` grant binding. Further tests check `human/ask` `worker:` key isolation, `ProfilePolicy.human_in_loop` monotonic rules, `ui_doc.py` XSS and prototype-key rejection, `human_steered` delivery, and `provevi.verify_run()` across linked attempts.
3. **PR 2C (`provui` wait API and numbered SSE, `AppManifest` start forms, React `/waits`, `provclient`, `provr` CLI).**
   - Scope: `provevi/apps.py`, `provevi/_cli_ops.py`, `provui/catalog_api.py`, `provui/waits_api.py`, `provui/app.py`, `provui/jobs_api.py` (`waiting_human`/`paused` SSE termination), and `provui/web_guard.py`. Also `provui/frontend/` (`types.ts`, `urlState.ts`, `AppShell.tsx`, `/waits`, `UiDocRenderer`, Run Detail wait panel, App start-form view), `provclient/client.py`, and `provrun/cli.py`.
   - Verification: Unit tests cover route ordering (`/waits/events` before `/waits/{wait_id}`), `provrun_wait_events` `Last-Event-ID` replay across restarts, `_check_handle_access()` + `evidence.bodies` confinement, and `forbid_self_approval` matching both `Principal.id` and `Principal.actor`. Tests also cover atomic double-resolve CAS + deadline expiry, `steer` size/rate caps, ANSI-stripped `provr waits answer`, `provclient.submit_and_wait(on_wait="return")`, and frontend build plus Vitest checks.
4. **PR 2D (Local testable examples, Benefits Navigator and Code Mode updates, and site documentation).**
   - Scope: `examples/code_mode/sql_hitl_approval.py` + `profile_hitl.yaml`, `examples/benefits_navigator/` (`worker_v2.py` + `web/app.py` HITL override scenario), `examples/hitl_form_app/` + `crash_and_resume_demo.py`, and docs updates (`docs/provrun.md`, `docs/provrun-features.md`, `docs/provui.md`, `docs/app-integration.md`, `docs/reference.md`, `docs/api/index.md`).
   - Verification: Automated offline pytest tests cover all three examples with `SIGKILL` crash recovery and cross-surface resolve. Verification also covers a browser spot check of `provui /waits` and Benefits Navigator `:8010`, plus `uv run --group docs smalldocs render docs --strict` and `uv run --group docs smalldocs check docs`.

## 8. Forward compatibility with Stages 3 to 5

The Stage 2 abstractions prepare the extension points that Stages 3 to 5 build on:

- **Stage 3 (`claude -p`, `codex`, `agy` harnesses).** `provrun_checkpoints.external_session_id` already stores CLI `--resume` session IDs, and `provr attach` sets up the CLI surface where optional terminal state signals plug in.
- **Stage 4 (Local RBAC, quorum voting, and stratified context).** `provrun_waits.required_roles_json`, `forbid_self_approval`, and `provrun_sessions.scope_id` connect directly to Stage 4's policy-backed `PermissionBroker` (with multi-voter quorum tables extending `quorum_policy`). `provrun_checkpoints.context_view_sha256` and `human_wait_resolved` events feed into Spec 2 Step 4's stratified `turn_message` segments.
- **Stage 5 (Azure Postgres, S3 or Azure Blob epoch logs, Entra ID, and Teams).** Swapping `SqliteExecutionStore` to `PostgresExecutionStore` and `LocalFileJournalBackend` to `ObjectStoreJournalBackend` (`If-None-Match: *` epoch batches) requires zero changes in `BrokerGateway`, `PydanticAIBackend`, or `WorkflowBackend`. A Microsoft Teams `app://` adapter compiles the same `ui_doc` AST and `response_schema` into Adaptive Cards and posts clicks back through `provclient.resolve_wait()`.
