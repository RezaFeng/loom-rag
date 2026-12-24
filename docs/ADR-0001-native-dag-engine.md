# ADR-0001: Native Typed Async DAG Engine Over Haystack 2.x

- **Status**: Accepted
- **Date**: 2026-12-24
- **Deciders**: loom-rag Architecture Team
- **Related Modules**: `app/pipelines/compiler.py`, `app/pipelines/executor.py`, `app/pipelines/registry.py`, `app/pipelines/contracts.py`, `app/services/release_service.py`

## Context

`loom-rag` is an enterprise, domain-agnostic multimodal knowledge base platform designed for air-gapped and intranet deployments. Both document ingestion (5 input families: PDF/OFD, images, Office documents, spreadsheets, markup/text) and online hybrid retrieval (query analysis, multi-channel recall, DBSF/RRF fusion, PG visibility gating, graph reference walk, amendment co-recall, reranking, DPP/MMR diversity, and citation packing) are expressed as versioned declarative DAGs bound to immutable KB releases (`KbRelease` + CAS-switched `KbBinding`).

We evaluated adopting **Haystack 2.x** (`haystack-ai`) as the underlying pipeline execution engine versus building a native, minimal typed async DAG compiler and executor in Python 3.12 (`app/pipelines/`).

## Decision

We adopt a **native typed async DAG compiler and executor** (`compile_pipeline` + `execute_pipeline` + `OperatorRegistry`) rather than embedding Haystack 2.x.

## Rationale

### 1. Strict Static Port Typing and Graph Verification
- `app/pipelines/compiler.py` validates every DAG statically before execution or release publication:
  - Versioned operator IDs (`<op_name>@<semver>`) resolved against `OperatorRegistry`.
  - Exact input/output port compatibility (`source_ref/v1`, `unit_stream/v1`, `dom_ref/v1`, `chunk_set/v1`, `index_bundle/v1`, `query/v1`, `query_plan/v1`, `ranked_list/v1`, `evidence_set/v1`), including verifying that every `on_unavailable: {use: <target>}` fallback target produces a port type compatible with all downstream consumers.
  - Cycle detection (data edges and fallback edges) via Kahn topological layering, plus forward entry reachability (`40029`) and reverse output reachability (`40030`) so orphan and dead-end nodes are rejected at compile time.
  - Strict parameter allowlists, min/max/enum schema bounds, and per-operator timeout/concurrency resource budgets.
- Haystack 2.x focuses on runtime Python type annotations on component sockets, allows cyclic agent loops by design, and does not enforce declarative fallback-edge port compatibility or dead-end reachability in a single pure-data compilation pass.

### 2. Fail-Closed Policy and Safety Enforcement
- Online retrieval pipelines in `loom-rag` enforce non-negotiable security and data-freshness invariants:
  - **Write-operator ban (`40018`)**: Any operator marked `is_write_op=True` (such as `index.write@1.0.0`) is statically rejected in `kind: retrieve` graphs.
  - **Fail-closed gating (`40025` / `50311`)**: Security-critical operators such as `gate.pg_visibility@1.0.0` declare `failure_semantics="fail_closed"`. The compiler rejects any `on_unavailable` fallback on fail-closed nodes, and the executor refuses to swallow or degrade `fail_closed` errors at runtime.
  - **Release-level policy checks**: `POST /v1/admin/releases/preview` and `publish_kb_release` statically verify release policies (`current-version@1`, `source-required@1`, `amends-co-recall@1`) against compiled graphs without mutating database state.
- Expressing these compile-time security invariants cleanly in Haystack 2.x would require wrapping and monkey-patching its serializer/validator anyway, losing the simplicity advantage of an external framework.

### 3. Zero Heavy Transitive Dependencies and Architectural Hygiene
- `app/pipelines/` depends exclusively on Python 3.12 stdlib (`asyncio`, `dataclasses`, `hashlib`, `json`, `weakref`) and `PyYAML`.
- Pulling in `haystack-ai` introduces dozens of transitive dependencies (telemetry hooks, NLP utilities, HTTP/serialization stacks, Pydantic coupling) that complicate offline/intranet packaging, bloat container images, slow cold starts, and trigger supply-chain review overhead.
- Our native package satisfies all 8 `import-linter` contracts and ArchUnit-style guards (`tests/unit/test_architecture_constraints.py`): `app.pipelines` is strictly independent of `app.db`, `app.models`, `app.integrations`, `app.schemas`, and `fastapi`.

### 4. Deterministic Compiled Digests and Immutable Releases
- `compile_pipeline` canonicalizes every DAG (resolved defaults, sorted JSON keys, normalized node order) and emits a deterministic SHA-256 `compiled_digest`.
- `KbRelease` stores immutable snapshots keyed by `compiled_digest`, enabling:
  - Atomic CAS binding switches (`switch_binding_cas`) and instant rollback.
  - Zero-mutation dry-run previews (`POST /v1/admin/releases/preview`) with exact per-route and per-profile digest diffs against the active binding.
  - Reproducible audit trails linking every `KbIngestRun` and retrieval trace to the exact compiled graph digest.

### 5. Async-First Execution with Cooperative Cancellation and Resumable Windows
- `execute_pipeline` schedules independent nodes in each Kahn topological layer concurrently with `asyncio.gather`, offloads synchronous handlers via `asyncio.to_thread`, enforces per-operator semaphores and `timeout_ms` budgets, and integrates directly with our windowed document runner (`WindowedPassRunner`) for RustFS-backed window checkpoints and cooperative run cancellation.

## Alternatives Considered

| Option | Pros | Why Not Chosen |
| --- | --- | --- |
| **Haystack 2.x** | Mature component ecosystem; familiar to external ML engineers. | Heavy transitive dependency tree; no native fail-closed/write-op compile guard; no deterministic normalized digest; cyclic execution model conflicts with strict DAG compilation. |
| **LangGraph / LlamaIndex Workflows** | Rich stateful agent orchestration primitives. | Over-engineered for deterministic retrieval/ingestion DAGs; tight LLM-centric abstractions; harder to enforce strict static port typing and air-gapped dependency budgets. |
| **Prefect / Airflow** | Enterprise workflow scheduling and retries. | Designed for batch orchestration rather than sub-second P0 online retrieval graphs; we already separate Celery worker dispatch (`app/tasks/`) from in-process DAG execution. |

## Consequences

### Positive
- Complete control over compile-time safety guarantees, latency overhead (sub-millisecond execution dispatch), and dependency footprint.
- Unified declarative YAML/JSON contract shared by both offline ingestion and online retrieval, validated identically in CI, dry-run previews, and production release publishing.
- Easy to test deterministically with zero external services or network access.

### Trade-offs and Mitigations
- **We maintain the engine ourselves**: Mitigated by keeping `app/pipelines/` small (~1,100 LOC total across `compiler.py`, `executor.py`, `registry.py`, `contracts.py`) with >95% unit test coverage and strict `mypy` + `ruff` + `import-linter` gates.
- **No out-of-the-box Haystack third-party integrations**: Mitigated by isolating external adapters behind clean SPI/gateway interfaces in `app/integrations/` (`ModelGatewayClient`, `OpenSearchGateway`, `VisionProviderRegistry`, `RustFSClient`), allowing any model or store to plug into versioned operators in `app/components/`.
