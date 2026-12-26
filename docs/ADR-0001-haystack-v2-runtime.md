# ADR-0001: Declarative YAML Compiler Over Haystack 2.x Runtime & OpenTelemetry Tracing

- **Status**: Accepted (Supersedes earlier native DAG executor decision)
- **Date**: 2026-12-25
- **Deciders**: loom-rag Architecture Team
- **Related Modules**: `app/pipelines/compiler.py`, `app/pipelines/haystack_runtime.py`, `app/pipelines/executor.py`, `app/pipelines/registry.py`, `app/pipelines/contracts.py`, `app/core/telemetry.py`, `app/core/middleware.py`

## Context

`loom-rag` is an enterprise, domain-agnostic multimodal knowledge base platform designed for air-gapped and intranet deployments. Both document ingestion (PDF/OFD, images, Office documents, spreadsheets, markup/text) and online hybrid retrieval (query analysis, parallel multi-channel recall, DBSF/RRF fusion, PostgreSQL visibility gating, reference graph walk, amendment co-recall, reranking, DPP/MMR diversity, and citation packing) are declared as versioned DAG YAML/JSON specs bound to immutable KB releases (`KbRelease` + CAS-switched `KbBinding`).

Previously, an early prototype bypassed Haystack 2.x with a custom layer-by-layer loop. To align directly with `docs/PIPELINES.md` §3.2 and `docs/ARCHITECTURE.md` Chapters 2, 3.1, and 7—while preserving 100% of our static safety invariants and offline reliability—we evaluate how to combine our declarative compiler with a genuine **Haystack 2.x (`haystack-ai`)** execution runtime and **OpenTelemetry** tracing.

## Decision

We adopt a **two-layer hybrid pipeline architecture**:

1. **Static Verification & Canonicalization Layer (`app/pipelines/compiler.py`)**:
   - Retains strict compile-time validation of versioned YAML/JSON DAGs against `OperatorRegistry`: port type compatibility, Kahn topological layering, cycle detection (`40027`), entry/output reachability (`40029`/`40030`), parameter schema allowlists (`40031`), resource budgets (`40032`), online write-operator bans (`40018`), `fail_closed` policy guards (`40025`), and deterministic SHA-256 `compiled_digest` snapshots.
2. **Genuine Haystack 2.x Execution Runtime (`app/pipelines/haystack_runtime.py` & `app/pipelines/executor.py`)**:
   - Every `CompiledNode` is wrapped into a real Haystack 2.x `@component` (`CompiledOperatorComponent`) with dynamic input/output sockets (`component.set_input_types`, `component.set_output_types`) supporting both `async def run_async(...)` and synchronous `def run(...)`.
   - `build_haystack_async_pipeline(...)` and `build_haystack_pipeline(...)` assemble real `haystack.AsyncPipeline` and `haystack.Pipeline` graphs using `add_component` and `connect` for all data edges, fallback edges (`on_unavailable: {use: <target>}`), and a root `PipelineInputEmitter` component.
   - `execute_pipeline(...)` genuinely runs the compiled graph via `await hs_pipeline.run_async(...)` (with `Pipeline.run(...)` available for synchronous batch execution), unwrapping `PipelineRuntimeError` causes so domain `CustomException` codes propagate cleanly.
   - `ChunkRecord` <-> `haystack.Document` lossless adapters (`chunk_record_to_haystack_document` / `haystack_document_to_chunk_record`) carry chunk text and full provenance metadata in `haystack.Document` per `docs/ARCHITECTURE.md` §3.1.
   - `HAYSTACK_TELEMETRY_ENABLED=False` is defaulted prior to importing `haystack`, guaranteeing zero external telemetry traffic in air-gapped environments.
3. **In-Process Offline OpenTelemetry Tracing (`app/core/telemetry.py` & `app/core/middleware.py`)**:
   - Idempotently initializes an in-process `opentelemetry.sdk.trace.TracerProvider` with zero network exporters by default, without clobbering pre-configured test or production providers.
   - `RequestContextMiddleware` wraps every HTTP request in a `SpanKind.SERVER` span carrying `http.method`, `http.route`, `http.status_code`, and `loom.trace_id`.
   - `execute_pipeline` and `CompiledOperatorComponent` emit `pipeline.execute` parent spans and `pipeline.operator` child spans (`node_id`, `op`, `status`), linked into the active request trace.

## Runtime Invariants Preserved Inside Haystack Components

Every Haystack `@component` node preserves the full enterprise safety contract:
- **Fail-closed enforcement (`fail-closed` / `50311`)**: Security-critical operators declaring `failure_semantics="fail_closed"` (e.g. `gate.pg_visibility@1.0.0`) or raising `CustomException(custom_code=50311)` NEVER trigger `on_unavailable` fallback and always propagate their error out of `AsyncPipeline.run_async` / `Pipeline.run`.
- **Resilience & Resource Isolation**: Per-operator `asyncio.Semaphore` (`max_concurrency`), `asyncio.to_thread` offloading for synchronous handlers, `asyncio.wait_for` (`timeout_ms`), and deterministic `on_unavailable` (`"skip"` -> `[]` or `{"use": target}` resolved directly from the wired Haystack `fallback_payload` socket).
- **Deterministic Stage Traces**: `PipelineStageTrace` records are collected and returned in exact topological layer order matching `CompiledPipeline.layers`, and `_`-prefixed diagnostic keys in `exec_context` remain propagated back to callers.

## Architectural Hygiene

- All 8 `import-linter` contracts and ArchUnit-style checks (`tests/unit/test_architecture_constraints.py`) remain strictly enforced:
  - `app.pipelines` imports ONLY `app.core`, `app.utils`, `app.pipelines`, stdlib, and external packages (`haystack`, `opentelemetry`, `yaml`).
  - `app.core.telemetry` imports only stdlib and `opentelemetry`, remaining isolated from FastAPI and upper orchestration layers.
- Zero lazy imports are used for Haystack or OpenTelemetry primitives; all dependencies are declared in `pyproject.toml` and verified by `deptry`.

## Consequences

### Positive
- Aligns production execution 1:1 with `docs/ARCHITECTURE.md` and `docs/PIPELINES.md` using real Haystack 2.x `AsyncPipeline`, `Pipeline`, `@component`, and `Document` primitives.
- Retains compile-time deterministic `compiled_digest`, immutable `KbRelease` previews/rollbacks, and non-bypassable `fail-closed` safety invariants.
- Provides standards-compliant OpenTelemetry trace spans across HTTP requests and DAG operators with zero network dependencies by default, while remaining trivially extensible with OTLP exporters in production deployments.

### Trade-offs and Mitigations
- **Wrapper overhead over raw function dispatch**: Negligible relative to I/O, OCR, and search latency; keeping `CompiledOperatorComponent` thin preserves sub-millisecond per-node dispatch.
- **Haystack exception wrapping (`PipelineRuntimeError`)**: Mitigated by explicit cause unwrapping in `unwrap_haystack_runtime_error` so HTTP status codes (`503/50311`, `504/50401`, `500/50021`, `500/50022`) stay unchanged.
