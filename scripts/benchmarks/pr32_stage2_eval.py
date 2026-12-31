# -*- coding: utf-8 -*-
"""PR32 Stage 2 controlled evaluation & live verification harness.

Covers:
  - precheck: git state, ragpro_pr25 container inventory, in-container imports &
    BaseConfig().QOS_MODEL_POOLS, alembic current == 0016_pr25_perf_indexes,
    pr02_runtime.py probe-queues, and read-only GPUStack physical GPU topology probe.
  - live9: snapshot of the 9 live uploaded documents, retry RUN #9 & #12, reparse
    docs #13, #14, #15, poll to terminal state, collect run_status/outcome/
    degraded_reasons/vision_metrics/tagging_metrics, and verify WMF VLM markdown
    persistence in kb_chunk_evidences & kb_doc_trees.
  - e01: single Markdown baseline (end-to-end latency, stage breakdown, cgroup working-set).
  - e02: single large document baseline + cgroup working-set peak memory.
  - e03: concurrent multi-doc P2 drain + Redis QoS active ZSET & Celery queue sampling.
  - e04: P1 fasttrack queue age while P2 bulk is actively draining.
  - e05: >=60 concurrent online retrieval requests during active P2 ingestion load.
  - e06: horizontal scaling of worker-p2 (1 -> 2 -> 1 in finally) with cross-instance
    Redis QoS in-flight & per-container cgroup peak memory sampling.
  - e07_e08: controlled QoSDeferred -> RETRY_WAIT duplicate-work & VisionPageCache /
    element cache hit-rate measurement (restores QoS policy in finally).
  - e09: QOS_MODEL_POOLS comparison (runs ONLY if physical GPU independence is
    verified by live GPUStack probe; otherwise reports UNVERIFIED).

All HTTP calls bypass proxies (trust_env=False). No secrets/API keys are ever
printed to stdout or written to output JSON.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import re
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

REPO_ROOT = Path(__file__).resolve().parents[2]
ENV_COMPOSE_LOCAL = REPO_ROOT / ".env.compose.local"

PR32_CODE25_FILES: tuple[str, ...] = (
    "pyproject.toml",
    "uv.lock",
    "docs/specs/README.md",
    "app/pipelines/executor.py",
    "app/services/ingestion/worker_runner.py",
    "app/core/config.py",
    "app/core/lifespan.py",
    "app/documents/tagging.py",
    "app/components/parsing/tagging.py",
    "app/documents/figure_triage.py",
    "app/components/parsing/vision_figure.py",
    "app/integrations/qos.py",
    "app/integrations/model_gateway.py",
    "app/services/publication/indexer.py",
    "app/components/retrieval.py",
    "app/retrieval/text_tokens.py",
    "app/retrieval/fusion_dpp.py",
    "app/retrieval/rerank_multihop.py",
    "app/services/evidence/search.py",
    "scripts/benchmarks/pr32_stage2_eval.py",
    "tests/api/test_stage6_tagging_lexicon_webhook.py",
    "tests/unit/test_pr32_retry_and_tagging.py",
    "tests/unit/test_pr32_metafile_rendering.py",
    "tests/unit/test_pr32_stage3_qos_indexer.py",
    "tests/unit/test_pr32_stage3_retrieve_shield.py",
)


def _compute_code25_tree_sha256() -> str | None:
    """Compute exact manifest SHA-256 over the 25 PR32 non-spec code/config/test files."""
    lines: list[str] = []
    for rel in PR32_CODE25_FILES:
        path = REPO_ROOT / rel
        if not path.is_file():
            return None
        file_digest = hashlib.sha256(path.read_bytes()).hexdigest()
        lines.append(f"{file_digest}  {rel}\n")
    return hashlib.sha256("".join(lines).encode("utf-8")).hexdigest()


TERMINAL_RUN_STATUSES: frozenset[str] = frozenset(
    {
        "SUCCEEDED",
        "FAILED",
        "CANCELLED",
        "SUPERSEDED",
        "POISONED",
    },
)

EXPECTED_ALEMBIC_REVISION = "0016_pr25_perf_indexes"

# Frozen pre-fix baseline identifiers from pr32_baseline_before.json
LIVE9_RETRY_RUNS: tuple[dict[str, str], ...] = (
    {
        "label": "RUN #9",
        "run_uid": "01a2c76b-2642-7000-a6f9-9be20a6410b1",
        "doc_uid": "01a2c76b-2648-7000-ad98-afb77a772754",
        "title": "《中国南方电网有限责任公司电力安全工作规程 第1部分：发电厂和变电站部分》.doc",
    },
    {
        "label": "RUN #12",
        "run_uid": "01a2c76b-2a82-7000-98e6-1a5875545426",
        "doc_uid": "01a2c76b-2a86-7000-b358-e1659676008d",
        "title": "1105吉阳线工作施工方案.docx",
    },
)

LIVE9_REPARSE_DOCS: tuple[dict[str, str], ...] = (
    {
        "label": "DOC #13",
        "doc_uid": "01a2c76b-32f2-7000-a7dc-66f3a87d6254",
        "title": "500kV青岩站智能远动机至贵阳区控主站系统源端维护功能加装调试（青岩站侧）工作方案V4.docx",
    },
    {
        "label": "DOC #14",
        "doc_uid": "01a2c76b-43b1-7000-8412-416bd228fcd0",
        "title": "500kV独山变电站直流系统改造负荷转移阶段专项工作方案.doc",
    },
    {
        "label": "DOC #15",
        "doc_uid": "01a2c588-e6d2-7000-a0ce-4ba30006a12a",
        "title": "施工方案模板——110千伏北上变电站高支模方案（盘扣） .docx",
    },
)

GPUSTACK_TARGET_MODELS: tuple[str, ...] = (
    "bge-m3",
    "mineru2.5-pro-2605-1.2b",
    "qwen4-35b-a3b-fp8",
    "bge-reranker-v2-m3",
)

E05_QUERIES: tuple[str, ...] = (
    "110千伏北上变电站高支模盘扣式脚手架立杆间距与安全荷载要求",
    "中国南方电网电力安全工作规程高压输电停电验电接地措施",
    "500kV青岩站智能远动机至贵阳区控主站系统源端维护加装调试",
    "500kV独山变电站直流系统改造负荷转移阶段安全技术措施",
    "防城港供电局500kV海港站变电站视频监控系统维修保养施工方案",
    "35kV七门站10kV七明线36号杆消缺工程施工安全注意事项",
)

DEGRADED_PLACEHOLDER_MARKERS: tuple[str, ...] = (
    "无法直接光栅化",
    "按题注占位降级",
    "[矢量图占位",
    "metafile_placeholder",
)

DOC15_UID = "01a2c588-e6d2-7000-a0ce-4ba30006a12a"
WMF_ASSET_REF_RE = re.compile(r"assets/img_[^)\s\"'<>]+?\.png", re.IGNORECASE)

E09_ISOLATED_POOLS: dict[str, str] = {
    "embedding": "gpu_embed",
    "reranker": "gpu_rerank",
    "vision_mineru": "gpu_mineru",
    "vision_paddleocr": "gpu_paddleocr",
    "llm_tagging": "gpu_qwen",
    "vision_qwen_vlm": "gpu_qwen",
}
E09_ISOLATED_POOLS_JSON = json.dumps(E09_ISOLATED_POOLS, separators=(",", ":"))


@dataclass(frozen=True, slots=True)
class EvalContext:
    """Shared runtime parameters for Stage 2 evaluation modes."""

    api_base: str
    compose_project: str
    tenant_id: str
    kb_id: str
    bench_kb_id: str
    timeout_seconds: float
    e03_docs: int
    e05_requests: int
    e05_concurrency: int
    force_live9: bool
    e09_allow_restart: bool
    cold_reset_qos_window: bool = False

    def headers(self, kb_id: str | None = None, *, extra: dict[str, str] | None = None) -> dict[str, str]:
        """Build dev-passthrough headers for local API requests."""
        hdrs = {
            "X-Tenant-ID": self.tenant_id,
            "X-KB-ID": kb_id or self.kb_id,
            "X-Authorized-KB-IDs": "*",
            "X-Principal-ID": "pr32-stage2-eval",
            "X-Principal-Role": "admin",
        }
        if extra:
            hdrs.update(extra)
        return hdrs


def _utc_now_iso() -> str:
    return datetime.now(tz=UTC).isoformat()


def _percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    rank = (len(ordered) - 1) * (pct / 100.0)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return round(ordered[low], 3)
    frac = rank - low
    return round(ordered[low] + (ordered[high] - ordered[low]) * frac, 3)


def _latency_summary(samples_ms: list[float]) -> dict[str, Any]:
    if not samples_ms:
        return {"count": 0, "min_ms": None, "p50_ms": None, "p95_ms": None, "p99_ms": None, "max_ms": None, "mean_ms": None}
    return {
        "count": len(samples_ms),
        "min_ms": round(min(samples_ms), 3),
        "p50_ms": _percentile(samples_ms, 50.0),
        "p95_ms": _percentile(samples_ms, 95.0),
        "p99_ms": _percentile(samples_ms, 99.0),
        "max_ms": round(max(samples_ms), 3),
        "mean_ms": round(sum(samples_ms) / len(samples_ms), 3),
    }


def _run_cmd(
    cmd: list[str],
    *,
    timeout: float = 60.0,
    check: bool = False,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        cmd,
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        input=input_text,
        timeout=timeout,
        check=check,
    )


def _load_env_file_keys(path: Path, keys: set[str]) -> dict[str, str]:
    """Read specific keys from .env.compose.local in memory without logging values."""
    found: dict[str, str] = {}
    if not path.is_file():
        return found
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        if k in keys:
            found[k] = v.strip().strip("'\"")
    return found


def _docker_ps_project(project: str) -> list[dict[str, Any]]:
    proc = _run_cmd(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            f"label=com.docker.compose.project={project}",
            "--format",
            "{{.ID}}",
        ],
        timeout=15.0,
    )
    if proc.returncode != 0:
        return []
    ids = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if not ids:
        return []
    insp = _run_cmd(["docker", "inspect", *ids], timeout=15.0)
    if insp.returncode != 0:
        return []
    raw_items = json.loads(insp.stdout)
    containers: list[dict[str, Any]] = []
    for item in raw_items:
        labels = (item.get("Config") or {}).get("Labels") or {}
        state = item.get("State") or {}
        health = (state.get("Health") or {}).get("Status")
        containers.append(
            {
                "id": str(item.get("Id", ""))[:12],
                "name": str(item.get("Name", "")).lstrip("/"),
                "service": labels.get("com.docker.compose.service"),
                "container_number": labels.get("com.docker.compose.container-number"),
                "image": (item.get("Config") or {}).get("Image"),
                "status": state.get("Status"),
                "running": bool(state.get("Running")),
                "health": health,
                "started_at": state.get("StartedAt"),
            },
        )
    containers.sort(key=lambda c: (str(c.get("service") or ""), str(c.get("name") or "")))
    return containers


def _find_service_containers(project: str, service: str) -> list[str]:
    return [str(c["name"]) for c in _docker_ps_project(project) if c.get("service") == service and c.get("running")]


def _pg_query_json(project: str, sql: str, *, psql_vars: dict[str, str] | None = None) -> Any:
    """Execute a read-only SQL query returning a single JSON value via psql."""
    pg_containers = _find_service_containers(project, "postgres")
    if not pg_containers:
        raise RuntimeError(f"No running postgres container found for project {project}")
    pg_name = pg_containers[0]
    env_vals = _load_env_file_keys(ENV_COMPOSE_LOCAL, {"POSTGRESQL_USERNAME", "POSTGRESQL_DATABASE"})
    pg_user = env_vals.get("POSTGRESQL_USERNAME") or "ragpro"
    pg_db = env_vals.get("POSTGRESQL_DATABASE") or "loom_rag"
    cmd = [
        "docker",
        "exec",
        "-i",
        pg_name,
        "psql",
        "-U",
        pg_user,
        "-d",
        pg_db,
        "-v",
        "ON_ERROR_STOP=1",
    ]
    for k, v in (psql_vars or {}).items():
        cmd.extend(["-v", f"{k}={v}"])
    cmd.extend(["-At", "-f", "-"])
    proc = _run_cmd(cmd, timeout=30.0, input_text=sql)
    if proc.returncode != 0:
        raise RuntimeError(f"psql failed (rc={proc.returncode}): {proc.stderr.strip()[:400]}")
    out = proc.stdout.strip()
    return json.loads(out) if out else None


def _sample_container_cgroup_memory(container_name: str) -> dict[str, Any]:
    """Read cgroup v2 working-set memory (memory.current - inactive_file) from a container."""
    script = (
        "if [ -f /sys/fs/cgroup/memory.current ]; then "
        "cur=$(cat /sys/fs/cgroup/memory.current); "
        "inact=$(awk '/^inactive_file /{print $2}' /sys/fs/cgroup/memory.stat 2>/dev/null || echo 0); "
        "anon=$(awk '/^anon /{print $2}' /sys/fs/cgroup/memory.stat 2>/dev/null || echo 0); "
        'echo "v2 $cur ${inact:-0} ${anon:-0}"; '
        "elif [ -f /sys/fs/cgroup/memory/memory.usage_in_bytes ]; then "
        "cur=$(cat /sys/fs/cgroup/memory/memory.usage_in_bytes); "
        "inact=$(awk '/^total_inactive_file /{print $2}' /sys/fs/cgroup/memory/memory.stat 2>/dev/null || echo 0); "
        'echo "v1 $cur ${inact:-0} 0"; '
        'else echo "unavailable 0 0 0"; fi'
    )
    proc = _run_cmd(["docker", "exec", container_name, "sh", "-c", script], timeout=5.0)
    if proc.returncode != 0:
        return {"container": container_name, "source": "error", "working_set_bytes": None, "current_bytes": None}
    parts = proc.stdout.strip().split()
    if len(parts) < 4 or parts[0] == "unavailable":
        return {"container": container_name, "source": "unavailable", "working_set_bytes": None, "current_bytes": None}
    source, cur_s, inact_s, anon_s = parts[0], parts[1], parts[2], parts[3]
    cur = int(cur_s)
    inact = int(inact_s)
    anon = int(anon_s)
    ws = max(0, cur - inact)
    return {
        "container": container_name,
        "source": f"cgroup_{source}",
        "current_bytes": cur,
        "inactive_file_bytes": inact,
        "anon_bytes": anon,
        "working_set_bytes": ws,
        "working_set_mib": round(ws / (1024 * 1024), 2),
    }


def _snapshot_redis_qos_keys(project: str) -> dict[str, Any]:
    """Snapshot all loom_rag:qos:* Redis keys (string values and ZSET members) read-only."""
    api_containers = _find_service_containers(project, "api")
    if not api_containers:
        return {"error": "api container not found"}
    py_snippet = (
        "import json\n"
        "from redis import Redis\n"
        "r = Redis(host='redis', port=6379, db=0, decode_responses=True)\n"
        "out = {}\n"
        "for k in sorted(r.scan_iter('loom_rag:qos:*')):\n"
        "    t = r.type(k)\n"
        "    if t == 'zset':\n"
        "        out[k] = {'type': 'zset', 'members': r.zrange(k, 0, -1, withscores=True)}\n"
        "    elif t == 'string':\n"
        "        out[k] = {'type': 'string', 'value': r.get(k), 'pttl': r.pttl(k)}\n"
        "    else:\n"
        "        out[k] = {'type': t}\n"
        "print(json.dumps(out))\n"
    )
    proc = _run_cmd(["docker", "exec", api_containers[0], "python", "-c", py_snippet], timeout=10.0)
    if proc.returncode == 0 and proc.stdout.strip():
        return json.loads(proc.stdout.strip())
    return {"error": proc.stderr.strip()[:200]}


def _reset_and_snapshot_redis_qos(project: str, *, cold_reset_qos_window: bool = False) -> dict[str, Any]:
    """Snapshot loom_rag:qos:* keys read-only; optionally clear ONLY ':window' keys when explicitly requested."""
    before = _snapshot_redis_qos_keys(project)
    deleted: list[str] = []
    if cold_reset_qos_window:
        api_containers = _find_service_containers(project, "api")
        if api_containers:
            py_snippet = (
                "import json\n"
                "from redis import Redis\n"
                "r = Redis(host='redis', port=6379, db=0, decode_responses=True)\n"
                "deleted = []\n"
                "for k in sorted(r.scan_iter('loom_rag:qos:*')):\n"
                "    if k.endswith(':window'):\n"
                "        if r.delete(k):\n"
                "            deleted.append(k)\n"
                "print(json.dumps(deleted))\n"
            )
            proc = _run_cmd(["docker", "exec", api_containers[0], "python", "-c", py_snippet], timeout=10.0)
            if proc.returncode == 0 and proc.stdout.strip():
                deleted = json.loads(proc.stdout.strip())
    return {
        "qos_before": before,
        "cold_window_reset_applied": bool(cold_reset_qos_window),
        "deleted_transient_keys": deleted,
    }


def _sample_redis_qos_and_queues(project: str) -> dict[str, Any]:
    """Sample Redis QoS active lease ZSETs and Celery queue depths."""
    redis_containers = _find_service_containers(project, "redis")
    if not redis_containers:
        return {"error": "redis container not found"}
    redis_name = redis_containers[0]
    py_snippet = (
        "import json, time\n"
        "from redis import Redis\n"
        "r = Redis(host='redis', port=6379, db=0, decode_responses=True)\n"
        "now_s, now_us = r.time()\n"
        "now = now_s + now_us / 1e6\n"
        "pools = {}\n"
        "total_leases = 0\n"
        "total_weight = 0\n"
        "for key in sorted(r.scan_iter('loom_rag:qos:*:leases')):\n"
        "    if key.endswith(':ready'):\n"
        "        continue\n"
        "    members = r.zrangebyscore(key, now, '+inf')\n"
        "    p0 = p1 = p2 = w_tot = 0\n"
        "    for m in members:\n"
        "        parts = m.split('|')\n"
        "        prio = parts[0] if len(parts) > 0 else 'unknown'\n"
        "        w = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0\n"
        "        w_tot += w\n"
        "        if prio == 'p0_online':\n"
        "            p0 += w\n"
        "        elif prio == 'p1_fasttrack':\n"
        "            p1 += w\n"
        "        else:\n"
        "            p2 += w\n"
        "    pools[key] = {'leases': len(members), 'total_weight': w_tot, 'p0_weight': p0, 'p1_weight': p1, 'p2_weight': p2}\n"
        "    total_leases += len(members)\n"
        "    total_weight += w_tot\n"
        "queues = {q: int(r.llen(q)) for q in ('p1_fasttrack', 'p2_bulk', 'maintenance')}\n"
        "print(json.dumps({'ts': time.time(), 'total_leases': total_leases, 'total_weight': total_weight, 'pools': pools, 'queues': queues}))\n"
    )
    api_containers = _find_service_containers(project, "api")
    if api_containers:
        proc = _run_cmd(["docker", "exec", api_containers[0], "python", "-c", py_snippet], timeout=8.0)
        if proc.returncode == 0 and proc.stdout.strip():
            return json.loads(proc.stdout.strip())
    # Fallback via redis-cli directly
    q_depths: dict[str, int] = {}
    for q in ("p1_fasttrack", "p2_bulk", "maintenance"):
        p = _run_cmd(["docker", "exec", redis_name, "redis-cli", "LLEN", q], timeout=5.0)
        q_depths[q] = int(p.stdout.strip()) if p.returncode == 0 and p.stdout.strip().isdigit() else -1
    return {"ts": time.time(), "total_leases": 0, "total_weight": 0, "pools": {}, "queues": q_depths}


class BackgroundSampler:
    """Async background sampler for Redis QoS ZSETs, Celery queues, and container cgroup memory."""

    def __init__(self, project: str, container_names: list[str], *, interval_seconds: float = 0.4) -> None:
        """Initialize background telemetry sampler for the target compose project and containers."""
        self._project = project
        self._containers = container_names
        self._interval = interval_seconds
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self.redis_samples: list[dict[str, Any]] = []
        self.memory_peaks: dict[str, dict[str, Any]] = {}
        self.memory_baselines: dict[str, dict[str, Any]] = {}

    async def start(self) -> None:
        """Record baseline cgroup working-set memory and launch periodic sampling task."""
        for cname in self._containers:
            sample = await asyncio.to_thread(_sample_container_cgroup_memory, cname)
            self.memory_baselines[cname] = sample
            self.memory_peaks[cname] = sample
        self._task = asyncio.create_task(self._loop())

    async def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                rs = await asyncio.to_thread(_sample_redis_qos_and_queues, self._project)
                self.redis_samples.append(rs)
                for cname in self._containers:
                    ms = await asyncio.to_thread(_sample_container_cgroup_memory, cname)
                    prev = self.memory_peaks.get(cname, {})
                    cur_ws = ms.get("working_set_bytes")
                    prev_ws = prev.get("working_set_bytes")
                    if cur_ws is not None and (prev_ws is None or cur_ws > prev_ws):
                        self.memory_peaks[cname] = ms
            except Exception:  # noqa: BLE001, S110
                pass
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._interval)
            except TimeoutError:
                continue

    async def stop(self) -> dict[str, Any]:
        """Stop periodic sampling and return aggregated peak Redis QoS, queue, and memory stats."""
        self._stop.set()
        if self._task is not None:
            await self._task
        peak_leases = max((int(s.get("total_leases", 0)) for s in self.redis_samples), default=0)
        peak_weight = max((int(s.get("total_weight", 0)) for s in self.redis_samples), default=0)
        peak_queues: dict[str, int] = {}
        peak_pools: dict[str, dict[str, int]] = {}
        for s in self.redis_samples:
            for q, val in (s.get("queues") or {}).items():
                peak_queues[q] = max(peak_queues.get(q, 0), int(val))
            for pk, pval in (s.get("pools") or {}).items():
                cur = peak_pools.setdefault(pk, {"peak_leases": 0, "peak_weight": 0, "peak_p0": 0, "peak_p1": 0, "peak_p2": 0})
                cur["peak_leases"] = max(cur["peak_leases"], int(pval.get("leases", 0)))
                cur["peak_weight"] = max(cur["peak_weight"], int(pval.get("total_weight", 0)))
                cur["peak_p0"] = max(cur["peak_p0"], int(pval.get("p0_weight", 0)))
                cur["peak_p1"] = max(cur["peak_p1"], int(pval.get("p1_weight", 0)))
                cur["peak_p2"] = max(cur["peak_p2"], int(pval.get("p2_weight", 0)))
        mem_summary: dict[str, Any] = {}
        for cname in self._containers:
            base = self.memory_baselines.get(cname, {})
            peak = self.memory_peaks.get(cname, {})
            b_ws = base.get("working_set_bytes")
            p_ws = peak.get("working_set_bytes")
            delta_mib = round((p_ws - b_ws) / (1024 * 1024), 2) if (b_ws is not None and p_ws is not None) else None
            mem_summary[cname] = {
                "source": peak.get("source"),
                "baseline_working_set_mib": base.get("working_set_mib"),
                "peak_working_set_mib": peak.get("working_set_mib"),
                "delta_working_set_mib": delta_mib,
                "peak_current_bytes": peak.get("current_bytes"),
                "peak_inactive_file_bytes": peak.get("inactive_file_bytes"),
            }
        return {
            "sample_count": len(self.redis_samples),
            "redis_qos_peak_leases": peak_leases,
            "redis_qos_peak_weight": peak_weight,
            "redis_qos_pool_peaks": peak_pools,
            "celery_queue_peaks": peak_queues,
            "cgroup_memory": mem_summary,
        }


def _probe_gpustack_topology() -> dict[str, Any]:
    """Read-only probe of GPUStack topology without leaking API keys."""
    env_vals = _load_env_file_keys(ENV_COMPOSE_LOCAL, {"MODEL_GATEWAY_BASE_URL", "MODEL_GATEWAY_API_KEY"})
    base_url = (env_vals.get("MODEL_GATEWAY_BASE_URL") or "http://192.168.7.153").rstrip("/")
    api_key = env_vals.get("MODEL_GATEWAY_API_KEY") or ""
    headers = {"Accept": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    result: dict[str, Any] = {
        "base_url": base_url,
        "observable": False,
        "physical_gpu_independence": False,
        "v1_models_status": None,
        "v2_workers_status": None,
        "v2_model_instances_status": None,
        "workers": [],
        "target_model_placements": {},
        "gpu_overlap_pairs": [],
        "reason": "",
    }
    try:
        with httpx.Client(trust_env=False, timeout=10.0) as client:
            r_models = client.get(f"{base_url}/v1/models", headers=headers)
            result["v1_models_status"] = r_models.status_code

            r_workers = client.get(f"{base_url}/v2/workers", headers=headers)
            result["v2_workers_status"] = r_workers.status_code

            r_inst = client.get(f"{base_url}/v2/model-instances", headers=headers)
            result["v2_model_instances_status"] = r_inst.status_code

            if r_workers.status_code != 200 or r_inst.status_code != 200:
                result["reason"] = f"GPUStack admin v2 API not observable (workers={r_workers.status_code}, model-instances={r_inst.status_code})"
                return result

            workers_json = r_workers.json()
            inst_json = r_inst.json()
            for w in workers_json.get("items") or []:
                gpus = (w.get("status") or {}).get("gpu_devices") or []
                result["workers"].append(
                    {
                        "id": w.get("id"),
                        "name": w.get("name"),
                        "state": w.get("state"),
                        "gpu_count": len(gpus),
                    },
                )

            placements: dict[str, list[dict[str, Any]]] = {m: [] for m in GPUSTACK_TARGET_MODELS}
            model_gpu_sets: dict[str, set[tuple[Any, int]]] = {m: set() for m in GPUSTACK_TARGET_MODELS}
            for inst in inst_json.get("items") or []:
                mname = str(inst.get("model_name") or "")
                if mname not in placements:
                    continue
                gpu_idxs = [int(g) for g in (inst.get("gpu_indexes") or [])]
                wid = inst.get("worker_id")
                placements[mname].append(
                    {
                        "instance_id": inst.get("id"),
                        "state": inst.get("state"),
                        "worker_id": wid,
                        "worker_name": inst.get("worker_name"),
                        "gpu_indexes": gpu_idxs,
                        "backend": inst.get("backend"),
                    },
                )
                for g in gpu_idxs:
                    model_gpu_sets[mname].add((wid, g))

            result["target_model_placements"] = placements
            result["observable"] = True

            missing = [m for m in GPUSTACK_TARGET_MODELS if not model_gpu_sets[m]]
            overlaps: list[dict[str, Any]] = []
            model_list = list(GPUSTACK_TARGET_MODELS)
            for i, m1 in enumerate(model_list):
                for m2 in model_list[i + 1 :]:
                    inter = model_gpu_sets[m1] & model_gpu_sets[m2]
                    if inter:
                        overlaps.append(
                            {
                                "model_a": m1,
                                "model_b": m2,
                                "shared_worker_gpus": sorted([f"worker:{w}/gpu:{g}" for w, g in inter]),
                            },
                        )
            result["gpu_overlap_pairs"] = overlaps
            if missing:
                result["physical_gpu_independence"] = False
                result["reason"] = f"Missing placement data for models: {missing}"
            elif overlaps:
                result["physical_gpu_independence"] = False
                result["reason"] = f"Shared physical GPUs detected between target models: {overlaps}"
            else:
                result["physical_gpu_independence"] = True
                result["reason"] = (
                    "Verified via GPUStack /v2/workers and /v2/model-instances: "
                    "bge-m3, mineru2.5-pro-2605-1.2b, bge-reranker-v2-m3, and qwen4-35b-a3b-fp8 "
                    "occupy completely disjoint physical (worker_id, gpu_index) sets."
                )
    except Exception as exc:  # noqa: BLE001
        result["reason"] = f"GPUStack probe error: {type(exc).__name__}"
    return result


async def _ensure_bench_kb(client: httpx.AsyncClient, ctx: EvalContext) -> None:
    resp = await client.get(f"{ctx.api_base}/v1/admin/kbs", headers=ctx.headers(ctx.bench_kb_id))
    if resp.status_code == 200:
        items = resp.json().get("data") or []
        if any(str(item.get("kb_id")) == ctx.bench_kb_id for item in items):
            return
    create_resp = await client.post(
        f"{ctx.api_base}/v1/admin/kbs",
        headers=ctx.headers(ctx.bench_kb_id),
        json={"kb_id": ctx.bench_kb_id, "name": "PR32 Stage 2 Benchmark KB"},
    )
    if create_resp.status_code not in (200, 201, 409):
        raise RuntimeError(f"Failed to create bench KB {ctx.bench_kb_id}: HTTP {create_resp.status_code} {create_resp.text[:200]}")


async def _upload_markdown(
    client: httpx.AsyncClient,
    ctx: EvalContext,
    *,
    kb_id: str,
    filename: str,
    content: str,
    batch_uid: str | None = None,
) -> dict[str, Any]:
    data: dict[str, str] = {"title": filename, "mime_type": "text/markdown", "mode": "create"}
    if batch_uid is not None:
        data["batch_uid"] = batch_uid
    idem_key = f"eval-{uuid.uuid4()}"
    t0 = time.perf_counter()
    resp: httpx.Response | None = None
    for attempt in range(8):
        resp = await client.post(
            f"{ctx.api_base}/v1/documents/upload",
            headers=ctx.headers(kb_id, extra={"Idempotency-Key": idem_key}),
            data=data,
            files={"file": (filename, content.encode("utf-8"), "text/markdown")},
        )
        if resp.status_code == 429 and attempt < 7:
            await asyncio.sleep(0.35 * (attempt + 1))
            continue
        break
    if resp is None:
        raise RuntimeError(f"Upload failed ({filename}): no HTTP response")
    submit_ms = (time.perf_counter() - t0) * 1000.0
    if resp.status_code not in (200, 201, 202):
        raise RuntimeError(f"Upload failed ({filename}): HTTP {resp.status_code} {resp.text[:300]}")
    payload = resp.json().get("data") or {}
    return {
        "doc_uid": payload.get("doc_uid"),
        "run_uid": payload.get("run_uid"),
        "doc_version": payload.get("doc_version"),
        "http_status": resp.status_code,
        "submit_ms": round(submit_ms, 2),
        "submitted_at_monotonic": time.perf_counter(),
        "submitted_at_utc": _utc_now_iso(),
    }


async def _poll_runs(
    client: httpx.AsyncClient,
    ctx: EvalContext,
    *,
    kb_id: str,
    run_uids: list[str],
    timeout_seconds: float,
    poll_interval: float = 0.5,
) -> dict[str, dict[str, Any]]:
    deadline = time.perf_counter() + timeout_seconds
    results: dict[str, dict[str, Any]] = {}
    first_claimed_ts: dict[str, float] = {}
    observed_statuses: dict[str, list[str]] = {r: [] for r in run_uids}
    qos_retry_wait_counts: dict[str, int] = dict.fromkeys(run_uids, 0)
    pending = set(run_uids)

    while pending and time.perf_counter() < deadline:
        for ruid in list(pending):
            resp = await client.get(f"{ctx.api_base}/v1/runs/{ruid}", headers=ctx.headers(kb_id))
            if resp.status_code != 200:
                continue
            data = resp.json().get("data") or {}
            status = str(data.get("run_status") or "")
            error_code = data.get("error_code")
            run_epoch = int(data.get("run_epoch") or data.get("epoch") or 0)
            prev_status = observed_statuses[ruid][-1] if observed_statuses[ruid] else ""
            if status and prev_status != status:
                observed_statuses[ruid].append(status)
                if status == "RETRY_WAIT" and error_code == "QOS_POOL_CAPACITY":
                    qos_retry_wait_counts[ruid] += 1
            if ruid not in first_claimed_ts and status not in ("", "QUEUED", "PENDING"):
                first_claimed_ts[ruid] = time.perf_counter()
            if status in TERMINAL_RUN_STATUSES:
                results[ruid] = {
                    "run_uid": ruid,
                    "run_status": status,
                    "outcome": data.get("outcome"),
                    "current_stage": data.get("current_stage"),
                    "error_code": error_code,
                    "run_epoch": run_epoch,
                    "livelock_detected": False,
                    "finished_at_monotonic": time.perf_counter(),
                    "first_claimed_monotonic": first_claimed_ts.get(ruid),
                    "observed_statuses": observed_statuses[ruid],
                }
                pending.remove(ruid)
                continue

            # Livelock circuit-breaker: >= 6 RETRY_WAIT transitions with QOS_POOL_CAPACITY
            # or run_epoch >= 7 while still RUNNING/RETRY_WAIT with QOS_POOL_CAPACITY.
            is_livelock = error_code == "QOS_POOL_CAPACITY" and (qos_retry_wait_counts[ruid] >= 6 or (run_epoch >= 7 and status in ("RUNNING", "RETRY_WAIT")))
            if is_livelock:
                redis_snap = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)
                cancel_resp = await client.post(
                    f"{ctx.api_base}/v1/runs/{ruid}/cancel",
                    headers=ctx.headers(kb_id),
                )
                results[ruid] = {
                    "run_uid": ruid,
                    "run_status": "LIVELOCK_CANCELLED",
                    "outcome": None,
                    "current_stage": data.get("current_stage"),
                    "error_code": error_code,
                    "run_epoch": run_epoch,
                    "livelock_detected": True,
                    "livelock_detail": {
                        "run_epoch": run_epoch,
                        "qos_retry_wait_transitions": qos_retry_wait_counts[ruid],
                        "error_code": error_code,
                        "cancel_http_status": cancel_resp.status_code,
                        "redis_qos_snapshot": redis_snap,
                    },
                    "finished_at_monotonic": time.perf_counter(),
                    "first_claimed_monotonic": first_claimed_ts.get(ruid),
                    "observed_statuses": observed_statuses[ruid],
                }
                pending.remove(ruid)
        if pending:
            await asyncio.sleep(poll_interval)

    for ruid in pending:
        results[ruid] = {
            "run_uid": ruid,
            "run_status": "TIMEOUT",
            "outcome": None,
            "current_stage": None,
            "error_code": "EVAL_POLL_TIMEOUT",
            "livelock_detected": False,
            "finished_at_monotonic": time.perf_counter(),
            "first_claimed_monotonic": first_claimed_ts.get(ruid),
            "observed_statuses": observed_statuses[ruid],
        }
    return results


def _fetch_run_details_pg(project: str, run_uids: list[str]) -> dict[str, dict[str, Any]]:
    if not run_uids:
        return {}
    sql = """
    SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json)
    FROM (
        SELECT
            id, run_uid, kb_id, doc_uid, doc_version, priority,
            run_status, outcome, current_stage, error_code, error_detail,
            worker_owner, crash_count, run_epoch,
            EXTRACT(EPOCH FROM (update_time - create_time)) AS elapsed_seconds,
            warnings_json, checkpoint_json
        FROM kb_ingest_runs
        WHERE run_uid = ANY(string_to_array(:'run_uids_csv', ','))
    ) t;
    """
    rows = _pg_query_json(project, sql, psql_vars={"run_uids_csv": ",".join(run_uids)}) or []
    by_uid: dict[str, dict[str, Any]] = {}
    for r in rows:
        cp = r.get("checkpoint_json") or {}
        traces = [
            {
                "op": tr.get("op"),
                "node_id": tr.get("node_id"),
                "status": tr.get("status"),
                "duration_ms": tr.get("duration_ms"),
            }
            for tr in (cp.get("operator_traces") or [])
        ]
        by_uid[str(r["run_uid"])] = {
            "id": r.get("id"),
            "run_uid": r.get("run_uid"),
            "kb_id": r.get("kb_id"),
            "doc_uid": r.get("doc_uid"),
            "doc_version": r.get("doc_version"),
            "priority": r.get("priority"),
            "run_status": r.get("run_status"),
            "outcome": r.get("outcome"),
            "current_stage": r.get("current_stage"),
            "error_code": r.get("error_code"),
            "error_detail": (str(r.get("error_detail"))[:240] if r.get("error_detail") else None),
            "worker_owner": r.get("worker_owner"),
            "crash_count": r.get("crash_count"),
            "run_epoch": r.get("run_epoch"),
            "elapsed_seconds": round(float(r["elapsed_seconds"]), 3) if r.get("elapsed_seconds") is not None else None,
            "chunk_count": cp.get("chunk_count"),
            "table_count": cp.get("table_count"),
            "warning_count": len(r.get("warnings_json") or []),
            "degraded_reasons": [w.get("code") for w in (r.get("warnings_json") or []) if isinstance(w, dict)],
            "vision_metrics": cp.get("vision_metrics"),
            "tagging_metrics": cp.get("tagging_metrics"),
            "operator_traces": traces,
        }
    return by_uid


def _make_markdown_doc(label: str, *, sections: int = 8, paragraphs_per_section: int = 3) -> str:
    lines = [
        f"# PR32 性能基准测试工程规范 — {label}",
        "",
        f"文档编号：Q/CSG-PR32-{label}  生效日期：2026-12-30",
        "",
    ]
    for s in range(1, sections + 1):
        lines.append(f"## 第 {s} 章 变电站施工与继电保护技术要求 ({label})")
        lines.append("")
        for p in range(1, paragraphs_per_section + 1):
            lines.append(
                f"{s}.{p} 在 110kV/500kV 变电站工程施工中，应严格执行《中国南方电网有限责任公司电力安全工作规程》，"
                f"核对盘扣式高支模立杆纵横间距（<= 900mm）、扫地杆距地高度（<= 300mm）、直流系统负荷转移倒闸步骤"
                f"及智能远动机源端维护调试记录。本段落用于可控基准评测（标识={label}-S{s}P{p}）。",
            )
            lines.append("")
        if s % 3 == 0:
            lines.extend(
                [
                    "| 序号 | 检查项 | 设计标准 | 实测允许偏差 |",
                    "| --- | --- | --- | --- |",
                    f"| 1 | 立杆垂直度 ({label}-S{s}) | <= H/500 | +/- 5mm |",
                    f"| 2 | 直流母线电压 ({label}-S{s}) | 220V | +/- 2% |",
                    "",
                ],
            )
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Mode implementations
# ---------------------------------------------------------------------------


async def run_precheck(ctx: EvalContext) -> dict[str, Any]:
    """Run read-only precheck across git, Docker containers, imports, Alembic, queues, and GPUStack."""
    git_head = _run_cmd(["git", "rev-parse", "HEAD"]).stdout.strip()
    git_branch = _run_cmd(["git", "branch", "--show-current"]).stdout.strip()
    git_status_lines = [line for line in _run_cmd(["git", "status", "--short"]).stdout.splitlines() if line.strip()]

    containers = _docker_ps_project(ctx.compose_project)
    app_checks: dict[str, Any] = {}
    for svc in ("api", "worker-p1", "worker-p2"):
        names = [str(c["name"]) for c in containers if c.get("service") == svc and c.get("running")]
        if not names:
            app_checks[svc] = {"present": False}
            continue
        cname = names[0]
        check_py = (
            "import json; "
            "import app.integrations.qos as _qos; "
            "import metafile_render as _mr; "
            "from app.core.config import BaseConfig; "
            "cfg = BaseConfig(); "
            "print(json.dumps({"
            "'qos_module': True, "
            "'metafile_render': getattr(_mr, '__name__', 'metafile_render'), "
            "'qos_model_pool': cfg.QOS_MODEL_POOL, "
            "'qos_model_pools': cfg.QOS_MODEL_POOLS"
            "}))"
        )
        proc = _run_cmd(["docker", "exec", cname, "python", "-c", check_py], timeout=20.0)
        if proc.returncode == 0:
            app_checks[svc] = {"present": True, "container": cname, "ok": True, "detail": json.loads(proc.stdout.strip())}
        else:
            app_checks[svc] = {"present": True, "container": cname, "ok": False, "error": proc.stderr.strip()[:400]}

    # Alembic check inside api container + PG table cross-check
    api_names = [str(c["name"]) for c in containers if c.get("service") == "api" and c.get("running")]
    alembic_info: dict[str, Any] = {"expected": EXPECTED_ALEMBIC_REVISION, "ok": False}
    if api_names:
        alembic_proc = _run_cmd(["docker", "exec", api_names[0], "alembic", "current"], timeout=20.0)
        raw_out = (alembic_proc.stdout + "\n" + alembic_proc.stderr).strip()
        alembic_info["cli_rc"] = alembic_proc.returncode
        alembic_info["cli_output"] = raw_out[:300]
        alembic_info["ok"] = alembic_proc.returncode == 0 and EXPECTED_ALEMBIC_REVISION in raw_out
    try:
        pg_rev = _pg_query_json(ctx.compose_project, "SELECT to_json(version_num) FROM alembic_version LIMIT 1;")
        alembic_info["pg_alembic_version"] = pg_rev
        if pg_rev != EXPECTED_ALEMBIC_REVISION:
            alembic_info["ok"] = False
    except Exception as exc:  # noqa: BLE001
        alembic_info["pg_error"] = str(exc)[:200]
        alembic_info["ok"] = False

    # probe-queues via scripts/pr02_runtime.py inside api container
    probe_queues_info: dict[str, Any] = {"ok": False}
    if api_names:
        pq_proc = _run_cmd(
            ["docker", "exec", api_names[0], "python", "scripts/pr02_runtime.py", "probe-queues"],
            timeout=45.0,
        )
        probe_queues_info["rc"] = pq_proc.returncode
        if pq_proc.returncode == 0:
            try:
                probe_queues_info["result"] = json.loads(pq_proc.stdout.strip())
                probe_queues_info["ok"] = True
            except json.JSONDecodeError:
                probe_queues_info["stdout"] = pq_proc.stdout.strip()[:400]
        else:
            probe_queues_info["stderr"] = pq_proc.stderr.strip()[:400]

    gpustack = await asyncio.to_thread(_probe_gpustack_topology)

    return {
        "mode": "precheck",
        "timestamp_utc": _utc_now_iso(),
        "git": {
            "branch": git_branch,
            "head": git_head,
            "dirty_count": len(git_status_lines),
            "status_sample": git_status_lines[:30],
        },
        "containers": containers,
        "in_container_checks": app_checks,
        "alembic": alembic_info,
        "probe_queues": probe_queues_info,
        "gpustack_topology": gpustack,
    }


def _inspect_live9_snapshot(project: str, kb_id: str) -> list[dict[str, Any]]:
    sql = """
    SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json)
    FROM (
        SELECT
            d.doc_uid,
            d.title,
            d.ingest_status,
            d.latest_version,
            d.active_version,
            d.active_build_uid,
            ap.active_build_uid AS active_pointer_build_uid,
            ap.active_doc_version AS active_pointer_doc_version,
            r.id AS latest_run_id,
            r.run_uid AS latest_run_uid,
            r.run_epoch,
            r.build_uid,
            r.doc_version AS latest_run_version,
            r.priority,
            r.run_status,
            r.outcome,
            r.current_stage,
            r.error_code,
            r.warnings_json,
            r.checkpoint_json
        FROM kb_documents d
        LEFT JOIN LATERAL (
            SELECT ap_in.active_build_uid, ap_in.active_doc_version
            FROM kb_active_pointers ap_in
            WHERE ap_in.doc_uid = d.doc_uid
              AND ap_in.kb_id = d.kb_id
              AND ap_in.is_deleted = 0
            ORDER BY ap_in.id DESC
            LIMIT 1
        ) ap ON true
        LEFT JOIN LATERAL (
            SELECT *
            FROM kb_ingest_runs ir
            WHERE ir.doc_uid = d.doc_uid
            ORDER BY ir.id DESC
            LIMIT 1
        ) r ON true
        WHERE d.kb_id = :'kb_id' AND d.is_deleted = 0
        ORDER BY d.id ASC
    ) t;
    """
    rows = _pg_query_json(project, sql, psql_vars={"kb_id": kb_id}) or []
    summary: list[dict[str, Any]] = []
    for row in rows:
        cp = row.get("checkpoint_json") or {}
        warnings = row.get("warnings_json") or []
        ap_build_uid = row.get("active_pointer_build_uid")
        run_build_uid = row.get("build_uid")
        ap_matches = bool(ap_build_uid and run_build_uid and str(ap_build_uid) == str(run_build_uid))
        summary.append(
            {
                "doc_uid": row.get("doc_uid"),
                "title": row.get("title"),
                "ingest_status": row.get("ingest_status"),
                "latest_version": row.get("latest_version"),
                "active_version": row.get("active_version"),
                "active_build_uid": row.get("active_build_uid"),
                "active_pointer_build_uid": ap_build_uid,
                "active_pointer_doc_version": row.get("active_pointer_doc_version"),
                "active_pointer_matches_latest_run": ap_matches,
                "latest_run_id": row.get("latest_run_id"),
                "latest_run_uid": row.get("latest_run_uid"),
                "run_uid": row.get("latest_run_uid"),
                "run_epoch": row.get("run_epoch"),
                "build_uid": run_build_uid,
                "latest_run_version": row.get("latest_run_version"),
                "priority": row.get("priority"),
                "run_status": row.get("run_status"),
                "outcome": row.get("outcome"),
                "current_stage": row.get("current_stage"),
                "error_code": row.get("error_code"),
                "warnings_count": len(warnings),
                "degraded_reasons": [w.get("code") for w in warnings if isinstance(w, dict)],
                "vision_metrics": cp.get("vision_metrics"),
                "tagging_metrics": cp.get("tagging_metrics"),
                "chunk_count": cp.get("chunk_count"),
            },
        )
    return summary


def _extract_rasterized_metafile_refs_from_dom(dom_json: Any) -> set[str]:
    """Collect ONLY asset refs whose authoritative DOM node has meta.rasterized_from_metafile == True."""
    found: set[str] = set()

    def _walk(obj: Any) -> None:
        if isinstance(obj, dict):
            meta = obj.get("meta") if isinstance(obj.get("meta"), dict) else {}
            if bool(meta.get("rasterized_from_metafile")):
                for candidate in (obj.get("asset_ref"), meta.get("asset_path"), meta.get("asset_ref")):
                    if isinstance(candidate, str) and candidate.strip().startswith("assets/"):
                        found.add(candidate.strip())
                        break
            for val in obj.values():
                if isinstance(val, (dict, list)):
                    _walk(val)
        elif isinstance(obj, list):
            for item in obj:
                _walk(item)

    _walk(dom_json)
    return found


def _load_docpack_dom_json(project: str, build_uid: str) -> Any:
    """Load authoritative dom.json from the active build's RustFS DocPack inside the api container."""
    api_containers = _find_service_containers(project, "api")
    if not api_containers or not build_uid:
        return {}
    script = (
        "import asyncio, json, sys\n"
        "from sqlalchemy import select\n"
        "from app.core.config import get_config\n"
        "from app.db.session import AsyncSessionLocal\n"
        "from app.documents.docpack import DocPackRangeReader\n"
        "from app.integrations.storage import RustFSClient\n"
        "from app.models.document import KbDocBuild\n"
        "async def main(buid):\n"
        "    st = RustFSClient.from_settings(get_config())\n"
        "    try:\n"
        "        async with AsyncSessionLocal() as db:\n"
        "            b = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == buid))).scalar_one_or_none()\n"
        "            if b is None or not b.docpack_object_key:\n"
        "                print('{}')\n"
        "                return\n"
        "            idx = await DocPackRangeReader.read_index(st, st.bucket_docpack, b.docpack_object_key)\n"
        "            raw = await DocPackRangeReader.read_entry(st, st.bucket_docpack, b.docpack_object_key, 'dom.json', index=idx)\n"
        "            sys.stdout.write(raw.decode('utf-8'))\n"
        "    finally:\n"
        "        await st.close()\n"
        "asyncio.run(main(sys.argv[1]))\n"
    )
    proc = _run_cmd(["docker", "exec", api_containers[0], "python", "-c", script, build_uid], timeout=30.0)
    if proc.returncode != 0 or not proc.stdout.strip():
        return {}
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError:
        return {}


_ASSET_MARKDOWN_IMG_RE = re.compile(r"!\[[^\]]*\]\(\s*assets/img_[A-Za-z0-9_.-]+\.(?:png|jpg|jpeg|webp)\s*\)")
_ASSET_REF_WRAPPER_RE = re.compile(r"[（(]\s*资产引用\s*[:：][^）)]*[）)]")
_RESIDUAL_PUNCT_WS_RE = re.compile(r"[\s#>*_`|\\\-—:：;；,，.。!！?？()（）\[\]【】/]+")


def _strip_all_asset_reference_markup(text: str) -> str:
    """Strip all asset-reference wrappers, markdown image links, bare asset paths, and punctuation."""
    cleaned = _ASSET_MARKDOWN_IMG_RE.sub("", text)
    cleaned = _ASSET_REF_WRAPPER_RE.sub("", cleaned)
    cleaned = WMF_ASSET_REF_RE.sub("", cleaned)
    return _RESIDUAL_PUNCT_WS_RE.sub("", cleaned)


def _evaluate_doc15_wmf_coverage(
    *,
    doc_uid: str,
    build_uid: str | None,
    dom_json: Any,
    asset_chunks: list[dict[str, Any]],
    expected_wmf_count: int = 6,
) -> dict[str, Any]:
    """Verify exact authoritative rasterized-WMF asset IDs in active build chunks, rejecting ordinary PNG substitution."""
    authoritative_wmf_refs = sorted(_extract_rasterized_metafile_refs_from_dom(dom_json))
    wmf_ref_set = set(authoritative_wmf_refs)

    chunk_refs_map: dict[str, list[dict[str, Any]]] = {}
    ordinary_png_refs: set[str] = set()
    for ch in asset_chunks:
        text = str(ch.get("chunk_text") or "")
        for ref in set(WMF_ASSET_REF_RE.findall(text)):
            if ref in wmf_ref_set:
                chunk_refs_map.setdefault(ref, []).append(ch)
            else:
                ordinary_png_refs.add(ref)

    per_asset: list[dict[str, Any]] = []
    covered_count = 0
    for ref in authoritative_wmf_refs:
        matched = chunk_refs_map.get(ref) or []
        has_placeholder = any(any(marker in str(c.get("chunk_text") or "") for marker in DEGRADED_PLACEHOLDER_MARKERS) for c in matched)
        non_ref_lengths: list[int] = []
        for ch in matched:
            stripped = _strip_all_asset_reference_markup(str(ch.get("chunk_text") or ""))
            non_ref_lengths.append(len(stripped))
        max_len = max((len(str(c.get("chunk_text") or "")) for c in matched), default=0)
        has_meaningful_text = any(length > 0 for length in non_ref_lengths)
        is_covered = len(matched) > 0 and not has_placeholder and has_meaningful_text
        if is_covered:
            covered_count += 1
        per_asset.append(
            {
                "asset_ref": ref,
                "rasterized_from_metafile": True,
                "in_dom": True,
                "chunk_count": len(matched),
                "chunk_uids": [str(c.get("chunk_uid")) for c in matched[:5]],
                "has_degraded_placeholder": has_placeholder,
                "max_chunk_text_len": max_len,
                "covered": is_covered,
                "sample_snippet": str(matched[0].get("chunk_text") or "")[:200] if matched else None,
            },
        )

    all_covered = len(authoritative_wmf_refs) == expected_wmf_count and covered_count == expected_wmf_count and all(bool(a["covered"]) for a in per_asset)
    return {
        "doc_uid": doc_uid,
        "active_build_uid": build_uid,
        "expected_wmf_asset_count": expected_wmf_count,
        "discovered_wmf_asset_count": len(authoritative_wmf_refs),
        "covered_wmf_asset_count": covered_count,
        "ordinary_non_wmf_png_count": len(ordinary_png_refs),
        "all_6_wmf_assets_covered": all_covered,
        "per_asset_coverage": per_asset,
    }


def _inspect_doc15_wmf_asset_coverage(project: str, doc_uid: str = DOC15_UID) -> dict[str, Any]:
    """Inspect active-build DocPack dom.json & kb_chunk_evidences for DOC #15 to verify all 6 exact rasterized WMF assets."""
    build_sql = """
    SELECT COALESCE(row_to_json(t), '{}'::json)
    FROM (
        SELECT
            COALESCE(
                (SELECT ap.active_build_uid FROM kb_active_pointers ap WHERE ap.doc_uid = :'doc_uid' AND ap.is_deleted = 0 ORDER BY ap.id DESC LIMIT 1),
                (
                    SELECT ir.build_uid FROM kb_ingest_runs ir
                    WHERE ir.doc_uid = :'doc_uid' AND ir.run_status = 'SUCCEEDED' AND ir.build_uid IS NOT NULL
                    ORDER BY ir.id DESC LIMIT 1
                )
            ) AS build_uid
    ) t;
    """
    resolved = _pg_query_json(project, build_sql, psql_vars={"doc_uid": doc_uid}) or {}
    build_uid = str(resolved.get("build_uid") or "")
    if not build_uid:
        return _evaluate_doc15_wmf_coverage(
            doc_uid=doc_uid,
            build_uid=None,
            dom_json={},
            asset_chunks=[],
            expected_wmf_count=6,
        )

    chunks_sql = """
    SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json)
    FROM (
        SELECT c.chunk_uid, c.chunk_index, c.page_start, c.heading_path, c.chunk_text
        FROM kb_chunk_evidences c
        WHERE c.doc_uid = :'doc_uid'
          AND c.build_uid = :'build_uid'
          AND c.chunk_text LIKE '%assets/img_%'
        ORDER BY c.chunk_index ASC
    ) t;
    """
    dom_json = _load_docpack_dom_json(project, build_uid)
    asset_chunks = _pg_query_json(project, chunks_sql, psql_vars={"doc_uid": doc_uid, "build_uid": build_uid}) or []
    return _evaluate_doc15_wmf_coverage(
        doc_uid=doc_uid,
        build_uid=build_uid,
        dom_json=dom_json,
        asset_chunks=asset_chunks if isinstance(asset_chunks, list) else [],
        expected_wmf_count=6,
    )


def _inspect_wmf_vlm_persistence(project: str, doc_uids: list[str]) -> dict[str, Any]:
    """Verify whether WMF/EMF figures produced non-empty VLM markdown in chunks & DOM."""
    build_sql = """
    SELECT COALESCE(row_to_json(t), '{}'::json)
    FROM (
        SELECT
            COALESCE(
                (SELECT ap.active_build_uid FROM kb_active_pointers ap WHERE ap.doc_uid = :'doc_uid' AND ap.is_deleted = 0 ORDER BY ap.id DESC LIMIT 1),
                (
                    SELECT ir.build_uid FROM kb_ingest_runs ir
                    WHERE ir.doc_uid = :'doc_uid' AND ir.run_status = 'SUCCEEDED' AND ir.build_uid IS NOT NULL
                    ORDER BY ir.id DESC LIMIT 1
                )
            ) AS build_uid
    ) t;
    """
    chunk_sql = """
    SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json)
    FROM (
        SELECT c.chunk_uid, c.page_start, c.heading_path, LEFT(c.chunk_text, 400) AS snippet, LENGTH(c.chunk_text) AS text_len
        FROM kb_chunk_evidences c
        WHERE c.doc_uid = :'doc_uid'
          AND c.build_uid = :'build_uid'
          AND (c.chunk_text LIKE '%![%' OR c.chunk_text LIKE '%图%' OR c.chunk_text LIKE '%矢量%' OR c.chunk_text LIKE '%简图%')
        ORDER BY c.chunk_index ASC
        LIMIT 20
    ) t;
    """
    dom_sql = """
    SELECT COALESCE(row_to_json(t), '{}'::json)
    FROM (
        SELECT dt.doc_version, dt.build_uid, dt.total_tokens, dt.warnings_json,
               (SELECT COUNT(*) FROM jsonb_array_elements(COALESCE(dt.tree_json->'nodes', '[]'::jsonb)) n) AS root_nodes
        FROM kb_doc_trees dt
        WHERE dt.doc_uid = :'doc_uid'
          AND dt.build_uid = :'build_uid'
        ORDER BY dt.id DESC
        LIMIT 1
    ) t;
    """
    checks: dict[str, Any] = {}
    for duid in doc_uids:
        resolved = _pg_query_json(project, build_sql, psql_vars={"doc_uid": duid}) or {}
        build_uid = str(resolved.get("build_uid") or "")
        if not build_uid:
            checks[duid] = {
                "active_doc_version": None,
                "active_build_uid": None,
                "remaining_metafile_warnings": 0,
                "figure_related_chunk_samples": 0,
                "degraded_placeholder_chunk_count": 0,
                "non_empty_non_placeholder_figure_chunks": 0,
                "sample_snippets": [],
            }
            continue
        chunks = _pg_query_json(project, chunk_sql, psql_vars={"doc_uid": duid, "build_uid": build_uid}) or []
        dom = _pg_query_json(project, dom_sql, psql_vars={"doc_uid": duid, "build_uid": build_uid}) or {}
        placeholder_chunks = [c for c in chunks if any(marker in str(c.get("snippet") or "") for marker in DEGRADED_PLACEHOLDER_MARKERS)]
        non_placeholder_figure_chunks = [c for c in chunks if c not in placeholder_chunks and int(c.get("text_len") or 0) >= 40]
        wmf_warnings = [w for w in (dom.get("warnings_json") or []) if isinstance(w, dict) and w.get("code") == "OFFICE_VECTOR_METAFILE"]
        checks[duid] = {
            "active_doc_version": dom.get("doc_version"),
            "active_build_uid": dom.get("build_uid"),
            "remaining_metafile_warnings": len(wmf_warnings),
            "figure_related_chunk_samples": len(chunks),
            "degraded_placeholder_chunk_count": len(placeholder_chunks),
            "non_empty_non_placeholder_figure_chunks": len(non_placeholder_figure_chunks),
            "sample_snippets": [
                {"page": c.get("page_start"), "len": c.get("text_len"), "snippet": str(c.get("snippet") or "")[:160]} for c in non_placeholder_figure_chunks[:3]
            ],
        }
    return checks


async def run_live9(ctx: EvalContext) -> dict[str, Any]:
    """Verify the 9 live uploaded documents: full 9-doc fresh verification when --force-live9, else targeted retry/reparse."""
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    before_snapshot = _inspect_live9_snapshot(ctx.compose_project, ctx.kb_id)
    by_doc = {item["doc_uid"]: item for item in before_snapshot}

    triggered_runs: list[dict[str, Any]] = []
    async with httpx.AsyncClient(trust_env=False, timeout=30.0) as client:
        if ctx.force_live9:
            # Trigger a fresh reparse (or retry if latest status is FAILED/CANCELLED) for ALL live documents in ctx.kb_id
            for idx, cur in enumerate(before_snapshot, start=1):
                duid = str(cur["doc_uid"])
                cur_status = str(cur.get("run_status") or "")
                prev_run_uid = cur.get("latest_run_uid")
                label = f"LIVE9-{idx:02d}"
                if cur_status in ("FAILED", "CANCELLED") and prev_run_uid:
                    resp = await client.post(
                        f"{ctx.api_base}/v1/admin/runs/{prev_run_uid}/retry",
                        headers=ctx.headers(ctx.kb_id, extra={"Idempotency-Key": f"pr32-live9-retry-{uuid.uuid4()}"}),
                        json={"reason": f"PR32 Stage 2 full-9 verification retry for {label}"},
                    )
                    body = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {"raw": resp.text[:300]}
                    data = body.get("data") or {}
                    new_run_uid = data.get("new_run_uid") or data.get("run_uid")
                    triggered_runs.append(
                        {
                            "action": "retry",
                            "label": label,
                            "doc_uid": duid,
                            "title": cur.get("title"),
                            "source_run_uid": prev_run_uid,
                            "http_status": resp.status_code,
                            "new_run_uid": new_run_uid,
                            "skipped": False,
                        },
                    )
                else:
                    resp = await client.post(
                        f"{ctx.api_base}/v1/documents/{duid}/reparse",
                        headers=ctx.headers(ctx.kb_id, extra={"Idempotency-Key": f"pr32-live9-reparse-{uuid.uuid4()}"}),
                    )
                    body = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {"raw": resp.text[:300]}
                    data = body.get("data") or {}
                    new_run_uid = data.get("run_uid")
                    triggered_runs.append(
                        {
                            "action": "reparse",
                            "label": label,
                            "doc_uid": duid,
                            "title": cur.get("title"),
                            "source_run_uid": prev_run_uid,
                            "http_status": resp.status_code,
                            "new_run_uid": new_run_uid,
                            "skipped": False,
                        },
                    )
        else:
            # 1. Retry RUN #9 and RUN #12
            for entry in LIVE9_RETRY_RUNS:
                cur = by_doc.get(entry["doc_uid"], {})
                if cur.get("run_status") == "SUCCEEDED":
                    triggered_runs.append(
                        {
                            "action": "retry",
                            "label": entry["label"],
                            "doc_uid": entry["doc_uid"],
                            "skipped": True,
                            "reason": f"Already SUCCEEDED (latest_run_uid={cur.get('latest_run_uid')})",
                        },
                    )
                    continue
                target_run_uid = cur.get("latest_run_uid") or entry["run_uid"]
                resp = await client.post(
                    f"{ctx.api_base}/v1/admin/runs/{target_run_uid}/retry",
                    headers=ctx.headers(ctx.kb_id, extra={"Idempotency-Key": f"pr32-live9-retry-{uuid.uuid4()}"}),
                    json={"reason": f"PR32 Stage 2 verification retry for {entry['label']}"},
                )
                body = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {"raw": resp.text[:300]}
                data = body.get("data") or {}
                new_run_uid = data.get("new_run_uid") or data.get("run_uid")
                triggered_runs.append(
                    {
                        "action": "retry",
                        "label": entry["label"],
                        "doc_uid": entry["doc_uid"],
                        "source_run_uid": target_run_uid,
                        "http_status": resp.status_code,
                        "new_run_uid": new_run_uid,
                        "skipped": False,
                    },
                )

            # 2. Reparse #13, #14, #15
            for entry in LIVE9_REPARSE_DOCS:
                resp = await client.post(
                    f"{ctx.api_base}/v1/documents/{entry['doc_uid']}/reparse",
                    headers=ctx.headers(ctx.kb_id, extra={"Idempotency-Key": f"pr32-live9-reparse-{uuid.uuid4()}"}),
                )
                body = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {"raw": resp.text[:300]}
                data = body.get("data") or {}
                new_run_uid = data.get("run_uid")
                triggered_runs.append(
                    {
                        "action": "reparse",
                        "label": entry["label"],
                        "doc_uid": entry["doc_uid"],
                        "http_status": resp.status_code,
                        "new_run_uid": new_run_uid,
                        "skipped": False,
                    },
                )

        poll_targets = [str(item["new_run_uid"]) for item in triggered_runs if item.get("new_run_uid")]
        poll_results = await _poll_runs(
            client,
            ctx,
            kb_id=ctx.kb_id,
            run_uids=poll_targets,
            timeout_seconds=ctx.timeout_seconds,
            poll_interval=1.0,
        )

    after_snapshot = _inspect_live9_snapshot(ctx.compose_project, ctx.kb_id)
    run_details = _fetch_run_details_pg(ctx.compose_project, poll_targets)
    wmf_check = _inspect_wmf_vlm_persistence(ctx.compose_project, [e["doc_uid"] for e in LIVE9_REPARSE_DOCS])
    doc15_wmf_coverage = _inspect_doc15_wmf_asset_coverage(ctx.compose_project, DOC15_UID)
    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)

    poll_target_set = set(poll_targets)
    fresh_failures: list[dict[str, Any]] = []
    for doc in after_snapshot:
        duid = str(doc.get("doc_uid") or "")
        before_doc = by_doc.get(duid) or {}
        reasons: list[str] = []
        after_run_uid = str(doc.get("run_uid") or "")
        before_run_uid = str(before_doc.get("latest_run_uid") or "")
        if not after_run_uid or after_run_uid == before_run_uid or after_run_uid not in poll_target_set:
            reasons.append("not_new_run_uid_in_this_invocation")
        if doc.get("run_status") != "SUCCEEDED":
            reasons.append(f"run_status={doc.get('run_status')}")
        if doc.get("outcome") != "NORMAL":
            reasons.append(f"outcome={doc.get('outcome')}")
        if int(doc.get("warnings_count") or 0) != 0:
            reasons.append(f"warnings_count={doc.get('warnings_count')}")
        if not doc.get("active_pointer_matches_latest_run"):
            reasons.append(
                f"active_pointer_mismatch(ap={doc.get('active_pointer_build_uid')}, run={doc.get('build_uid')})",
            )
        tag_metrics = doc.get("tagging_metrics") if isinstance(doc.get("tagging_metrics"), dict) else {}
        if not str(tag_metrics.get("model_name") or "").strip():
            reasons.append("missing_tagging_model_name")
        if reasons:
            fresh_failures.append({"doc_uid": duid, "title": doc.get("title"), "reasons": reasons})

    all_9_fresh_succeeded_normal = len(after_snapshot) == 9 and not fresh_failures

    return {
        "mode": "live9",
        "timestamp_utc": _utc_now_iso(),
        "force_live9": ctx.force_live9,
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "before_count": len(before_snapshot),
        "triggered": triggered_runs,
        "poll_results": poll_results,
        "triggered_run_details": run_details,
        "after_all_9_documents": after_snapshot,
        "wmf_vlm_persistence_check": wmf_check,
        "doc15_wmf_asset_coverage": doc15_wmf_coverage,
        "all_9_succeeded": len(after_snapshot) == 9 and all(d.get("run_status") == "SUCCEEDED" for d in after_snapshot),
        "all_9_fresh_succeeded_normal": all_9_fresh_succeeded_normal,
        "fresh_verification_failures": fresh_failures,
    }


async def run_e01(ctx: EvalContext) -> dict[str, Any]:
    """E01: Single Markdown baseline (end-to-end latency, stage breakdown, cgroup working-set)."""
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    workers = _find_service_containers(ctx.compose_project, "worker-p1") + _find_service_containers(ctx.compose_project, "worker-p2")
    sampler = BackgroundSampler(ctx.compose_project, workers, interval_seconds=0.3)
    async with httpx.AsyncClient(trust_env=False, timeout=30.0) as client:
        await _ensure_bench_kb(client, ctx)
        await sampler.start()
        try:
            content = _make_markdown_doc("E01-single-md", sections=6, paragraphs_per_section=3)
            sub = await _upload_markdown(
                client,
                ctx,
                kb_id=ctx.bench_kb_id,
                filename=f"e01_baseline_{uuid.uuid4().hex[:8]}.md",
                content=content,
                batch_uid=None,
            )
            ruid = str(sub["run_uid"])
            polled = await _poll_runs(client, ctx, kb_id=ctx.bench_kb_id, run_uids=[ruid], timeout_seconds=ctx.timeout_seconds)
            e2e_ms = (polled[ruid]["finished_at_monotonic"] - sub["submitted_at_monotonic"]) * 1000.0
        finally:
            telemetry = await sampler.stop()

    details = _fetch_run_details_pg(ctx.compose_project, [ruid]).get(ruid, {})
    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)
    return {
        "mode": "e01",
        "timestamp_utc": _utc_now_iso(),
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "run_uid": ruid,
        "doc_uid": sub["doc_uid"],
        "run_status": polled[ruid]["run_status"],
        "outcome": polled[ruid]["outcome"],
        "submit_ms": sub["submit_ms"],
        "end_to_end_ms": round(e2e_ms, 2),
        "stage_breakdown": details.get("operator_traces"),
        "chunk_count": details.get("chunk_count"),
        "telemetry": telemetry,
    }


async def run_e02(ctx: EvalContext) -> dict[str, Any]:
    """E02: Single large document baseline + cgroup working-set peak memory."""
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    targets = (
        _find_service_containers(ctx.compose_project, "worker-p2")
        + _find_service_containers(ctx.compose_project, "worker-p1")
        + _find_service_containers(ctx.compose_project, "api")
    )
    sampler = BackgroundSampler(ctx.compose_project, targets, interval_seconds=0.25)
    async with httpx.AsyncClient(trust_env=False, timeout=60.0) as client:
        await _ensure_bench_kb(client, ctx)
        content = _make_markdown_doc("E02-large-doc", sections=90, paragraphs_per_section=6)
        byte_size = len(content.encode("utf-8"))
        await sampler.start()
        try:
            sub = await _upload_markdown(
                client,
                ctx,
                kb_id=ctx.bench_kb_id,
                filename=f"e02_large_{uuid.uuid4().hex[:8]}.md",
                content=content,
                batch_uid=str(uuid.uuid4()),
            )
            ruid = str(sub["run_uid"])
            polled = await _poll_runs(client, ctx, kb_id=ctx.bench_kb_id, run_uids=[ruid], timeout_seconds=ctx.timeout_seconds)
            e2e_ms = (polled[ruid]["finished_at_monotonic"] - sub["submitted_at_monotonic"]) * 1000.0
        finally:
            telemetry = await sampler.stop()

    details = _fetch_run_details_pg(ctx.compose_project, [ruid]).get(ruid, {})
    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)
    return {
        "mode": "e02",
        "timestamp_utc": _utc_now_iso(),
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "run_uid": ruid,
        "doc_uid": sub["doc_uid"],
        "input_bytes": byte_size,
        "run_status": polled[ruid]["run_status"],
        "outcome": polled[ruid]["outcome"],
        "livelock_detected": bool(polled[ruid].get("livelock_detected")),
        "end_to_end_ms": round(e2e_ms, 2),
        "chunk_count": details.get("chunk_count"),
        "stage_breakdown": details.get("operator_traces"),
        "telemetry": telemetry,
    }


async def run_e03(ctx: EvalContext) -> dict[str, Any]:
    """E03: Concurrent multi-doc P2 drain + continuous Redis QoS ZSET & Celery queue sampling."""
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    workers = _find_service_containers(ctx.compose_project, "worker-p2")
    sampler = BackgroundSampler(ctx.compose_project, workers, interval_seconds=0.25)
    batch_uid = str(uuid.uuid4())
    async with httpx.AsyncClient(trust_env=False, timeout=60.0) as client:
        await _ensure_bench_kb(client, ctx)
        await sampler.start()
        t_start = time.perf_counter()
        try:
            coros = [
                _upload_markdown(
                    client,
                    ctx,
                    kb_id=ctx.bench_kb_id,
                    filename=f"e03_doc{i:02d}_{uuid.uuid4().hex[:6]}.md",
                    content=_make_markdown_doc(f"E03-{i:02d}", sections=16, paragraphs_per_section=3),
                    batch_uid=batch_uid,
                )
                for i in range(ctx.e03_docs)
            ]
            submissions = await asyncio.gather(*coros)
            run_uids = [str(s["run_uid"]) for s in submissions]
            polled = await _poll_runs(client, ctx, kb_id=ctx.bench_kb_id, run_uids=run_uids, timeout_seconds=ctx.timeout_seconds)
            wall_ms = (time.perf_counter() - t_start) * 1000.0
        finally:
            telemetry = await sampler.stop()

    details = _fetch_run_details_pg(ctx.compose_project, run_uids)
    latencies_ms = [(polled[str(s["run_uid"])]["finished_at_monotonic"] - s["submitted_at_monotonic"]) * 1000.0 for s in submissions]
    failures = [r for r in polled.values() if r["run_status"] != "SUCCEEDED"]
    retry_waits = sum(1 for r in polled.values() if "RETRY_WAIT" in (r.get("observed_statuses") or []))
    livelocks = sum(1 for r in polled.values() if r.get("livelock_detected"))
    total_crashes = sum(int(details.get(ruid, {}).get("crash_count") or 0) for ruid in run_uids)
    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)

    return {
        "mode": "e03",
        "timestamp_utc": _utc_now_iso(),
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "batch_uid": batch_uid,
        "doc_count": ctx.e03_docs,
        "wall_time_ms": round(wall_ms, 2),
        "succeeded_count": ctx.e03_docs - len(failures),
        "failed_count": len(failures),
        "observed_retry_wait_runs": retry_waits,
        "livelock_count": livelocks,
        "total_crash_count": total_crashes,
        "per_doc_latency": _latency_summary(latencies_ms),
        "telemetry": telemetry,
        "failures": failures,
    }


async def run_e04(ctx: EvalContext) -> dict[str, Any]:
    """E04: P1 fasttrack queue age while P2 bulk is actively draining."""
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    workers = _find_service_containers(ctx.compose_project, "worker-p1") + _find_service_containers(ctx.compose_project, "worker-p2")
    sampler = BackgroundSampler(ctx.compose_project, workers, interval_seconds=0.2)
    batch_uid = str(uuid.uuid4())
    async with httpx.AsyncClient(trust_env=False, timeout=60.0) as client:
        await _ensure_bench_kb(client, ctx)
        await sampler.start()
        try:
            p2_subs = await asyncio.gather(
                *[
                    _upload_markdown(
                        client,
                        ctx,
                        kb_id=ctx.bench_kb_id,
                        filename=f"e04_p2_{i:02d}_{uuid.uuid4().hex[:6]}.md",
                        content=_make_markdown_doc(f"E04-P2-{i:02d}", sections=20, paragraphs_per_section=4),
                        batch_uid=batch_uid,
                    )
                    for i in range(6)
                ],
            )
            # Allow P2 burst to enter Redis/worker execution
            await asyncio.sleep(1.5)
            p2_snapshot_at_p1_enqueue = await asyncio.to_thread(_sample_redis_qos_and_queues, ctx.compose_project)

            p1_sub = await _upload_markdown(
                client,
                ctx,
                kb_id=ctx.bench_kb_id,
                filename=f"e04_p1_fast_{uuid.uuid4().hex[:6]}.md",
                content=_make_markdown_doc("E04-P1-FAST", sections=3, paragraphs_per_section=2),
                batch_uid=None,
            )
            p1_ruid = str(p1_sub["run_uid"])
            p1_polled = await _poll_runs(
                client,
                ctx,
                kb_id=ctx.bench_kb_id,
                run_uids=[p1_ruid],
                timeout_seconds=ctx.timeout_seconds,
                poll_interval=0.2,
            )
            p1_res = p1_polled[p1_ruid]
            p1_queue_wait_ms = (
                round((p1_res["first_claimed_monotonic"] - p1_sub["submitted_at_monotonic"]) * 1000.0, 2)
                if p1_res.get("first_claimed_monotonic") is not None
                else None
            )
            p1_total_ms = round((p1_res["finished_at_monotonic"] - p1_sub["submitted_at_monotonic"]) * 1000.0, 2)

            p2_ruids = [str(s["run_uid"]) for s in p2_subs]
            p2_polled = await _poll_runs(client, ctx, kb_id=ctx.bench_kb_id, run_uids=p2_ruids, timeout_seconds=ctx.timeout_seconds)
        finally:
            telemetry = await sampler.stop()

    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)
    return {
        "mode": "e04",
        "timestamp_utc": _utc_now_iso(),
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "p1_run_uid": p1_ruid,
        "p1_run_status": p1_res["run_status"],
        "p1_queue_wait_ms": p1_queue_wait_ms,
        "p1_total_latency_ms": p1_total_ms,
        "p2_snapshot_at_p1_enqueue": p2_snapshot_at_p1_enqueue,
        "p2_succeeded": sum(1 for r in p2_polled.values() if r["run_status"] == "SUCCEEDED"),
        "p2_livelocks": sum(1 for r in p2_polled.values() if r.get("livelock_detected")),
        "p2_total": len(p2_ruids),
        "telemetry": telemetry,
    }


async def run_e05(ctx: EvalContext) -> dict[str, Any]:
    """E05: Online retrieval latency (>=60 concurrent requests) & evidence body quality during active P2 load."""
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    workers = _find_service_containers(ctx.compose_project, "worker-p2") + _find_service_containers(ctx.compose_project, "api")
    sampler = BackgroundSampler(ctx.compose_project, workers, interval_seconds=0.25)
    batch_uid = str(uuid.uuid4())
    req_count = max(60, ctx.e05_requests)
    sem = asyncio.Semaphore(max(1, ctx.e05_concurrency))

    latencies_ms: list[float] = []
    errors: list[dict[str, Any]] = []
    http_status_counts: dict[str, int] = {}
    valid_evidence_responses = 0
    quality_failure_count = 0
    quality_failure_samples: list[dict[str, Any]] = []
    degraded_response_count = 0
    degradation_reason_counts: dict[str, int] = {}
    evidence_counts: list[int] = []

    async def _one_retrieve(client: httpx.AsyncClient, idx: int) -> None:
        nonlocal valid_evidence_responses, quality_failure_count, degraded_response_count
        query = E05_QUERIES[idx % len(E05_QUERIES)]
        async with sem:
            t0 = time.perf_counter()
            try:
                resp = await client.post(
                    f"{ctx.api_base}/v1/retrieve",
                    headers=ctx.headers(ctx.kb_id),
                    json={"query": query, "top_k": 5},
                )
                dt_ms = (time.perf_counter() - t0) * 1000.0
                status_key = str(resp.status_code)
                http_status_counts[status_key] = http_status_counts.get(status_key, 0) + 1
                if resp.status_code == 200:
                    latencies_ms.append(dt_ms)
                    reasons: list[str] = []
                    try:
                        body = resp.json()
                    except ValueError:
                        body = {}
                        reasons.append("invalid_json_body")
                    data = body.get("data") if isinstance(body, dict) else None
                    if not isinstance(data, dict):
                        data = {}
                        reasons.append("missing_data_object")
                    evidences = data.get("evidences")
                    meta = data.get("_meta") if isinstance(data.get("_meta"), dict) else {}
                    citations = meta.get("citations") if isinstance(meta.get("citations"), list) else []
                    citation_by_ref = {str(c.get("ref_id")): c for c in citations if isinstance(c, dict) and c.get("ref_id")}

                    if bool(meta.get("degraded")):
                        degraded_response_count += 1
                        deg_reasons = meta.get("degradation_reasons")
                        if isinstance(deg_reasons, list) and deg_reasons:
                            for dr in deg_reasons:
                                key = str(dr)
                                degradation_reason_counts[key] = degradation_reason_counts.get(key, 0) + 1
                        else:
                            degradation_reason_counts["unspecified"] = degradation_reason_counts.get("unspecified", 0) + 1

                    if not isinstance(evidences, list) or len(evidences) == 0:
                        evidence_counts.append(0)
                        reasons.append("empty_evidences")
                    else:
                        evidence_counts.append(len(evidences))
                        for ev_idx, ev in enumerate(evidences):
                            if not isinstance(ev, dict):
                                reasons.append(f"evidence[{ev_idx}]_not_dict")
                                continue
                            ref_id = str(ev.get("ref_id") or "").strip()
                            cit = citation_by_ref.get(ref_id) if ref_id else None
                            doc_uid = str(ev.get("doc_uid") or "").strip()
                            chunk_uid = str(ev.get("chunk_uid") or "").strip()
                            build_uid = str(
                                ev.get("build_uid") or ev.get("active_build_uid") or (cit.get("build_uid") if isinstance(cit, dict) else "") or "",
                            ).strip()
                            if not doc_uid or not build_uid or not chunk_uid:
                                reasons.append(
                                    f"evidence[{ev_idx}]_missing_ids(doc={bool(doc_uid)},build={bool(build_uid)},chunk={bool(chunk_uid)})",
                                )
                            ev_lc = ev.get("lifecycle_status")
                            cit_lc = cit.get("lifecycle_status") if isinstance(cit, dict) else None
                            resolved_lc = ev_lc if ev_lc is not None else cit_lc
                            if not isinstance(cit, dict) or str(resolved_lc or "") != "ACTIVE":
                                reasons.append(
                                    f"evidence[{ev_idx}]_authoritative_lifecycle_invalid(has_cit={isinstance(cit, dict)},lc={resolved_lc})",
                                )

                    for cit_idx, cit in enumerate(citations):
                        if not isinstance(cit, dict):
                            reasons.append(f"citation[{cit_idx}]_not_dict")
                            continue
                        lc = str(cit.get("lifecycle_status") or "")
                        if lc != "ACTIVE":
                            reasons.append(f"citation[{cit_idx}]_lifecycle={lc}")

                    if reasons:
                        quality_failure_count += 1
                        if len(quality_failure_samples) < 5:
                            quality_failure_samples.append(
                                {
                                    "idx": idx,
                                    "query": query[:60],
                                    "evidence_count": len(evidences) if isinstance(evidences, list) else 0,
                                    "degraded": bool(meta.get("degraded")),
                                    "reasons": reasons[:8],
                                },
                            )
                    else:
                        valid_evidence_responses += 1
                else:
                    errors.append({"idx": idx, "status": resp.status_code, "detail": resp.text[:160]})
            except Exception as exc:  # noqa: BLE001
                exc_key = f"exception:{type(exc).__name__}"
                http_status_counts[exc_key] = http_status_counts.get(exc_key, 0) + 1
                errors.append({"idx": idx, "error": f"{type(exc).__name__}: {exc}"[:160]})

    async with httpx.AsyncClient(trust_env=False, timeout=30.0) as client:
        await _ensure_bench_kb(client, ctx)
        await sampler.start()
        try:
            p2_subs = await asyncio.gather(
                *[
                    _upload_markdown(
                        client,
                        ctx,
                        kb_id=ctx.bench_kb_id,
                        filename=f"e05_load_{i:02d}_{uuid.uuid4().hex[:6]}.md",
                        content=_make_markdown_doc(f"E05-LOAD-{i:02d}", sections=24, paragraphs_per_section=4),
                        batch_uid=batch_uid,
                    )
                    for i in range(6)
                ],
            )
            await asyncio.sleep(1.0)
            t_ret_start = time.perf_counter()
            await asyncio.gather(*[_one_retrieve(client, i) for i in range(req_count)])
            ret_wall_s = max(1e-6, time.perf_counter() - t_ret_start)

            p2_ruids = [str(s["run_uid"]) for s in p2_subs]
            p2_polled = await _poll_runs(client, ctx, kb_id=ctx.bench_kb_id, run_uids=p2_ruids, timeout_seconds=ctx.timeout_seconds)
        finally:
            telemetry = await sampler.stop()

    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)
    return {
        "mode": "e05",
        "timestamp_utc": _utc_now_iso(),
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "retrieval_kb_id": ctx.kb_id,
        "total_requests": req_count,
        "concurrency": ctx.e05_concurrency,
        "succeeded_requests": len(latencies_ms),
        "valid_evidence_responses": valid_evidence_responses,
        "quality_failure_count": quality_failure_count,
        "quality_failure_samples": quality_failure_samples,
        "degraded_response_count": degraded_response_count,
        "degradation_reason_counts": dict(sorted(degradation_reason_counts.items())),
        "min_evidence_count": min(evidence_counts) if evidence_counts else None,
        "error_count": len(errors),
        "error_rate": round(len(errors) / req_count, 4),
        "http_status_counts": dict(sorted(http_status_counts.items())),
        "throughput_rps": round(len(latencies_ms) / ret_wall_s, 2),
        "latency": _latency_summary(latencies_ms),
        "error_samples": errors[:5],
        "errors": errors,
        "p2_background_succeeded": sum(1 for r in p2_polled.values() if r["run_status"] == "SUCCEEDED"),
        "p2_background_livelocks": sum(1 for r in p2_polled.values() if r.get("livelock_detected")),
        "p2_background_total": len(p2_ruids),
        "telemetry": telemetry,
    }


def _probe_celery_queues(project: str) -> dict[str, Any]:
    """Run pr02_runtime.py probe-queues inside the api container and extract worker-p2@* hostnames."""
    api_containers = _find_service_containers(project, "api")
    if not api_containers:
        return {"ok": False, "error": "api container not found", "worker_p2_hostnames": []}
    proc = _run_cmd(
        ["docker", "exec", api_containers[0], "python", "scripts/pr02_runtime.py", "probe-queues"],
        timeout=30.0,
    )
    if proc.returncode != 0:
        return {
            "ok": False,
            "rc": proc.returncode,
            "stderr": proc.stderr.strip()[:300],
            "worker_p2_hostnames": [],
        }
    try:
        parsed = json.loads(proc.stdout.strip())
    except json.JSONDecodeError:
        return {"ok": False, "rc": proc.returncode, "stdout": proc.stdout.strip()[:300], "worker_p2_hostnames": []}
    active_by_worker = parsed.get("active_queues_by_worker") or {}
    p2_hosts = sorted(str(h) for h in active_by_worker if str(h).startswith("worker-p2@"))
    return {
        "ok": parsed.get("status") == "ok",
        "active_queues_by_worker": active_by_worker,
        "worker_p2_hostnames": p2_hosts,
    }


def _fetch_worker_claim_distribution_pg(project: str, run_uids: list[str]) -> dict[str, int]:
    """Query kb_audit_logs for actual claim_run actors across the given run_uids."""
    if not run_uids:
        return {}
    sql = """
    SELECT COALESCE(json_object_agg(actor, cnt), '{}'::json)
    FROM (
        SELECT actor, COUNT(*)::int AS cnt
        FROM kb_audit_logs
        WHERE resource_type = 'ingest_run'
          AND command IN ('claim_run', 'claim_ingest_run')
          AND resource_uid = ANY(string_to_array(:'run_uids_csv', ','))
        GROUP BY actor
    ) t;
    """
    res = _pg_query_json(project, sql, psql_vars={"run_uids_csv": ",".join(run_uids)})
    if isinstance(res, dict):
        return {str(k): int(v) for k, v in res.items()}
    return {}


def _scale_worker_p2(project: str, replicas: int) -> dict[str, Any]:
    cmd = [
        "docker",
        "compose",
        "-p",
        project,
    ]
    if Path(".env.compose.local").exists():
        cmd.extend(["--env-file", ".env.compose.local"])
    cmd.extend(["-f", "docker-compose.yml"])
    if Path("docker-compose.dev.yml").exists():
        cmd.extend(["-f", "docker-compose.dev.yml"])
    cmd.extend(
        [
            "up",
            "-d",
            "--no-recreate",
            "--no-deps",
            "--scale",
            f"worker-p2={replicas}",
            "worker-p2",
        ],
    )
    proc = _run_cmd(cmd, timeout=60.0)
    return {
        "replicas": replicas,
        "rc": proc.returncode,
        "stderr_tail": proc.stderr.strip()[-300:],
    }


async def run_e06(ctx: EvalContext) -> dict[str, Any]:
    """E06: Horizontal scaling of worker-p2 (verified 1 -> 2 -> restored initial replicas in finally)."""
    initial_p2 = _find_service_containers(ctx.compose_project, "worker-p2")
    initial_replicas = len(initial_p2)
    if initial_replicas != 1:
        raise RuntimeError(
            f"E06 requires a 1-replica worker-p2 baseline before 1->2->1 scaling, found {initial_replicas}: {initial_p2}",
        )
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    scale_up_res: dict[str, Any] = {}
    scale_down_res: dict[str, Any] = {}
    batch_uid = str(uuid.uuid4())
    p2_containers: list[str] = []
    ready_worker_p2_hostnames: list[str] = []
    run_uids: list[str] = []
    polled: dict[str, dict[str, Any]] = {}
    wall_ms = 0.0
    telemetry: dict[str, Any] = {}
    worker_owners: dict[str, int] = {}
    try:
        scale_up_res = await asyncio.to_thread(_scale_worker_p2, ctx.compose_project, 2)
        if int(scale_up_res.get("rc", 1)) != 0:
            raise RuntimeError(f"E06 scale_up to 2 replicas failed: {scale_up_res}")

        # Wait up to 20s for 2 worker-p2 containers to be running
        for _ in range(20):
            p2_containers = _find_service_containers(ctx.compose_project, "worker-p2")
            if len(p2_containers) >= 2:
                break
            await asyncio.sleep(1.0)

        # Poll pr02_runtime.py probe-queues (up to 30s) until >= 2 distinct worker-p2@* hostnames are registered
        ready_deadline = time.perf_counter() + 30.0
        while time.perf_counter() < ready_deadline:
            probe = await asyncio.to_thread(_probe_celery_queues, ctx.compose_project)
            ready_worker_p2_hostnames = list(probe.get("worker_p2_hostnames") or [])
            if len(ready_worker_p2_hostnames) >= 2:
                break
            await asyncio.sleep(2.0)

        sampler = BackgroundSampler(ctx.compose_project, p2_containers, interval_seconds=0.25)
        async with httpx.AsyncClient(trust_env=False, timeout=60.0) as client:
            await _ensure_bench_kb(client, ctx)
            await sampler.start()
            t0 = time.perf_counter()
            try:
                submissions = await asyncio.gather(
                    *[
                        _upload_markdown(
                            client,
                            ctx,
                            kb_id=ctx.bench_kb_id,
                            filename=f"e06_scale_{i:02d}_{uuid.uuid4().hex[:6]}.md",
                            content=_make_markdown_doc(f"E06-{i:02d}", sections=18, paragraphs_per_section=3),
                            batch_uid=batch_uid,
                        )
                        for i in range(max(8, ctx.e03_docs))
                    ],
                )
                run_uids = [str(s["run_uid"]) for s in submissions]
                polled = await _poll_runs(client, ctx, kb_id=ctx.bench_kb_id, run_uids=run_uids, timeout_seconds=ctx.timeout_seconds)
                wall_ms = (time.perf_counter() - t0) * 1000.0
            finally:
                telemetry = await sampler.stop()

        worker_owners = _fetch_worker_claim_distribution_pg(ctx.compose_project, run_uids)
    finally:
        scale_down_res = await asyncio.to_thread(_scale_worker_p2, ctx.compose_project, initial_replicas)

    worker_host_distribution: dict[str, int] = {}
    for actor, cnt in worker_owners.items():
        if actor.startswith("celery-worker-"):
            rest = actor[len("celery-worker-") :]
            host = rest.rsplit("-", 1)[0] if "-" in rest else actor
        else:
            host = actor
        worker_host_distribution[host] = worker_host_distribution.get(host, 0) + int(cnt)

    # Verify scale_down restored exact initial worker-p2 replica count and probe-queues OK
    remaining_p2: list[str] = []
    for _ in range(15):
        remaining_p2 = _find_service_containers(ctx.compose_project, "worker-p2")
        if len(remaining_p2) == initial_replicas:
            break
        await asyncio.sleep(1.0)
    post_scale_probe = await asyncio.to_thread(_probe_celery_queues, ctx.compose_project)

    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)
    return {
        "mode": "e06",
        "timestamp_utc": _utc_now_iso(),
        "initial_replica_count": initial_replicas,
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "scale_up": scale_up_res,
        "scale_down": scale_down_res,
        "scaled_worker_p2_containers": p2_containers,
        "ready_worker_p2_hostnames": ready_worker_p2_hostnames,
        "restored_worker_p2_containers": remaining_p2,
        "scale_down_verified": {
            "scale_down_rc_zero": int(scale_down_res.get("rc", 1)) == 0,
            "restored_initial_replica_count": len(remaining_p2) == initial_replicas,
            "exact_one_worker_p2_container": len(remaining_p2) == 1,
            "probe_queues_ok": bool(post_scale_probe.get("ok")),
            "post_scale_worker_p2_hostnames": list(post_scale_probe.get("worker_p2_hostnames") or []),
        },
        "doc_count": len(run_uids),
        "wall_time_ms": round(wall_ms, 2),
        "succeeded_count": sum(1 for r in polled.values() if r["run_status"] == "SUCCEEDED"),
        "livelock_count": sum(1 for r in polled.values() if r.get("livelock_detected")),
        "worker_owner_distribution": worker_owners,
        "worker_host_distribution": worker_host_distribution,
        "telemetry": telemetry,
    }


async def run_e07_e08(ctx: EvalContext) -> dict[str, Any]:
    """E07/E08: Controlled QoSDeferred -> RETRY_WAIT & VisionPageCache / element cache hit rate."""
    qos_prep = await asyncio.to_thread(
        _reset_and_snapshot_redis_qos,
        ctx.compose_project,
        cold_reset_qos_window=ctx.cold_reset_qos_window,
    )
    policy_sql = (
        "SELECT COALESCE(row_to_json(t), '{}'::json) FROM ("
        "SELECT day_bulk_quota, night_bulk_quota, pause_bulk, revision "
        "FROM kb_qos_policies WHERE is_deleted=0 ORDER BY id ASC LIMIT 1"
        ") t;"
    )
    orig_policy_rows = _pg_query_json(ctx.compose_project, policy_sql)
    orig_policy = orig_policy_rows if isinstance(orig_policy_rows, dict) else {}
    orig_day = int(orig_policy.get("day_bulk_quota", 16))
    orig_night = int(orig_policy.get("night_bulk_quota", 16))
    orig_pause = bool(orig_policy.get("pause_bulk", False))

    retry_wait_observed = False
    policy_restored = False
    defer_run_uid = ""
    warm_reparse_run_uid = ""

    async with httpx.AsyncClient(trust_env=False, timeout=60.0) as client:
        await _ensure_bench_kb(client, ctx)
        try:
            # Pause bulk channel briefly via official QoS policy API to trigger controlled QoSDeferred -> RETRY_WAIT
            pause_resp = await client.post(
                f"{ctx.api_base}/v1/admin/qos/policy",
                headers=ctx.headers(ctx.kb_id),
                json={"pause_bulk": True},
            )
            pause_http = pause_resp.status_code

            sub = await _upload_markdown(
                client,
                ctx,
                kb_id=ctx.bench_kb_id,
                filename=f"e07_defer_{uuid.uuid4().hex[:6]}.md",
                content=_make_markdown_doc("E07-DEFER", sections=10, paragraphs_per_section=3),
                batch_uid=str(uuid.uuid4()),
            )
            defer_run_uid = str(sub["run_uid"])

            # Observe RETRY_WAIT transition while bulk is paused (up to 15s)
            observed_states: list[str] = []
            for _ in range(30):
                r = await client.get(f"{ctx.api_base}/v1/runs/{defer_run_uid}", headers=ctx.headers(ctx.bench_kb_id))
                if r.status_code == 200:
                    st = str((r.json().get("data") or {}).get("run_status") or "")
                    if st and (not observed_states or observed_states[-1] != st):
                        observed_states.append(st)
                    if st == "RETRY_WAIT":
                        retry_wait_observed = True
                        break
                await asyncio.sleep(0.5)
        finally:
            restore_resp = await client.post(
                f"{ctx.api_base}/v1/admin/qos/policy",
                headers=ctx.headers(ctx.kb_id),
                json={
                    "day_bulk_quota": orig_day,
                    "night_bulk_quota": orig_night,
                    "pause_bulk": orig_pause,
                },
            )
            policy_restored = restore_resp.status_code == 200

        defer_polled = await _poll_runs(
            client,
            ctx,
            kb_id=ctx.bench_kb_id,
            run_uids=[defer_run_uid],
            timeout_seconds=ctx.timeout_seconds,
        )

        # E08: Warm cache hit rate check via reparse on DOC #15 (which has 40+ embedded visual elements)
        doc15_uid = LIVE9_REPARSE_DOCS[2]["doc_uid"]
        reparse_resp = await client.post(
            f"{ctx.api_base}/v1/documents/{doc15_uid}/reparse",
            headers=ctx.headers(ctx.kb_id, extra={"Idempotency-Key": f"pr32-e08-warm-{uuid.uuid4()}"}),
        )
        warm_reparse_run_uid = str(((reparse_resp.json().get("data") or {}).get("run_uid")) or "")
        warm_polled = (
            await _poll_runs(
                client,
                ctx,
                kb_id=ctx.kb_id,
                run_uids=[warm_reparse_run_uid],
                timeout_seconds=ctx.timeout_seconds,
            )
            if warm_reparse_run_uid
            else {}
        )

    pg_details = _fetch_run_details_pg(ctx.compose_project, [r for r in (defer_run_uid, warm_reparse_run_uid) if r])
    warm_vm = (pg_details.get(warm_reparse_run_uid) or {}).get("vision_metrics") or {}
    elem_resolved = int(warm_vm.get("element_resolved_total") or 0)
    elem_hits = int(warm_vm.get("element_cache_hits") or 0)
    page_resolved = int(warm_vm.get("resolved_pages") or 0)
    page_hits = int(warm_vm.get("cache_hits") or 0)

    qos_after = await asyncio.to_thread(_snapshot_redis_qos_keys, ctx.compose_project)
    return {
        "mode": "e07_e08",
        "timestamp_utc": _utc_now_iso(),
        "qos_before": qos_prep["qos_before"],
        "cold_window_reset_applied": qos_prep["cold_window_reset_applied"],
        "deleted_transient_keys": qos_prep["deleted_transient_keys"],
        "qos_after": qos_after,
        "trigger_method": "Controlled pause_bulk=True via POST /v1/admin/qos/policy (restored in finally) + warm reparse of DOC #15",
        "original_policy": {"day_bulk_quota": orig_day, "night_bulk_quota": orig_night, "pause_bulk": orig_pause},
        "policy_pause_http": pause_http,
        "policy_restored": policy_restored,
        "e07_deferral": {
            "run_uid": defer_run_uid,
            "retry_wait_observed": retry_wait_observed,
            "observed_states": observed_states,
            "final_status": defer_polled[defer_run_uid]["run_status"],
            "pg_detail": pg_details.get(defer_run_uid),
        },
        "e08_vision_cache": {
            "doc_uid": doc15_uid,
            "run_uid": warm_reparse_run_uid,
            "final_status": warm_polled.get(warm_reparse_run_uid, {}).get("run_status"),
            "vision_metrics": warm_vm,
            "element_cache_hit_rate": round(elem_hits / elem_resolved, 4) if elem_resolved > 0 else None,
            "page_cache_hit_rate": round(page_hits / page_resolved, 4) if page_resolved > 0 else None,
            "operator_traces": (pg_details.get(warm_reparse_run_uid) or {}).get("operator_traces"),
        },
    }


def _recreate_app_services_with_override(project: str, override_file: Path | None) -> dict[str, Any]:
    """Recreate ONLY api, worker-p1, worker-p2 in the target compose project."""
    cmd = [
        "docker",
        "compose",
        "--env-file",
        str(ENV_COMPOSE_LOCAL),
        "-p",
        project,
        "-f",
        "docker-compose.yml",
        "-f",
        "docker-compose.dev.yml",
    ]
    if override_file is not None:
        cmd.extend(["-f", str(override_file)])
    cmd.extend(["up", "-d", "--no-deps", "--force-recreate", "api", "worker-p1", "worker-p2"])
    proc = _run_cmd(cmd, timeout=90.0)
    return {"rc": proc.returncode, "stderr_tail": proc.stderr.strip()[-300:]}


async def _wait_api_healthy(ctx: EvalContext, *, timeout_seconds: float = 45.0) -> bool:
    deadline = time.perf_counter() + timeout_seconds
    async with httpx.AsyncClient(trust_env=False, timeout=5.0) as client:
        while time.perf_counter() < deadline:
            try:
                r = await client.get(f"{ctx.api_base}/v1/health/live")
                if r.status_code == 200:
                    return True
            except Exception:  # noqa: BLE001, S110
                pass
            await asyncio.sleep(1.0)
    return False


def _read_worker_p2_qos_pools(project: str) -> dict[str, Any]:
    p2_containers = _find_service_containers(project, "worker-p2")
    if not p2_containers:
        return {"error": "worker-p2 container not found"}
    pool_py = "import json; from app.core.config import BaseConfig; c = BaseConfig(); print(json.dumps({'pool': c.QOS_MODEL_POOL, 'pools': c.QOS_MODEL_POOLS}))"
    proc = _run_cmd(["docker", "exec", p2_containers[0], "python", "-c", pool_py], timeout=15.0)
    if proc.returncode == 0 and proc.stdout.strip():
        return json.loads(proc.stdout.strip())
    return {"error": proc.stderr.strip()[:200]}


async def run_e09(ctx: EvalContext) -> dict[str, Any]:
    """E09: Hardware-verified QOS_MODEL_POOLS isolated multi-doc comparison vs E03 (restores default in finally)."""
    gpustack = await asyncio.to_thread(_probe_gpustack_topology)
    if not ctx.e09_allow_restart:
        return {
            "mode": "e09",
            "timestamp_utc": _utc_now_iso(),
            "status": "SKIPPED_RESTART_NOT_ALLOWED",
            "reason": "Pass --e09-allow-restart to explicitly authorize api/worker-p1/worker-p2 container recreation.",
            "gpustack_topology": gpustack,
        }

    if not gpustack.get("observable") or not gpustack.get("physical_gpu_independence"):
        return {
            "mode": "e09",
            "timestamp_utc": _utc_now_iso(),
            "status": "UNVERIFIED",
            "reason": gpustack.get("reason") or "Physical GPU independence is not observable/verified from GPUStack.",
            "gpustack_topology": gpustack,
        }

    before_worker_p2_containers = _find_service_containers(ctx.compose_project, "worker-p2")
    before_worker_p2_count = len(before_worker_p2_containers)
    before_worker_p2_pools = await asyncio.to_thread(_read_worker_p2_qos_pools, ctx.compose_project)

    override_yaml = (
        "services:\n"
        "  api:\n"
        "    environment:\n"
        f"      QOS_MODEL_POOLS: '{E09_ISOLATED_POOLS_JSON}'\n"
        "  worker-p1:\n"
        "    environment:\n"
        f"      QOS_MODEL_POOLS: '{E09_ISOLATED_POOLS_JSON}'\n"
        "  worker-p2:\n"
        "    environment:\n"
        f"      QOS_MODEL_POOLS: '{E09_ISOLATED_POOLS_JSON}'\n"
    )

    apply_res: dict[str, Any] = {}
    restore_res: dict[str, Any] = {}
    active_pools: dict[str, Any] = {}
    restored_pools: dict[str, Any] = {}
    restored_worker_p2_containers: list[str] = []
    e03_like_result: dict[str, Any] = {}

    with tempfile.TemporaryDirectory(prefix="pr32_e09_") as tmpdir:
        override_path = Path(tmpdir) / "e09_qos_pools_override.yml"
        override_path.write_text(override_yaml, encoding="utf-8")
        try:
            apply_res = await asyncio.to_thread(_recreate_app_services_with_override, ctx.compose_project, override_path)
            api_ready = await _wait_api_healthy(ctx)
            await asyncio.sleep(3.0)
            active_pools = await asyncio.to_thread(_read_worker_p2_qos_pools, ctx.compose_project)
            if not api_ready:
                raise RuntimeError("API did not become healthy after applying E09 QOS_MODEL_POOLS override")
            # Run the EXACT SAME multi-doc P2 batch workload as E03
            e03_like_result = await run_e03(ctx)
        finally:
            restore_res = await asyncio.to_thread(_recreate_app_services_with_override, ctx.compose_project, None)
            await _wait_api_healthy(ctx)
            await asyncio.sleep(2.0)
            restored_worker_p2_containers = _find_service_containers(ctx.compose_project, "worker-p2")
            restored_pools = await asyncio.to_thread(_read_worker_p2_qos_pools, ctx.compose_project)

    restored_worker_p2_count = len(restored_worker_p2_containers)
    restored_matches_before = (
        restore_res.get("rc") == 0
        and restored_worker_p2_count == before_worker_p2_count
        and restored_pools == before_worker_p2_pools
        and "error" not in restored_pools
    )

    return {
        "mode": "e09",
        "timestamp_utc": _utc_now_iso(),
        "status": "MEASURED_ISOLATED_POOLS",
        "gpustack_topology": gpustack,
        "configured_pools": E09_ISOLATED_POOLS,
        "before_worker_p2_count": before_worker_p2_count,
        "before_worker_p2_pools": before_worker_p2_pools,
        "apply_recreate": apply_res,
        "verified_worker_p2_pools": active_pools,
        "restore_recreate": restore_res,
        "restored_worker_p2_count": restored_worker_p2_count,
        "restored_worker_p2_pools": restored_pools,
        "restored_matches_before": restored_matches_before,
        "workload_result": e03_like_result,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="PR32 Stage 2 controlled evaluation & live verification harness.",
    )
    parser.add_argument(
        "--mode",
        required=True,
        choices=("precheck", "live9", "e01", "e02", "e03", "e04", "e05", "e06", "e07_e08", "e09", "all"),
        help="Evaluation mode to run.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to write full structured JSON output.",
    )
    parser.add_argument("--api-base", default="http://127.0.0.1:28080", help="RAG-Pro API base URL.")
    parser.add_argument("--compose-project", default="ragpro_pr25", help="Docker Compose project name.")
    parser.add_argument("--tenant-id", default="default-tenant", help="Target tenant ID.")
    parser.add_argument("--kb-id", default="default-kb", help="Live KB ID containing the 9 uploaded documents.")
    parser.add_argument("--bench-kb-id", default="bench-pr32-eval", help="Isolated KB ID for synthetic benchmark documents.")
    parser.add_argument("--timeout-seconds", type=float, default=600.0, help="Per-stage polling timeout in seconds.")
    parser.add_argument("--e03-docs", type=int, default=8, help="Concurrent document count for E03/E06.")
    parser.add_argument("--e05-requests", type=int, default=80, help="Concurrent retrieval request count for E05 (>=60).")
    parser.add_argument("--e05-concurrency", type=int, default=16, help="Max in-flight retrieval concurrency for E05.")
    parser.add_argument("--force-live9", action="store_true", help="Force fresh reparse/retry of all 9 live documents.")
    parser.add_argument(
        "--e09-allow-restart",
        action="store_true",
        help="Explicit opt-in flag authorizing api/worker-p1/worker-p2 container recreation in E09.",
    )
    parser.add_argument(
        "--cold-reset-qos-window",
        action="store_true",
        default=False,
        help="Explicit opt-in to delete ONLY ':window' keys in Redis QoS before a cold-start run (preserves cooldown/backoff/throttle_lock).",
    )
    return parser


async def _dispatch(mode: str, ctx: EvalContext) -> dict[str, Any]:
    handlers = {
        "precheck": run_precheck,
        "live9": run_live9,
        "e01": run_e01,
        "e02": run_e02,
        "e03": run_e03,
        "e04": run_e04,
        "e05": run_e05,
        "e06": run_e06,
        "e07_e08": run_e07_e08,
        "e09": run_e09,
    }
    if mode != "all":
        return await handlers[mode](ctx)

    combined: dict[str, Any] = {"mode": "all", "started_at_utc": _utc_now_iso(), "results": {}}
    for key in ("precheck", "live9", "e01", "e02", "e03", "e04", "e05", "e06", "e07_e08", "e09"):
        combined["results"][key] = await handlers[key](ctx)
    combined["finished_at_utc"] = _utc_now_iso()
    return combined


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint."""
    args = _build_parser().parse_args(argv)
    ctx = EvalContext(
        api_base=str(args.api_base).rstrip("/"),
        compose_project=str(args.compose_project),
        tenant_id=str(args.tenant_id),
        kb_id=str(args.kb_id),
        bench_kb_id=str(args.bench_kb_id),
        timeout_seconds=float(args.timeout_seconds),
        e03_docs=max(1, int(args.e03_docs)),
        e05_requests=max(60, int(args.e05_requests)),
        e05_concurrency=max(1, int(args.e05_concurrency)),
        force_live9=bool(args.force_live9),
        e09_allow_restart=bool(args.e09_allow_restart),
        cold_reset_qos_window=bool(args.cold_reset_qos_window),
    )
    payload = asyncio.run(_dispatch(str(args.mode), ctx))
    payload["code25_tree_sha256"] = _compute_code25_tree_sha256()
    rendered = json.dumps(payload, ensure_ascii=False, indent=2)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    sys.stdout.write(rendered + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
