"""PR37 unit tests: benchmark production parity, fingerprinted cache, 5-bucket rerank telemetry, and 6-category OCR attribution."""

from __future__ import annotations

import ast
import asyncio
import io
import json
import math
import urllib.error
from collections.abc import Callable, Collection
from pathlib import Path
from typing import Any

import numpy as np
import pytest
from PIL import Image, ImageDraw

from app.core.custom_exception import QoSDeferred
from app.core.enums import BBoxPrecision, VisionProviderKind
from app.integrations.model_gateway import (
    ModelGatewayHTTPError,
    ModelGatewayQoSRejectedError,
    ModelGatewayTimeoutError,
)
from app.integrations.vision_spi import VisionBlock, VisionPageResult
from scripts.benchmarks.colab_flagship import ocr_error_attribution as attr_mod
from scripts.benchmarks.colab_flagship import run_loom_vlm_ablation as vlm_mod
from scripts.benchmarks.colab_flagship import run_ocr_vision_3way as ocr_mod
from scripts.benchmarks.colab_flagship import run_retrieval_3way as ret_mod

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FORBIDDEN_DATASET_TOKENS: tuple[str, ...] = (
    "omnidocbench",
    "omnidoc",
    "real5",
    "vidore",
    "tatdqa",
    "multihoprag",
    "multihop",
    "lecard",
    "duretrieval",
    "cmedqa",
    "ragbench",
    "pubtabnet",
    "fintabnet",
    "bright",
)


def _make_skewed_text_png(angle_deg: float) -> bytes:
    """Synthesize a crisp white page with black horizontal text-like lines rotated by ``angle_deg``."""
    canvas = Image.new("RGB", (600, 800), "white")
    draw = ImageDraw.Draw(canvas)
    for row in range(100, 700, 32):
        for seg_x in range(70, 510, 44):
            draw.rectangle([seg_x, row, seg_x + 30, row + 7], fill="black")
    rotated = canvas.rotate(angle_deg, resample=Image.Resampling.BICUBIC, expand=True, fillcolor="white")
    buf = io.BytesIO()
    rotated.save(buf, format="PNG")
    return buf.getvalue()


def _make_red_seal_png() -> bytes:
    """Synthesize a straight white page with dark text lines and a prominent red circular stamp."""
    canvas = Image.new("RGB", (600, 800), "white")
    draw = ImageDraw.Draw(canvas)
    for row in range(100, 500, 36):
        draw.rectangle([80, row, 520, row + 6], fill="black")
    draw.ellipse([360, 520, 500, 660], outline=(220, 20, 20), width=10)
    draw.ellipse([395, 555, 465, 625], fill=(215, 25, 25))
    buf = io.BytesIO()
    canvas.save(buf, format="PNG")
    return buf.getvalue()


# ---------- PR37-AC01: Fingerprinted Embedding Cache, PR35 Windowing, 5-Bucket Rerank Telemetry ----------


def test_embedding_cache_fingerprint_changes_on_all_contract_fields(tmp_path: Path) -> None:
    """PR37-AC01: Changing any corpus text, model, dim, instruction, or normalize invalidates cache."""
    base_kwargs: dict[str, Any] = {
        "corpus_texts": ["alpha document", "beta document"],
        "model_name": "BAAI/bge-m3",
        "dimensions": 8,
        "query_instruction": "",
        "normalize": True,
    }
    fp_base = ret_mod.compute_embedding_cache_fingerprint(**base_kwargs)
    assert len(fp_base) == 64
    assert fp_base == ret_mod.compute_embedding_cache_fingerprint(**base_kwargs)

    mutations = [
        {**base_kwargs, "corpus_texts": ["alpha document", "beta document edited"]},
        {**base_kwargs, "corpus_texts": ["beta document", "alpha document"]},
        {**base_kwargs, "model_name": "BAAI/bge-large-zh-v1.5"},
        {**base_kwargs, "dimensions": 16},
        {**base_kwargs, "query_instruction": "Represent this sentence: "},
        {**base_kwargs, "normalize": False},
    ]
    for mutated in mutations:
        assert ret_mod.compute_embedding_cache_fingerprint(**mutated) != fp_base

    calls: list[list[str]] = []

    def _fake_embed(texts: Any) -> np.ndarray:
        batch = list(texts)
        calls.append(batch)
        return np.arange(len(batch) * 8, dtype=np.float32).reshape(len(batch), 8)

    c1, q1, fp1, hit1 = ret_mod.load_or_build_embedding_cache(
        cache_dir=tmp_path,
        name="suite_alpha",
        corpus_texts=base_kwargs["corpus_texts"],
        query_texts=["query one"],
        model_name="BAAI/bge-m3",
        dimensions=8,
        query_instruction="",
        normalize=True,
        embed_fn=_fake_embed,
    )
    assert hit1 is False
    assert fp1 == fp_base
    assert len(calls) == 2
    expected_file = ret_mod.embedding_cache_path(tmp_path, "suite_alpha", fp1)
    assert fp1[:16] in expected_file.name
    assert expected_file.exists()
    with np.load(expected_file, allow_pickle=False) as z:
        assert str(z["fingerprint"].item()) == fp1

    # Second identical call hits cache with zero embed_fn invocations
    c2, q2, fp2, hit2 = ret_mod.load_or_build_embedding_cache(
        cache_dir=tmp_path,
        name="suite_alpha",
        corpus_texts=base_kwargs["corpus_texts"],
        query_texts=["query one"],
        model_name="BAAI/bge-m3",
        dimensions=8,
        query_instruction="",
        normalize=True,
        embed_fn=_fake_embed,
    )
    assert hit2 is True
    assert fp2 == fp1
    assert np.array_equal(c1, c2)
    assert np.array_equal(q1, q2)
    assert len(calls) == 2

    # Tampering stored fingerprint inside the .npz forces rejection & rebuild
    np.savez(expected_file, c=c1, q=q1, fingerprint=np.asarray("0" * 64), query_fingerprint=np.asarray("0" * 64))
    _, _, _, hit_tampered = ret_mod.load_or_build_embedding_cache(
        cache_dir=tmp_path,
        name="suite_alpha",
        corpus_texts=base_kwargs["corpus_texts"],
        query_texts=["query one"],
        model_name="BAAI/bge-m3",
        dimensions=8,
        query_instruction="",
        normalize=True,
        embed_fn=_fake_embed,
    )
    assert hit_tampered is False
    assert len(calls) == 4

    # Missing fingerprint field (legacy un-fingerprinted .npz) or bad shape forces rebuild
    np.savez(expected_file, c=np.zeros((1, 8), dtype=np.float32), q=q1)
    _, _, _, hit_legacy = ret_mod.load_or_build_embedding_cache(
        cache_dir=tmp_path,
        name="suite_alpha",
        corpus_texts=base_kwargs["corpus_texts"],
        query_texts=["query one"],
        model_name="BAAI/bge-m3",
        dimensions=8,
        query_instruction="",
        normalize=True,
        embed_fn=_fake_embed,
    )
    assert hit_legacy is False
    assert len(calls) == 6


def test_query_anchored_rerank_window_preserves_tail_identifier_and_token_budget() -> None:
    """PR37-AC01: Query-anchored windowing captures tail identifiers under W_pair without mutating inputs."""
    filler = "General administrative background paragraph explaining standard operating records. " * 45
    assert len(filler) > 2500
    long_body = f"{filler}\nClause 9.4 under GB/T-2026-9918 mandates 180-day archival retention for signed ledgers."
    distractor_body = "General administrative background paragraph explaining standard operating records. " * 40
    original_query = "What retention period is mandated by GB/T-2026-9918? " + ("background context " * 80)

    cands = [
        ret_mod.RerankInput(body=long_body, doc_title="Compliance Manual", heading_path="Section 9 > Archival"),
        ret_mod.RerankInput(body=distractor_body, doc_title="Other Manual", heading_path="Section 1"),
    ]
    q_rerank, windows = ret_mod.build_rerank_window_inputs(
        original_query,
        cands,
        max_pair_tokens=512,
        max_query_tokens=128,
    )
    assert ret_mod.estimate_rerank_tokens(q_rerank) <= 128
    assert len(original_query) > len(q_rerank)
    assert cands[0].body == long_body

    w0, w1 = windows
    assert "Compliance Manual" in w0.text
    assert "GB/T-2026-9918" in w0.text
    assert "180-day" in w0.text
    assert w0.window_start > 1000
    assert ret_mod.estimate_rerank_tokens(q_rerank) + w0.total_doc_tokens + ret_mod.RERANK_SPECIAL_TOKENS <= 512

    # Unmatched query falls back deterministically to prefix [0, window_end)
    _, fallback_wins = ret_mod.build_rerank_window_inputs(
        "completely unmatched xyz_token_999",
        [cands[1]],
        max_pair_tokens=512,
        max_query_tokens=128,
    )
    assert fallback_wins[0].window_start == 0
    assert fallback_wins[0].text.startswith("Other Manual Section 1\nGeneral administrative")
    assert ret_mod.estimate_rerank_tokens("completely unmatched xyz_token_999") + fallback_wins[0].total_doc_tokens + ret_mod.RERANK_SPECIAL_TOKENS <= 512
    assert w1.total_doc_tokens > 0

    # Right-side answer retention (P1-1): bilateral expansion must preserve value immediately following query anchor
    zh_filler = "本规程适用于企业信息系统常规巡检与运维管理流程说明。" * 35
    zh_body = f"{zh_filler}\n第五条 备份日志保存期限：不少于 180 天，关键审计日志须异地加密归档。"
    q_zh, wins_zh = ret_mod.build_rerank_window_inputs(
        "备份日志保存期限",
        [ret_mod.RerankInput(body=zh_body, doc_title="运维安全规范", heading_path="第二章 日志管理")],
        max_pair_tokens=256,
        max_query_tokens=64,
    )
    assert "备份日志保存期限" in wins_zh[0].text
    assert "180" in wins_zh[0].text
    assert ret_mod.estimate_rerank_tokens(q_zh) + wins_zh[0].total_doc_tokens + ret_mod.RERANK_SPECIAL_TOKENS <= 256


def test_rerank_protocol_bijection_and_five_bucket_accounting() -> None:
    """PR37-AC01: Full top_n=len(window) bijection check and exact 5-bucket error separation."""
    counters = ret_mod.make_rerank_status_counters()
    seen_payloads: list[dict[str, Any]] = []

    # 1) Valid response (out-of-order results forming exact bijection {0, 1, 2})
    def _ok_transport(_m: str, _u: str, payload: dict[str, Any], _t: float) -> dict[str, Any]:
        seen_payloads.append(payload)
        return {
            "results": [
                {"index": 2, "relevance_score": 0.91},
                {"index": 0, "relevance_score": 0.42},
                {"index": 1, "relevance_score": 0.77},
            ],
            "truncated_count": 1,
        }

    scores, _, trunc, status = ret_mod.execute_rerank_with_accounting(
        query="q",
        docs=["d0", "d1", "d2"],
        counters=counters,
        transport=_ok_transport,
    )
    assert status == "rerank_ok"
    assert scores == [0.42, 0.77, 0.91]
    assert trunc == 1
    assert seen_payloads[0]["top_n"] == 3

    # 2) Timeout
    def _timeout_transport(_m: str, _u: str, _p: Any, _t: float) -> Any:
        raise TimeoutError("timed out")

    sc_to, _, _, st_to = ret_mod.execute_rerank_with_accounting(query="q", docs=["d0", "d1"], counters=counters, transport=_timeout_transport)
    assert sc_to is None
    assert st_to == "rerank_timeout"

    # 3) HTTP 500
    def _http_transport(_m: str, url: str, _p: Any, _t: float) -> Any:
        raise urllib.error.HTTPError(url, 500, "Internal Server Error", hdrs=None, fp=None)  # type: ignore[arg-type]

    sc_http, _, _, st_http = ret_mod.execute_rerank_with_accounting(query="q", docs=["d0", "d1"], counters=counters, transport=_http_transport)
    assert sc_http is None
    assert st_http == "rerank_http_error"

    # 4) Protocol violations: missing index, duplicate index, out-of-range index, NaN, Inf, bool, malformed JSON
    bad_responses: list[Any] = [
        {"results": [{"index": 0, "relevance_score": 0.9}]},
        {"results": [{"index": 0, "relevance_score": 0.9}, {"index": 0, "relevance_score": 0.8}]},
        {"results": [{"index": 0, "relevance_score": 0.9}, {"index": 2, "relevance_score": 0.8}]},
        {"results": [{"index": 0, "relevance_score": math.nan}, {"index": 1, "relevance_score": 0.8}]},
        {"results": [{"index": 0, "relevance_score": math.inf}, {"index": 1, "relevance_score": 0.8}]},
        {"results": [{"index": 0, "relevance_score": True}, {"index": 1, "relevance_score": 0.8}]},
    ]

    def _make_static_transport(resp: Any) -> Callable[[str, str, Any, float], Any]:
        def _transport(_m: str, _u: str, _p: Any, _t: float) -> Any:
            return resp

        return _transport

    for bad in bad_responses:
        sc_p, _, _, st_p = ret_mod.execute_rerank_with_accounting(
            query="q",
            docs=["d0", "d1"],
            counters=counters,
            transport=_make_static_transport(bad),
        )
        assert sc_p is None
        assert st_p == "rerank_protocol_error"

    def _bad_json_transport(_m: str, _u: str, _p: Any, _t: float) -> Any:
        raise json.JSONDecodeError("Expecting value", "{bad", 1)

    sc_j, _, _, st_j = ret_mod.execute_rerank_with_accounting(query="q", docs=["d0"], counters=counters, transport=_bad_json_transport)
    assert sc_j is None
    assert st_j == "rerank_protocol_error"

    # 5) Capacity skip executes ZERO remote transport calls
    transport_called = False

    def _should_not_run(_m: str, _u: str, _p: Any, _t: float) -> Any:
        nonlocal transport_called
        transport_called = True
        return {}

    sc_cap, _, _, st_cap = ret_mod.execute_rerank_with_accounting(
        query="q",
        docs=["d0", "d1"],
        counters=counters,
        remaining_budget_ms=100.0,
        estimated_ms=250.0,
        transport=_should_not_run,
    )
    assert sc_cap is None
    assert st_cap == "rerank_capacity_skipped"
    assert transport_called is False

    assert counters == {
        "rerank_ok": 1,
        "rerank_timeout": 1,
        "rerank_http_error": 1,
        "rerank_protocol_error": len(bad_responses) + 1,
        "rerank_capacity_skipped": 1,
    }

    # Wrapped production ModelGateway exceptions map cleanly via __cause__
    def _wrap(cause: BaseException) -> RuntimeError:
        try:
            raise RuntimeError("rerank_gateway_failed") from cause
        except RuntimeError as err:
            return err

    assert ret_mod.classify_rerank_exception(_wrap(ModelGatewayTimeoutError("t"))) == "rerank_timeout"
    assert ret_mod.classify_rerank_exception(_wrap(ModelGatewayHTTPError(503, "bad"))) == "rerank_http_error"
    assert ret_mod.classify_rerank_exception(_wrap(ModelGatewayQoSRejectedError("busy"))) == "rerank_capacity_skipped"
    assert ret_mod.classify_rerank_exception(_wrap(QoSDeferred("deferred"))) == "rerank_capacity_skipped"


# ---------- PR37-AC02: Production Skew/Red-Seal Probes & Strict Completion Gate ----------


def test_ocr_production_probes_forward_real_deskew_and_red_seal_flags(tmp_path: Path) -> None:
    """PR37-AC02: Skewed and red-seal synthetic pages pass real needs_deskew/has_red_seal flags to SPI."""
    skewed_png = _make_skewed_text_png(4.5)
    seal_png = _make_red_seal_png()

    skew_angle, needs_deskew, has_seal = ocr_mod.probe_page_image_signals(skewed_png)
    assert abs(skew_angle) >= 2.0
    assert needs_deskew is True
    assert has_seal is False

    s_angle, s_deskew, s_seal = ocr_mod.probe_page_image_signals(seal_png)
    assert abs(s_angle) < 0.8
    assert s_deskew is False
    assert s_seal is True

    recorded_calls: list[dict[str, Any]] = []

    class _SpyRegistry:
        async def recognize_page(
            self,
            image_bytes: bytes,
            *,
            page_no: int = 1,
            mime_type: str = "image/png",
            use_cache: bool = True,
            has_red_seal: bool = False,
            needs_deskew: bool = False,
        ) -> VisionPageResult:
            recorded_calls.append(
                {
                    "size": len(image_bytes),
                    "page_no": page_no,
                    "mime_type": mime_type,
                    "use_cache": use_cache,
                    "has_red_seal": has_red_seal,
                    "needs_deskew": needs_deskew,
                },
            )
            return VisionPageResult(
                page_no=page_no,
                blocks=[VisionBlock(kind="paragraph", text="Recognized line")],
                bbox_precision=BBoxPrecision.EXACT_ELEMENT,
                confidence=0.95,
                provider_kind=VisionProviderKind.LOCAL_OCR,
            )

    p1 = tmp_path / "skewed.png"
    p2 = tmp_path / "seal.png"
    p1.write_bytes(skewed_png)
    p2.write_bytes(seal_png)

    res = asyncio.run(
        vlm_mod._recognize_manifest(
            _SpyRegistry(),
            "probe_check",
            [
                {
                    "img_path": str(p1),
                    "source_page_id": "src_1",
                    "gt_body_text": "Recognized line",
                    "gt_all_content_text": "Recognized line",
                    "gt_tables": [],
                    "category": "Skew",
                    "language": "en",
                },
                {
                    "img_path": str(p2),
                    "source_page_id": "src_2",
                    "gt_body_text": "Recognized line",
                    "gt_all_content_text": "Recognized line",
                    "gt_tables": [],
                    "category": "Seal",
                    "language": "en",
                },
            ],
        ),
    )
    assert len(recorded_calls) == 2
    assert recorded_calls[0]["needs_deskew"] is True
    assert recorded_calls[0]["has_red_seal"] is False
    assert recorded_calls[1]["needs_deskew"] is False
    assert recorded_calls[1]["has_red_seal"] is True
    assert res["pages"][0]["needs_deskew"] is True
    assert res["pages"][1]["has_red_seal"] is True


def test_assert_complete_ocr_run_enforces_zero_error_and_full_pages(tmp_path: Path) -> None:
    """PR37-AC02: Any page error or missing page removes stale DONE, writes failed manifest, and exits non-zero."""
    done_marker = tmp_path / "OCR_DONE"
    fail_manifest = tmp_path / "OCR_DONE.failed.json"

    # 1) Pre-existing stale DONE must be deleted when error_count > 0
    done_marker.write_text("stale", encoding="utf-8")
    with pytest.raises(SystemExit) as exc_err:
        attr_mod.assert_complete_ocr_run(
            expected_pages=5,
            processed_pages=5,
            error_count=1,
            done_marker_path=done_marker,
            failure_manifest_path=fail_manifest,
            error_details=[{"page": 3, "error": "TimeoutError: backend stall"}],
            suite_name="unit_ocr",
        )
    assert exc_err.value.code == 1
    assert not done_marker.exists()
    assert fail_manifest.exists()
    failed_data = json.loads(fail_manifest.read_text(encoding="utf-8"))
    assert failed_data["status"] == "FAILED"
    assert failed_data["error_count"] == 1
    assert failed_data["errors"][0]["page"] == 3

    # 2) Missing page count (processed < expected) also blocks DONE and exits non-zero
    with pytest.raises(SystemExit) as exc_miss:
        attr_mod.assert_complete_ocr_run(
            expected_pages=5,
            processed_pages=4,
            error_count=0,
            done_marker_path=done_marker,
            failure_manifest_path=fail_manifest,
        )
    assert exc_miss.value.code == 1
    assert not done_marker.exists()
    assert json.loads(fail_manifest.read_text(encoding="utf-8"))["missing_pages"] == 1

    # 3) End-to-end failing page callback inside _recognize_manifest trips gate
    img_path = tmp_path / "page.png"
    img_path.write_bytes(_make_red_seal_png())

    class _FailingRegistry:
        async def recognize_page(self, *_args: Any, **_kwargs: Any) -> VisionPageResult:
            raise RuntimeError("synthetic page crash")

    manifest_res = asyncio.run(
        vlm_mod._recognize_manifest(
            _FailingRegistry(),
            "fail_check",
            [
                {
                    "img_path": str(img_path),
                    "source_page_id": "src_fail",
                    "gt_body_text": "hello",
                    "gt_all_content_text": "hello",
                    "gt_tables": [],
                    "category": "Scan",
                    "language": "en",
                },
            ],
        ),
    )
    assert manifest_res["overall"]["errors"] == 1
    with pytest.raises(SystemExit) as exc_cb:
        attr_mod.assert_complete_ocr_run(
            expected_pages=1,
            processed_pages=manifest_res["n_pages"],
            error_count=manifest_res["overall"]["errors"],
            done_marker_path=done_marker,
            failure_manifest_path=fail_manifest,
        )
    assert exc_cb.value.code == 1
    assert not done_marker.exists()

    # 4) Clean complete run removes stale failure manifest and writes DONE
    rc = attr_mod.assert_complete_ocr_run(
        expected_pages=5,
        processed_pages=5,
        error_count=0,
        done_marker_path=done_marker,
        failure_manifest_path=fail_manifest,
        suite_name="unit_ocr",
    )
    assert rc == 0
    assert done_marker.exists()
    assert not fail_manifest.exists()
    assert json.loads(done_marker.read_text(encoding="utf-8"))["status"] == "OK"


# ---------- PR37-AC03: Three-View Separated Metrics & Source-Page Grouping ----------


def test_three_view_metrics_separate_body_all_content_and_table_teds() -> None:
    """PR37-AC03: body_only_1_ned is isolated from furniture/tables while table_teds reflects HTML structure."""
    gt_table = "<table><tr><th colspan='2'>Quarterly Metrics</th></tr><tr><td>Revenue</td><td>420</td></tr></table>"
    pred_table_broken_struct = "<table><tr><td>Quarterly Metrics</td><td></td></tr><tr><td>Revenue</td><td>420</td></tr></table>"
    pred_table_typo_only = "<table><tr><th colspan='2'>Quarterly Metrix</th></tr><tr><td>Revenue</td><td>420</td></tr></table>"

    res_struct = attr_mod.compute_three_view_ocr_metrics(
        gt_body_text="Executive overview paragraph.",
        pred_body_text="Executive overview paragraph.",
        gt_all_content_text="Executive overview paragraph.\nQuarterly Metrics Revenue 420",
        pred_all_content_text="Executive overview paragraph.\nQuarterly Metrics Revenue 420",
        gt_tables=[gt_table],
        pred_tables=[pred_table_broken_struct],
    )
    assert res_struct["body_only_1_ned"] == 1.0
    assert res_struct["all_content_1_ned"] == 1.0
    assert res_struct["table_teds_struct"] is not None
    assert res_struct["table_teds_struct"] < 0.85
    assert res_struct["table_teds"] is not None
    assert res_struct["table_teds"] <= res_struct["table_teds_struct"]

    res_typo = attr_mod.compute_three_view_ocr_metrics(
        gt_body_text="Executive overview paragraph.",
        pred_body_text="Executive overview paragraph.",
        gt_all_content_text="Executive overview paragraph.\nQuarterly Metrics Revenue 420",
        pred_all_content_text="Executive overview paragraph.\nQuarterly Metrix Revenue 420",
        gt_tables=[gt_table],
        pred_tables=[pred_table_typo_only],
    )
    assert res_typo["body_only_1_ned"] == 1.0
    assert res_typo["all_content_1_ned"] < 1.0
    assert res_typo["table_teds_struct"] == 1.0
    assert res_typo["table_teds"] is not None
    assert res_typo["table_teds"] < 1.0

    # Non-table page reports None for table TEDS so averages are not inflated
    res_no_table = attr_mod.compute_three_view_ocr_metrics(
        gt_body_text="Plain body page.",
        pred_body_text="Plain body page.",
        gt_all_content_text="Plain body page.",
        pred_all_content_text="Plain body page.",
    )
    assert res_no_table["body_only_1_ned"] == 1.0
    assert res_no_table["table_teds"] is None
    assert res_no_table["table_teds_struct"] is None


def test_group_by_source_page_id_aggregates_five_degraded_variants() -> None:
    """PR37-AC03: Five degraded copies of 1 source page collapse to unique_source_pages=1 with mean, worst, and paired flag."""
    variants = [
        {"source_page_id": "src_page_001", "category": "Scanning", "body_only_1_ned": 0.92, "all_content_1_ned": 0.90, "char_f1": 0.95},
        {"source_page_id": "src_page_001", "category": "Skew", "body_only_1_ned": 0.88, "all_content_1_ned": 0.86, "char_f1": 0.91},
        {"source_page_id": "src_page_001", "category": "Illumination", "body_only_1_ned": 0.80, "all_content_1_ned": 0.78, "char_f1": 0.87},
        {"source_page_id": "src_page_001", "category": "Warping", "body_only_1_ned": 0.65, "all_content_1_ned": 0.62, "char_f1": 0.79},
        {"source_page_id": "src_page_001", "category": "Screen", "body_only_1_ned": 0.75, "all_content_1_ned": 0.74, "char_f1": 0.83},
    ]
    grouped = attr_mod.group_by_source_page_id(variants)
    assert grouped["total_samples"] == 5
    assert grouped["unique_source_pages"] == 1
    assert grouped["paired_diagnostic"] is True
    assert grouped["paired_group_count"] == 1
    assert grouped["max_variants_per_source"] == 5
    grp = grouped["groups"]["src_page_001"]
    assert grp["count"] == 5
    assert grp["is_paired_diagnostic"] is True
    assert grp["mean"]["body_only_1_ned"] == 0.8
    assert grp["worst"]["body_only_1_ned"] == 0.65
    assert grouped["macro_mean"]["body_only_1_ned"] == 0.8
    assert grouped["macro_worst"]["body_only_1_ned"] == 0.65

    # Distinct source pages are not flagged as paired diagnostics
    distinct = [{"source_page_id": f"unique_{i}", "body_only_1_ned": 0.9} for i in range(3)]
    grouped_distinct = attr_mod.group_by_source_page_id(distinct)
    assert grouped_distinct["unique_source_pages"] == 3
    assert grouped_distinct["paired_diagnostic"] is False


# ---------- PR37-AC04: 6-Category Dataset-Agnostic OCR Error Attribution & Anti-Overfitting ----------


def _assert_zero_buckets(attr: attr_mod.OcrErrorAttribution, *, exclude: Collection[str] = frozenset()) -> None:
    """Assert all non-excluded orthogonal error buckets equal zero."""
    buckets = {
        "furniture_leakage_chars": float(attr.furniture_leakage_chars),
        "duplicate_detection_chars": float(attr.duplicate_detection_chars),
        "missed_detection_chars": float(attr.missed_detection_chars),
        "recognition_cer_chars": float(attr.recognition_cer_chars),
        "reading_order_inversions": float(attr.reading_order_inversions),
        "reading_order_delta_1_ned": float(attr.reading_order_delta_1_ned),
        "reading_order_kendall_rate": float(attr.reading_order_kendall_rate),
        "table_structure_teds_loss": float(attr.table_structure_teds_loss),
    }
    for key, val in buckets.items():
        if key not in exclude:
            assert val == 0.0, f"Expected non-target bucket {key} == 0.0, got {val}"


def test_perfect_ocr_sample_all_six_buckets_zero() -> None:
    """PR37-AC04: Perfect prediction (including properly tagged furniture & exact HTML table) scores 0 in all 6 buckets."""
    gt_body = "Alpha section explains compliance rules.\nBeta section lists audit thresholds.\nGamma section defines retention periods."
    gt_table = "<table><tr><th colspan='2'>Summary</th></tr><tr><td>Revenue</td><td>100</td></tr></table>"
    pred_blocks = [
        {"kind": "furniture", "text": "Confidential Report 2026", "bbox": [50, 15, 950, 55]},
        {"kind": "paragraph", "text": "Alpha section explains compliance rules.", "bbox": [100, 150, 900, 220]},
        {"kind": "paragraph", "text": "Beta section lists audit thresholds.", "bbox": [100, 250, 900, 320]},
        {"kind": "paragraph", "text": "Gamma section defines retention periods.", "bbox": [100, 350, 900, 420]},
        {"kind": "table", "text": "Summary Revenue 100", "html": gt_table, "bbox": [100, 460, 900, 620]},
        {"kind": "furniture", "text": "Page 12", "bbox": [450, 945, 550, 985]},
    ]
    res = attr_mod.attribute_ocr_errors(
        gt_body,
        pred_blocks,
        gt_tables=[gt_table],
        gt_furniture_text="Confidential Report 2026\nPage 12",
    )
    _assert_zero_buckets(res)
    assert res.table_content_teds_loss == 0.0
    assert res.table_teds_full == 1.0
    assert res.table_teds_struct == 1.0


def test_six_isolated_synthetic_ocr_error_buckets_are_orthogonal() -> None:
    """PR37-AC04: Each of the 6 isolated synthetic errors hits only its target bucket with zero leakage."""
    gt_body = "Alpha section explains compliance rules.\nBeta section lists audit thresholds.\nGamma section defines retention periods."
    clean = [
        {"kind": "paragraph", "text": "Alpha section explains compliance rules.", "bbox": [100, 150, 900, 220]},
        {"kind": "paragraph", "text": "Beta section lists audit thresholds.", "bbox": [100, 250, 900, 320]},
        {"kind": "paragraph", "text": "Gamma section defines retention periods.", "bbox": [100, 350, 900, 420]},
    ]
    gt_table = "<table><tr><th colspan='2'>Summary</th></tr><tr><td>Revenue</td><td>100</td></tr></table>"

    # 1) Furniture leakage ONLY (header + footer leaked into body layer)
    r1 = attr_mod.attribute_ocr_errors(
        gt_body,
        [
            {"kind": "paragraph", "text": "Internal Draft Header", "bbox": [50, 15, 950, 50]},
            *clean,
            {"kind": "paragraph", "text": "Page 9", "bbox": [450, 945, 550, 980]},
        ],
        gt_furniture_text="Internal Draft Header\nPage 9",
    )
    assert r1.furniture_leakage_chars == len("internaldraftheader") + len("page9")
    _assert_zero_buckets(r1, exclude={"furniture_leakage_chars"})

    # 2) Duplicate detection ONLY (spatially overlapping duplicate box of line 2)
    r2 = attr_mod.attribute_ocr_errors(
        gt_body,
        [
            clean[0],
            clean[1],
            {"kind": "paragraph", "text": "Beta section lists audit thresholds.", "bbox": [104, 252, 896, 318]},
            clean[2],
        ],
    )
    assert r2.duplicate_detection_chars == len(attr_mod.normalize_ocr_text(str(clean[1]["text"])))
    _assert_zero_buckets(r2, exclude={"duplicate_detection_chars"})

    # 3) Missed detection ONLY (entire middle paragraph omitted)
    r3 = attr_mod.attribute_ocr_errors(gt_body, [clean[0], clean[2]])
    assert r3.missed_detection_chars == len(attr_mod.normalize_ocr_text(str(clean[1]["text"])))
    _assert_zero_buckets(r3, exclude={"missed_detection_chars"})

    # 4) Recognition CER ONLY (3 character substitutions in line 2)
    r4 = attr_mod.attribute_ocr_errors(
        gt_body,
        [
            clean[0],
            {"kind": "paragraph", "text": "Beta sect1on lists xudit thresh0lds.", "bbox": [100, 250, 900, 320]},
            clean[2],
        ],
    )
    assert r4.recognition_cer_chars == 3
    _assert_zero_buckets(r4, exclude={"recognition_cer_chars"})

    # 5) Reading order inversions ONLY (two-column swap in Chinese text)
    zh_gt = "第一章总则规定基本原则。\n第二章管理细则明确职责。\n第三章考核标准列示指标。\n第四章附则说明生效日期。"
    zh_clean = [
        {"kind": "paragraph", "text": "第一章总则规定基本原则。", "bbox": [80, 150, 480, 220]},
        {"kind": "paragraph", "text": "第二章管理细则明确职责。", "bbox": [80, 250, 480, 320]},
        {"kind": "paragraph", "text": "第三章考核标准列示指标。", "bbox": [520, 150, 920, 220]},
        {"kind": "paragraph", "text": "第四章附则说明生效日期。", "bbox": [520, 250, 920, 320]},
    ]
    r5 = attr_mod.attribute_ocr_errors(zh_gt, [zh_clean[2], zh_clean[3], zh_clean[0], zh_clean[1]])
    assert r5.reading_order_inversions == 4
    assert r5.reading_order_kendall_rate == pytest.approx(4 / 6, abs=1e-4)
    assert r5.reading_order_delta_1_ned > 0.4
    _assert_zero_buckets(r5, exclude={"reading_order_inversions", "reading_order_delta_1_ned", "reading_order_kendall_rate"})

    # 6) Table merged-cell structure corruption ONLY
    bad_table = "<table><tr><td>Summary</td><td></td></tr><tr><td>Revenue</td><td>100</td></tr></table>"
    r6 = attr_mod.attribute_ocr_errors(gt_body, clean, gt_tables=[gt_table], pred_tables=[bad_table])
    assert r6.table_structure_teds_loss > 0.2
    assert r6.table_teds_struct < 0.8
    _assert_zero_buckets(r6, exclude={"table_structure_teds_loss"})

    # Batch aggregation reports dominant bucket accurately for a single-error cohort
    agg = attr_mod.aggregate_ocr_attributions([r3])
    assert agg["dominant_error_bucket"] == "missed_detection_chars"
    assert agg["missed_detection_chars"] == r3.missed_detection_chars


def test_attribution_cli_processes_jsonl_and_writes_report(tmp_path: Path) -> None:
    """PR37-AC04: CLI entrypoint reads JSONL samples and writes aggregated JSON attribution report."""
    inp = tmp_path / "samples.jsonl"
    out = tmp_path / "report.json"
    sample = {
        "source_page_id": "page_a",
        "gt_body_text": "Line one text.\nLine two text.",
        "pred_blocks": [{"kind": "paragraph", "text": "Line one text.", "bbox": [100, 150, 900, 220]}],
    }
    inp.write_text(json.dumps(sample, ensure_ascii=False) + "\n", encoding="utf-8")
    rc = attr_mod.main(["--input", str(inp), "--output", str(out)])
    assert rc == 0
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["summary"]["num_samples"] == 1
    assert report["summary"]["dominant_error_bucket"] == "missed_detection_chars"
    assert report["samples"][0]["source_page_id"] == "page_a"
    assert report["samples"][0]["missed_detection_chars"] == len("linetwotext.")


def test_anti_overfitting_static_scan_zero_dataset_names_in_attribution_module() -> None:
    """PR37-AC04: AST & text scan confirms ocr_error_attribution.py contains zero dataset-name references."""
    attr_path = _REPO_ROOT / "scripts/benchmarks/colab_flagship/ocr_error_attribution.py"
    source = attr_path.read_text(encoding="utf-8")
    lowered = source.lower()
    for token in _FORBIDDEN_DATASET_TOKENS:
        assert token not in lowered, f"Forbidden dataset name {token!r} found in {attr_path}"

    tree = ast.parse(source, filename=str(attr_path))
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            val_low = node.value.lower()
            for token in _FORBIDDEN_DATASET_TOKENS:
                assert token not in val_low, f"Forbidden dataset literal {token!r} found in AST of {attr_path}"

    # Verify dataset-agnostic metric/probe helpers in OCR scripts also contain zero dataset-name branches
    for rel_path, fn_names in (
        (
            "scripts/benchmarks/colab_flagship/run_ocr_vision_3way.py",
            {
                "probe_page_image_signals",
                "recognize_page_with_production_probes",
                "extract_vision_page_views",
                "_extract_gt",
                "_score_gt_pages",
            },
        ),
        ("scripts/benchmarks/colab_flagship/run_loom_vlm_ablation.py", {"_recognize_manifest"}),
    ):
        src = (_REPO_ROOT / rel_path).read_text(encoding="utf-8")
        mod_ast = ast.parse(src, filename=rel_path)
        for node in mod_ast.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in fn_names:
                seg = ast.get_source_segment(src, node) or ""
                for token in _FORBIDDEN_DATASET_TOKENS:
                    assert token not in seg.lower(), f"Forbidden dataset token {token!r} in {rel_path}:{node.name}"


def test_extract_vision_page_views_separates_body_all_and_tables() -> None:
    """PR37-AC03: VisionPageResult helper excludes furniture and separates table HTML cleanly."""
    tbl_html = "<table><tr><td>A</td><td>1</td></tr></table>"
    page = VisionPageResult(
        page_no=1,
        blocks=[
            VisionBlock(kind="furniture", text="Page 1"),
            VisionBlock(kind="paragraph", text="Main body sentence."),
            VisionBlock(kind="table", text="| A | 1 |", html=tbl_html, table_rows=[["A", "1"]]),
            VisionBlock(kind="paragraph", text="Broken block", failed=True),
        ],
        bbox_precision=BBoxPrecision.EXACT_ELEMENT,
        confidence=0.92,
        provider_kind=VisionProviderKind.LOCAL_OCR,
    )
    body, all_txt, tbls = ocr_mod.extract_vision_page_views(page)
    assert body == "Main body sentence."
    assert "Main body sentence." in all_txt
    assert "| A | 1 |" in all_txt
    assert "Page 1" not in all_txt
    assert "Broken block" not in all_txt
    assert tbls == [tbl_html]


def test_eval_vidore_helper_rerank_enforces_bijection(monkeypatch: pytest.MonkeyPatch) -> None:
    """PR37-AC01: eval_vidore_helper._gpu_rerank sends top_n=len(docs) and rejects partial responses."""
    from scripts.benchmarks.colab_flagship import eval_vidore_helper as vd_mod

    captured: list[dict[str, Any]] = []

    def _fake_post(_url: str, payload: dict[str, Any]) -> dict[str, Any]:
        captured.append(payload)
        return {"results": [{"index": 0, "relevance_score": 0.9}]}

    monkeypatch.setattr(vd_mod, "_http_json", _fake_post)
    with pytest.raises(ret_mod.RerankProtocolError):
        vd_mod._gpu_rerank("http://127.0.0.1:8090", "q", ["d0", "d1"])
    assert captured[0]["top_n"] == 2

    # Long ViDoRe document is budgeted through build_rerank_window_inputs
    long_page = ("Financial footnote filler paragraph. " * 120) + "Total operating income: 4280 million."
    captured.clear()
    with pytest.raises(ret_mod.RerankProtocolError):
        vd_mod._gpu_rerank("http://127.0.0.1:8090", "operating income", [long_page, "short page"], doc_titles=["p1.png", "p2.png"])
    sent_q = captured[0]["query"]
    sent_doc0 = captured[0]["documents"][0]
    assert "4280" in sent_doc0
    assert ret_mod.estimate_rerank_tokens(sent_q) + ret_mod.estimate_rerank_tokens(sent_doc0) + ret_mod.RERANK_SPECIAL_TOKENS <= 512


def test_attribution_handles_margin_only_furniture_adjacent_dups_and_merged_lines() -> None:
    """PR37-AC04: Margin-band furniture (without gt_furniture_text), adjacent duplicate, and merged/split lines stay accurate."""
    gt_body = "First paragraph establishes scope.\nSecond paragraph specifies budget."
    # Margin-only furniture without gt_furniture_text
    r_margin = attr_mod.attribute_ocr_errors(
        gt_body,
        [
            {"kind": "paragraph", "text": "Header Banner 2026", "bbox": [50, 15, 950, 50]},
            {"kind": "paragraph", "text": "First paragraph establishes scope.", "bbox": [100, 180, 900, 260]},
            {"kind": "paragraph", "text": "Second paragraph specifies budget.", "bbox": [100, 300, 900, 380]},
            {"kind": "paragraph", "text": "Page 4", "bbox": [460, 945, 540, 985]},
        ],
    )
    assert r_margin.furniture_leakage_chars == len("headerbanner2026") + len("page4")
    _assert_zero_buckets(r_margin, exclude={"furniture_leakage_chars"})

    # Adjacent duplicate without bboxes
    r_adj_dup = attr_mod.attribute_ocr_errors(
        gt_body,
        [
            {"kind": "paragraph", "text": "First paragraph establishes scope."},
            {"kind": "paragraph", "text": "First paragraph establishes scope."},
            {"kind": "paragraph", "text": "Second paragraph specifies budget."},
        ],
    )
    assert r_adj_dup.duplicate_detection_chars == len("firstparagraphestablishesscope.")
    _assert_zero_buckets(r_adj_dup, exclude={"duplicate_detection_chars"})

    # Merged two GT lines inside one pred block produce zero missed & zero CER
    r_merged = attr_mod.attribute_ocr_errors(
        gt_body,
        [{"kind": "paragraph", "text": "First paragraph establishes scope. Second paragraph specifies budget."}],
    )
    _assert_zero_buckets(r_merged)

    # Rowspan corruption vs exact match in compute_html_table_teds
    gt_rowspan = "<table><tr><td rowspan='2'>Group</td><td>Q1</td></tr><tr><td>Q2</td></tr></table>"
    pred_bad_rowspan = "<table><tr><td>Group</td><td>Q1</td></tr><tr><td>Q2</td></tr></table>"
    exact_scores = attr_mod.compute_html_table_teds(gt_rowspan, gt_rowspan)
    broken_scores = attr_mod.compute_html_table_teds(gt_rowspan, pred_bad_rowspan)
    assert exact_scores == {"teds_full": 1.0, "teds_struct": 1.0}
    assert broken_scores["teds_struct"] < 1.0
    assert broken_scores["teds_full"] <= broken_scores["teds_struct"]


def test_furniture_substring_of_body_does_not_leak_or_pollute_reading_order() -> None:
    """PR37-AC04 (P1-1 counterexamples): Bare page number and header matching body substrings count as furniture with zero inversions."""
    gt_body = "Section 12 defines the 2026 audit rules.\nSection 13 details quarterly reconciliation."
    body_blocks = [
        {"kind": "paragraph", "text": "Section 12 defines the 2026 audit rules.", "bbox": [100, 180, 900, 260]},
        {"kind": "paragraph", "text": "Section 13 details quarterly reconciliation.", "bbox": [100, 300, 900, 380]},
    ]

    # Counterexample A: bare page number "12" in footer while "12" also appears inside body
    r_bare_pnum = attr_mod.attribute_ocr_errors(
        gt_body,
        [*body_blocks, {"kind": "paragraph", "text": "12", "bbox": [480, 945, 520, 980]}],
    )
    assert r_bare_pnum.furniture_leakage_chars == len("12")
    _assert_zero_buckets(r_bare_pnum, exclude={"furniture_leakage_chars"})

    # Counterexample B: top running header "2026 Audit Rules" matching gt_furniture_text while also a substring of body
    r_header_sub = attr_mod.attribute_ocr_errors(
        gt_body,
        [{"kind": "paragraph", "text": "2026 Audit Rules", "bbox": [80, 18, 920, 52]}, *body_blocks],
        gt_furniture_text="2026 Audit Rules",
    )
    assert r_header_sub.furniture_leakage_chars == len("2026auditrules")
    _assert_zero_buckets(r_header_sub, exclude={"furniture_leakage_chars"})


def test_rerank_truncation_and_joint_budget_hold_on_slash_heavy_paths_and_small_caps() -> None:
    """PR37-AC01 (P1-2 counterexample): Slash/dot-heavy paths strictly respect query cap and joint W_pair token budget."""
    q = "/".join(f"p{i}" for i in range(120))
    doc_path = "a/b/c/" * 300
    q_rr, wins = ret_mod.build_rerank_window_inputs(
        q,
        [ret_mod.RerankInput(body=doc_path, doc_title="Path Index", heading_path="a/b/c")],
        max_pair_tokens=512,
        max_query_tokens=128,
    )
    q_toks = ret_mod.estimate_rerank_tokens(q_rr)
    assert q_toks <= 128
    assert ret_mod.estimate_rerank_tokens(wins[0].text) == wins[0].total_doc_tokens
    assert q_toks + wins[0].total_doc_tokens + ret_mod.RERANK_SPECIAL_TOKENS <= 512

    # Small max_pair_tokens also strictly honors the joint budget
    q_small, wins_small = ret_mod.build_rerank_window_inputs(
        q,
        [ret_mod.RerankInput(body=doc_path, doc_title="Path Index")],
        max_pair_tokens=48,
        max_query_tokens=128,
    )
    assert ret_mod.estimate_rerank_tokens(q_small) + wins_small[0].total_doc_tokens + ret_mod.RERANK_SPECIAL_TOKENS <= 48


def test_embedding_cache_normalize_flag_enforces_unit_l2_norm(tmp_path: Path) -> None:
    """PR37-AC01 (P2-1): normalize=True applies idempotent row-wise L2 normalization; normalize=False preserves raw scale."""

    def _unnormalized_embed(texts: Any) -> np.ndarray:
        return np.full((len(list(texts)), 4), 3.0, dtype=np.float32)

    c_norm, q_norm, _, _ = ret_mod.load_or_build_embedding_cache(
        cache_dir=tmp_path,
        name="norm_true",
        corpus_texts=["doc a", "doc b"],
        query_texts=["query a"],
        model_name="BAAI/bge-m3",
        dimensions=4,
        normalize=True,
        embed_fn=_unnormalized_embed,
    )
    assert np.allclose(np.linalg.norm(c_norm, axis=1), 1.0, atol=1e-5)
    assert np.allclose(np.linalg.norm(q_norm, axis=1), 1.0, atol=1e-5)

    c_raw, q_raw, _, _ = ret_mod.load_or_build_embedding_cache(
        cache_dir=tmp_path,
        name="norm_false",
        corpus_texts=["doc a", "doc b"],
        query_texts=["query a"],
        model_name="BAAI/bge-m3",
        dimensions=4,
        normalize=False,
        embed_fn=_unnormalized_embed,
    )
    assert np.allclose(np.linalg.norm(c_raw, axis=1), 6.0, atol=1e-5)
    assert np.allclose(np.linalg.norm(q_raw, axis=1), 6.0, atol=1e-5)
