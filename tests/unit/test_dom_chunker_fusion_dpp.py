# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:38:00
# @Author  : yangyuexiong
# @File    : test_dom_chunker_fusion_dpp.py
"""验证 CMap 乱码探针、Unified DOM 切块器、规格否决器、文档元数据解析、自适应 DBSF 融合与 Cholesky DPP。"""

import hashlib

from app.documents.chunker import chunk_unified_dom
from app.documents.dom_builder import build_unified_dom
from app.documents.precheck import probe_text_garbled, spec_diff_veto
from app.pipelines.contracts import ChunkRecord, RecallHit, SourceRef
from app.profiles.policies import extract_doc_series_metadata
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf, rerank_cholesky_dpp
from app.retrieval.index_backend import compute_sparse_vector


def _make_source(filename: str, text: str, mime_type: str = "text/markdown") -> SourceRef:
    """构造测试用只读 SourceRef 对象。"""
    raw = text.encode("utf-8")
    return SourceRef(
        filename=filename,
        mime_type=mime_type,
        sha256=hashlib.sha256(raw).hexdigest(),
        size_bytes=len(raw),
        raw_bytes=raw,
        object_key=f"raw/test/{filename}",
    )


def _make_hit(
    chunk_uid: str,
    text: str,
    score: float,
    channel: str,
    *,
    tag_facets: list[str] | None = None,
    protected: bool = False,
    is_amendment: bool = False,
) -> RecallHit:
    """构造用于融合与 DPP 重排单元测试的候选命中对象。"""
    chunk = ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id="tenant-unit",
        kb_id="kb-unit",
        doc_uid=f"doc-{chunk_uid}",
        doc_version=1,
        build_uid="build-1",
        chunk_index=0,
        node_id=f"n-{chunk_uid}",
        parent_node_id=None,
        doc_title="企业通用规范",
        heading_path="企业通用规范 > 第一章",
        chunk_text=text,
        raw_text=text,
        page_start=1,
        std_code=None,
        doc_year=2025,
        tag_facets=list(tag_facets or []),
        prov_boxes=[],
        token_count=len(text),
        token_vector=compute_sparse_vector(text),
    )
    return RecallHit(
        chunk=chunk,
        score=score,
        channel=channel,
        protected=protected,
        is_amendment=is_amendment,
        channel_scores={
            channel: score,
        },
    )


def test_probe_text_garbled_detection() -> None:
    """验证 CMap 乱码探针可检出 (cid:)/替换符与低常用字覆盖率，并放行正常中文文本。"""
    cid_text = "企业制度正文(cid:12)(cid:13)(cid:14)访问控制要求"
    is_garbled_cid, bad_ratio_cid, _ = probe_text_garbled(cid_text)
    assert is_garbled_cid is True
    assert bad_ratio_cid >= 0.03

    fffd_text = "信息安全管理规范\ufffd\ufffd\ufffd审核流程"
    is_garbled_fffd, bad_ratio_fffd, _ = probe_text_garbled(fffd_text)
    assert is_garbled_fffd is True
    assert bad_ratio_fffd >= 0.03

    rare_cjk_text = "龘靐齉爩鱻灪籲鸙麤䶑䶒"
    is_garbled_rare, _, cjk_cov_rare = probe_text_garbled(rare_cjk_text)
    assert is_garbled_rare is True
    assert cjk_cov_rare < 0.55

    clean_text = "企业数据安全管理规范明确了访问控制、最小权限原则与日志审计留存周期。"
    is_garbled_clean, bad_ratio_clean, cjk_cov_clean = probe_text_garbled(clean_text)
    assert is_garbled_clean is False
    assert bad_ratio_clean == 0.0
    assert cjk_cov_clean >= 0.9


def test_build_unified_dom_and_chunker_tree_kv_rowspan_and_vision_skip() -> None:
    """验证条款树祖先路径注入、KV 表头变点拆分、rowspan 安全切分与扫描页 NodeVisionSkip。"""
    markdown_doc = "\n".join(
        [
            "# ISO/IEC 27001-2025 企业信息安全管理规范",
            "第一章 总则",
            "第1.1条 核心系统访问控制应遵循最小权限与职责分离原则。",
            "## 2.1 系统基线参数表",
            "| 报告编号 | SEC-2025-001 |",
            "| 所属部门 | 信息安全部 |",
            "| 控制项 | 指标名称 | 基线阈值 | 备注 |",
            "| --- | --- | --- | --- |",
            "| A.1 | 会话超时 | 15min | 强制 |",
            "| ^ | 空闲锁定 | 5min | 续行合并 |",
            "| A.2 | 密码长度 | 12位 | 强制 |",
            "| ^ | 复杂度要求 | 4类字符 | 续行合并 |",
            "| A.3 | 日志留存 | 180天 | 审计 |",
            "---PAGE---",
            "---SCAN_PAGE---",
        ],
    )
    source = _make_source("iso_27001_2025.md", markdown_doc)
    dom = build_unified_dom(source, allow_partial_vision=True)

    assert dom.std_series_key == "ISO/IEC_27001"
    assert dom.std_year == 2025
    assert dom.is_draft is False
    assert any(warn["code"] == "VISION_SKIP_PAGE" for warn in dom.warnings)

    chunks = chunk_unified_dom(
        dom,
        tenant_id="tenant-unit",
        kb_id="kb-unit",
        doc_uid="doc-dom-1",
        doc_version=1,
        build_uid="build-dom-1",
        max_table_rows_per_chunk=3,
    )
    assert len(chunks) >= 4

    # 校验祖先标题路径注入
    clause_chunks = [c for c in chunks if "最小权限" in c.raw_text]
    assert clause_chunks
    assert "第一章 总则" in clause_chunks[0].heading_path
    assert "第1.1条" in clause_chunks[0].heading_path

    # 校验 KV 表头克隆、明细表头克隆以及 rowspan(^) 安全切分不被拆散
    table_chunks = [c for c in chunks if "控制项 | 指标名称" in c.raw_text]
    assert len(table_chunks) == 2
    for tbl_chunk in table_chunks:
        assert "报告编号: SEC-2025-001" in tbl_chunk.raw_text
        assert "所属部门: 信息安全部" in tbl_chunk.raw_text
        assert "| 控制项 | 指标名称 | 基线阈值 | 备注 |" in tbl_chunk.raw_text
        # 任何表格块中，^ 续行前必须存在其所属的主行，绝不以孤立 ^ 开头
        data_lines = [line for line in tbl_chunk.raw_text.splitlines() if line.startswith("|") and "---" not in line]
        assert len(data_lines) >= 2
        assert not data_lines[1].startswith("| ^ |")

    # 校验 allow_partial_vision=True 时保留 NodeVisionSkip 占位切块
    skip_chunks = [c for c in chunks if "扫描页" in c.raw_text]
    assert len(skip_chunks) == 1


def test_spec_diff_veto_and_doc_series_metadata() -> None:
    """验证通用规格/编号/反义词否决器及分册号与草案态元数据解析。"""
    assert spec_diff_veto("16GB内存配置", "32GB内存配置") is True
    assert spec_diff_veto("#1集群节点", "#2集群节点") is True
    assert spec_diff_veto("接口协议v1", "接口协议v2") is True
    assert spec_diff_veto("高优先级队列", "低优先级队列") is True
    assert spec_diff_veto("核心数据库集群", "核心数据库") is False

    series_key, std_year, is_draft = extract_doc_series_metadata("ISO/IEC 27001.1-2025 信息安全管理体系 第1部分")
    assert series_key == "ISO/IEC_27001.1"
    assert std_year == 2025
    assert is_draft is False

    draft_series, draft_year, draft_flag = extract_doc_series_metadata("CORP-SEC-001-2026（征求意见稿）企业安全基线")
    assert draft_series == "CORP-SEC_001"
    assert draft_year == 2026
    assert draft_flag is True


def test_fuse_adaptive_dbsf_and_cholesky_dpp() -> None:
    """验证 QuDAR 陡峭度加权、标签软提权、小样本 RRF 回退及 Cholesky DPP 去冗保序。"""
    # 构造两个通道：bm25 头部陡峭度更大（9.5 vs 1.0），dense 分布平缓（0.82 vs 0.78）
    bm25_hits = [
        _make_hit("c1", "信息安全访问控制基线要求", 9.5, "bm25", tag_facets=["信息安全"]),
        _make_hit("c2", "企业通用办公流程说明", 2.0, "bm25"),
        _make_hit("c3", "历史归档记录查询说明", 1.0, "bm25"),
    ]
    dense_hits = [
        _make_hit("c2", "企业通用办公流程说明", 0.82, "dense"),
        _make_hit("c1", "信息安全访问控制基线要求", 0.80, "dense", tag_facets=["信息安全"]),
        _make_hit("c3", "历史归档记录查询说明", 0.78, "dense"),
    ]
    fused_hits, metrics = fuse_adaptive_dbsf(
        [bm25_hits, dense_hits],
        detected_tags=["org_domain:信息安全"],
    )
    assert metrics["method"] == "dbsf"
    assert metrics["fallback_rrf"] is False
    assert metrics["soft_boosted_count"] == 1
    assert fused_hits[0].chunk.chunk_uid == "c1"

    # 验证单样本通道触发 RRF 平滑回退
    small_hits, small_metrics = fuse_adaptive_dbsf(
        [[_make_hit("solo", "单条候选内容", 5.0, "bm25")]],
    )
    assert small_metrics["fallback_rrf"] is True
    assert small_metrics["method"] == "rrf"
    assert [hit.chunk.chunk_uid for hit in small_hits] == ["solo"]

    # 验证 Cholesky DPP 惩罚高度雷同切块，同时保留 protected / is_amendment 置顶
    pinned_amend = _make_hit(
        "amend-1",
        "局部修订单：更新访问控制审计周期为每季度一次。",
        0.5,
        "amends_pin",
        protected=True,
        is_amendment=True,
    )
    primary = _make_hit("dup-a", "数据中心容灾切换演练步骤与备份恢复校验指南", 0.95, "dbsf")
    near_dup = _make_hit("dup-b", "数据中心容灾切换演练步骤与备份恢复校验指南", 0.94, "dbsf")
    diverse = _make_hit("div-c", "员工入职权限审批与离职账号即时吊销管理制度", 0.88, "dbsf")

    dpp_selected = rerank_cholesky_dpp(
        [pinned_amend, primary, near_dup, diverse],
        top_k=3,
        relevance_weight=0.75,
    )
    selected_ids = [hit.chunk.chunk_uid for hit in dpp_selected]
    assert selected_ids[0] == "amend-1"
    assert dpp_selected[0].is_amendment is True
    assert "dup-a" in selected_ids
    assert "div-c" in selected_ids
    assert "dup-b" not in selected_ids
