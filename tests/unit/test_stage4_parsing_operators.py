# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 21:35:00
# @Author  : yangyuexiong
# @File    : test_stage4_parsing_operators.py
"""PR #4 单元测试：算子注册元数据、编译器参数与预算校验、14 个解析算子隔离执行及失败语义。"""

import asyncio
import hashlib
import io
import struct
import zipfile
import zlib
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from app.components.builtin import ensure_builtin_operators_registered
from app.components.parsing import PARSING_OPERATOR_SPECS, build_ingest_handlers
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.window_runner import VisionResolvedPage
from app.main import create_app
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import (
    ChunkRecord,
    DOMNode,
    IndexBundle,
    SourceRef,
    UnifiedDOM,
    UnitPage,
    UnitStream,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_IMAGE_INGEST_PIPELINE,
    DEFAULT_OFFICE_INGEST_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_RELEASE_DEFINITION,
    DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DEFAULT_TEXT_INGEST_PIPELINE,
    INGEST_PIPELINE_TEMPLATES,
)

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"

_EXPECTED_PARSING_OP_IDS: tuple[str, ...] = (
    "pdf.decode@1.0.0",
    "image.decode@1.0.0",
    "office.decode@1.0.0",
    "sheet.decode@1.0.0",
    "text.decode@1.0.0",
    "doc.decode@1.0.0",
    "page.probe@1.0.0",
    "vision.resolve@1.0.0",
    "page.resolve@1.0.0",
    "dom.assemble@1.0.0",
    "structure.repair@1.0.0",
    "chunk.hybrid@1.0.0",
    "index.prepare@1.0.0",
    "index.write@1.0.0",
)

_MINIMAL_PNG_BYTES = (
    b"\x89PNG\r\n\x1a\n"
    b"\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00\x90wS\xde"
    b"\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0\x00\x00\x03\x01\x01\x00\x18\xdd\x8d\xb0"
    b"\x00\x00\x00\x00IEND\xaeB`\x82"
)


def _make_source(
    filename: str,
    raw_bytes: bytes,
    mime_type: str = "application/octet-stream",
) -> SourceRef:
    """构造测试用只读 SourceRef 契约对象。"""
    digest = hashlib.sha256(raw_bytes).hexdigest()
    return SourceRef(
        filename=filename,
        mime_type=mime_type,
        sha256=digest,
        size_bytes=len(raw_bytes),
        raw_bytes=raw_bytes,
        object_key=f"raw/{digest[:4]}/{filename}",
    )


def _build_zip_bytes(entries: dict[str, bytes | str]) -> bytes:
    """将条目字典打包为标准 ZIP 字节流。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries.items():
            raw = content.encode("utf-8") if isinstance(content, str) else content
            archive.writestr(name, raw)
    return buf.getvalue()


def _pdf_hex_utf16be(text: str) -> bytes:
    """将 Unicode 文本编码为 PDF UTF-16BE 十六进制字面量。"""
    payload = b"\xfe\xff" + text.encode("utf-16-be")
    return b"<" + payload.hex().upper().encode("ascii") + b">"


def _build_binary_pdf_bytes(
    pages: list[list[str] | None],
    *,
    encrypted: bool = False,
) -> bytes:
    """构造多页二进制 PDF；列表中元素为 None 表示该页为仅含图像绘制指令的扫描页。"""
    objects: list[bytes] = []
    page_obj_ids: list[int] = []

    next_id = 3
    page_specs: list[tuple[int, int, int | None, list[str] | None]] = []
    for lines in pages:
        page_id = next_id
        content_id = next_id + 1
        if lines is None:
            img_id: int | None = next_id + 2
            next_id += 3
        else:
            img_id = None
            next_id += 2
        page_obj_ids.append(page_id)
        page_specs.append((page_id, content_id, img_id, lines))

    kids_ref = " ".join(f"{pid} 0 R" for pid in page_obj_ids).encode("ascii")
    objects.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objects.append(b"<< /Type /Pages /Kids [ " + kids_ref + b" ] /Count " + str(len(pages)).encode("ascii") + b" >>")

    for idx, (_page_id, content_id, img_id, lines) in enumerate(page_specs, start=1):
        if lines is None:
            assert img_id is not None
            page_dict = (
                f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /XObject << /Im{idx} {img_id} 0 R >> >> /Contents {content_id} 0 R >>"
            ).encode("ascii")
            objects.append(page_dict)
            content_stream = f"q 595 0 0 842 0 0 cm /Im{idx} Do Q\n".encode("ascii")
            objects.append(
                f"<< /Length {len(content_stream)} >>\nstream\n".encode("ascii") + content_stream + b"endstream",
            )
            img_payload = f"scan-page-{idx}".encode("ascii") + b"\xff\x00\x00"
            objects.append(
                (
                    f"<< /Type /XObject /Subtype /Image /Width 1 /Height 1 /BitsPerComponent 8 /ColorSpace /DeviceRGB /Length {len(img_payload)} >>\nstream\n"
                ).encode("ascii")
                + img_payload
                + b"\nendstream",
            )
        else:
            page_dict = f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Contents {content_id} 0 R >>".encode("ascii")
            objects.append(page_dict)
            ops = [b"BT /F1 12 Tf 72 720 Td 0 Tr"]
            ops.extend(_pdf_hex_utf16be(line) + b" Tj" for line in lines)
            ops.append(b"ET\n")
            compressed = zlib.compress(b"\n".join(ops))
            objects.append(
                f"<< /Length {len(compressed)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + compressed + b"\nendstream",
            )

    encrypt_id: int | None = None
    if encrypted:
        encrypt_id = next_id
        objects.append(b"<< /Filter /Standard /V 2 /R 3 /Length 128 >>")

    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = [0]
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out.extend(f"{obj_num} 0 obj\n".encode("ascii"))
        out.extend(body)
        out.extend(b"\nendobj\n")

    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii"))
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    encrypt_ref = f" /Encrypt {encrypt_id} 0 R" if encrypt_id is not None else ""
    out.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R{encrypt_ref} >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii"),
    )
    return bytes(out)


def _build_multipage_tiff_bytes(page_count: int = 2) -> bytes:
    """构造含多 IFD 链表的标准 Little-Endian TIFF 二进制字节流。"""
    out = bytearray(b"II" + struct.pack("<HI", 42, 8))
    for idx in range(page_count):
        next_offset = 8 + (idx + 1) * 6 if idx + 1 < page_count else 0
        out.extend(struct.pack("<HI", 0, next_offset))
    return bytes(out)


def _build_ofd_bytes(lines: list[str]) -> bytes:
    """构造合法二进制 OFD 字节流。"""
    ofd_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:OFD xmlns:ofd="http://www.ofdspec.org/2016" Version="1.1">
      <ofd:DocBody>
        <ofd:DocRoot>Doc_0/Document.xml</ofd:DocRoot>
      </ofd:DocBody>
    </ofd:OFD>
    """
    doc_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <ofd:Document xmlns:ofd="http://www.ofdspec.org/2016">
      <ofd:Pages>
        <ofd:Page ID="1" BaseLoc="Pages/Page_0/Content.xml"/>
      </ofd:Pages>
    </ofd:Document>
    """
    text_objects = "\n".join(
        f'<ofd:TextObject ID="{idx + 10}"><ofd:TextCode X="10" Y="{idx * 20}">{line}</ofd:TextCode></ofd:TextObject>' for idx, line in enumerate(lines, start=1)
    )
    page_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
    <ofd:Page xmlns:ofd="http://www.ofdspec.org/2016">
      <ofd:Content>
        <ofd:Layer ID="2">{text_objects}</ofd:Layer>
      </ofd:Content>
    </ofd:Page>
    """
    return _build_zip_bytes(
        {
            "OFD.xml": ofd_xml,
            "Doc_0/Document.xml": doc_xml,
            "Doc_0/Pages/Page_0/Content.xml": page_xml,
        },
    )


def _build_docx_shell_scan_bytes() -> bytes:
    """构造正文不足 30 字符且含内嵌图片的壳套图 DOCX。"""
    document_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body>
        <w:p><w:r><w:t>扫描封皮</w:t></w:r></w:p>
      </w:body>
    </w:document>
    """
    return _build_zip_bytes(
        {
            "[Content_Types].xml": (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Default Extension="png" ContentType="image/png"/>'
                "</Types>"
            ),
            "word/document.xml": document_xml,
            "word/media/scan.png": _MINIMAL_PNG_BYTES,
        },
    )


def _build_pptx_with_notes_bytes() -> bytes:
    """构造含正文与演讲备注层的 PPTX 二进制字节流。"""
    presentation_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <p:presentation xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"
                    xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
      <p:sldIdLst><p:sldId id="256" r:id="rId1"/></p:sldIdLst>
    </p:presentation>
    """
    pres_rels = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/slide" Target="slides/slide1.xml"/>
    </Relationships>
    """
    slide1_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <p:sld xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"
           xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">
      <p:cSld><p:spTree>
        <p:sp>
          <p:nvSpPr><p:nvPr><p:ph type="title"/></p:nvPr></p:nvSpPr>
          <p:txBody><a:p><a:r><a:t>发布架构说明</a:t></a:r></a:p></p:txBody>
        </p:sp>
        <p:sp>
          <p:nvSpPr><p:nvPr/></p:nvSpPr>
          <p:txBody><a:p><a:r><a:t>蓝绿索引切换可确保文档重算期间在线检索零中断。</a:t></a:r></a:p></p:txBody>
        </p:sp>
      </p:spTree></p:cSld>
    </p:sld>
    """
    slide1_rels = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/notesSlide" Target="../notesSlides/notesSlide1.xml"/>
    </Relationships>
    """
    notes1_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <p:notes xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main"
             xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">
      <p:cSld><p:spTree>
        <p:sp><p:txBody><a:p><a:r><a:t>INTERNAL_SPEAKER_NOTE_ONLY</a:t></a:r></a:p></p:txBody></p:sp>
      </p:spTree></p:cSld>
    </p:notes>
    """
    return _build_zip_bytes(
        {
            "ppt/presentation.xml": presentation_xml,
            "ppt/_rels/presentation.xml.rels": pres_rels,
            "ppt/slides/slide1.xml": slide1_xml,
            "ppt/slides/_rels/slide1.xml.rels": slide1_rels,
            "ppt/notesSlides/notesSlide1.xml": notes1_xml,
        },
    )


def _build_xlsx_bytes() -> bytes:
    """构造含共享字符串与合并单元格的真实二进制 XLSX 字节流。"""
    workbook_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"
              xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
      <sheets><sheet name="QuotaSheet" sheetId="1" r:id="rId1"/></sheets>
    </workbook>
    """
    rels_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
    </Relationships>
    """
    sst_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" count="7" uniqueCount="7">
      <si><t>Service</t></si>
      <si><t>Limit</t></si>
      <si><t>Gateway</t></si>
      <si><t>P99-80ms</t></si>
      <si><t>P95-40ms</t></si>
      <si><t>Indexer</t></si>
      <si><t>QPS-500</t></si>
    </sst>
    """
    sheet1_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
      <sheetData>
        <row r="1"><c r="A1" t="s"><v>0</v></c><c r="B1" t="s"><v>1</v></c></row>
        <row r="2"><c r="A2" t="s"><v>2</v></c><c r="B2" t="s"><v>3</v></c></row>
        <row r="3"><c r="B3" t="s"><v>4</v></c></row>
        <row r="4"><c r="A4" t="s"><v>5</v></c><c r="B4" t="s"><v>6</v></c></row>
      </sheetData>
      <mergeCells count="1"><mergeCell ref="A2:A3"/></mergeCells>
    </worksheet>
    """
    return _build_zip_bytes(
        {
            "xl/workbook.xml": workbook_xml,
            "xl/_rels/workbook.xml.rels": rels_xml,
            "xl/sharedStrings.xml": sst_xml,
            "xl/worksheets/sheet1.xml": sheet1_xml,
        },
    )


def _walk_dom_nodes(nodes: list[DOMNode]) -> list[DOMNode]:
    """深度优先展平 DOMNode 树列表。"""
    collected: list[DOMNode] = []
    for node in nodes:
        collected.append(node)
        if node.children:
            collected.extend(_walk_dom_nodes(node.children))
    return collected


# ---------------------------------------------------------------------------
# 1. Registry Metadata (OperatorRegistry + GET /v1/admin/operators?kind=ingest)
# ---------------------------------------------------------------------------


def test_registry_and_admin_api_expose_full_parsing_operator_metadata(isolated_db: Path) -> None:
    """验证 OperatorRegistry 与 GET /v1/admin/operators?kind=ingest 暴露全部 14 个解析算子的完整元数据。"""
    del isolated_db
    isolated_registry = OperatorRegistry()
    ensure_builtin_operators_registered(isolated_registry)

    ingest_specs = isolated_registry.list_specs(kind="ingest")
    ingest_by_id = {spec.op_id: spec for spec in ingest_specs}
    assert set(_EXPECTED_PARSING_OP_IDS).issubset(set(ingest_by_id.keys()))
    assert len(PARSING_OPERATOR_SPECS) == 14

    required_meta_keys = {
        "op_id",
        "kind",
        "input_types",
        "output_type",
        "description",
        "is_write_op",
        "default_params",
        "allowed_params",
        "param_schema",
        "failure_semantics",
        "required_capabilities",
        "resource_budget",
    }
    required_budget_keys = {
        "default_timeout_ms",
        "max_timeout_ms",
        "max_concurrency",
        "max_input_bytes",
        "max_pages",
        "max_window_pages",
        "max_window_pixels",
    }

    for op_id in _EXPECTED_PARSING_OP_IDS:
        meta = ingest_by_id[op_id].to_metadata()
        assert required_meta_keys.issubset(meta.keys())
        assert meta["kind"] == "ingest"
        assert isinstance(meta["input_types"], list)
        assert len(meta["input_types"]) >= 1
        assert isinstance(meta["output_type"], str)
        assert meta["output_type"]
        assert isinstance(meta["allowed_params"], list)
        assert isinstance(meta["param_schema"], dict)
        assert isinstance(meta["failure_semantics"], str)
        assert meta["failure_semantics"]
        assert isinstance(meta["required_capabilities"], list)
        assert required_budget_keys.issubset(meta["resource_budget"].keys())
        assert meta["resource_budget"]["default_timeout_ms"] is not None
        assert meta["resource_budget"]["max_timeout_ms"] >= meta["resource_budget"]["default_timeout_ms"]

    # 校验关键算子特有声明
    for vision_op in ("vision.resolve@1.0.0", "page.resolve@1.0.0"):
        meta = ingest_by_id[vision_op].to_metadata()
        assert meta["required_capabilities"] == ["vision"]
        assert meta["failure_semantics"] == "degrade_or_fail"
        assert meta["resource_budget"]["max_window_pages"] == 32
        assert meta["resource_budget"]["max_window_pixels"] == 64_000_000

    assert ingest_by_id["index.write@1.0.0"].is_write_op is True
    assert ingest_by_id["index.prepare@1.0.0"].input_types == ("dom_ref/v1", "chunk_set/v1")

    # 通过真实 FastAPI GET /v1/admin/operators?kind=ingest 验证 API 契约暴露一致
    app = create_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    with TestClient(app) as client:
        resp = client.get("/v1/admin/operators", params={"kind": "ingest"})
        assert resp.status_code == 200, resp.text
        items = resp.json()["data"]
        api_by_id = {item["op_id"]: item for item in items}
        assert set(_EXPECTED_PARSING_OP_IDS).issubset(set(api_by_id.keys()))
        for op_id in _EXPECTED_PARSING_OP_IDS:
            api_meta = api_by_id[op_id]
            assert api_meta == ingest_by_id[op_id].to_metadata()


# ---------------------------------------------------------------------------
# 2. Compiler Validation (40031, 40032, defaults & digest, all YAML files)
# ---------------------------------------------------------------------------


def _single_text_pipeline(
    *,
    with_params: dict[str, Any] | None = None,
    timeout_ms: int | None = None,
    chunk_with: dict[str, Any] | None = None,
    vision_with: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """构造便于测试参数与超时校验的最小合法入库流水线字典。"""
    decode_node: dict[str, Any] = {
        "id": "decoded",
        "op": "text.decode@1.0.0",
        "from": "input",
    }
    if with_params is not None:
        decode_node["with"] = with_params
    if timeout_ms is not None:
        decode_node["timeout_ms"] = timeout_ms

    nodes: list[dict[str, Any]] = [
        decode_node,
        {"id": "probed", "op": "page.probe@1.0.0", "from": "decoded"},
    ]
    prev_id = "probed"
    if vision_with is not None:
        nodes.append(
            {
                "id": "resolved",
                "op": "vision.resolve@1.0.0",
                "from": "probed",
                "with": vision_with,
            },
        )
        prev_id = "resolved"

    chunk_node: dict[str, Any] = {
        "id": "chunks",
        "op": "chunk.hybrid@1.0.0",
        "from": "repaired",
    }
    if chunk_with is not None:
        chunk_node["with"] = chunk_with

    nodes.extend(
        [
            {"id": "tree", "op": "dom.assemble@1.0.0", "from": prev_id},
            {"id": "repaired", "op": "structure.repair@1.0.0", "from": "tree"},
            chunk_node,
            {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["repaired", "chunks"]},
        ],
    )
    return {
        "kind": "ingest",
        "name": "param-validation-test",
        "version": 1,
        "input": "source_ref/v1",
        "nodes": nodes,
        "output": "bundle",
    }


def test_compiler_rejects_unknown_params_schema_violations_and_timeout_budget(isolated_db: Path) -> None:
    """验证编译器拦截未知参数（40031）、类型/边界/枚举非法（40031）及超时超预算（40032）。"""
    del isolated_db
    registry = ensure_builtin_operators_registered(OperatorRegistry())

    # (a) 未知 with 参数 -> 40031
    with pytest.raises(CustomException) as unknown_exc:
        compile_pipeline(_single_text_pipeline(with_params={"unknown_flag": 1}), registry=registry)
    assert unknown_exc.value.status_code == 400
    assert unknown_exc.value.custom_code == 40031

    # (b) bool 误传给 int 参数 -> 40031（Python isinstance(True, int) 必须被拦截）
    with pytest.raises(CustomException) as bool_int_exc:
        compile_pipeline(_single_text_pipeline(chunk_with={"target_tokens": True}), registry=registry)
    assert bool_int_exc.value.custom_code == 40031

    # (c) 低于 min 约束 -> 40031
    with pytest.raises(CustomException) as min_exc:
        compile_pipeline(_single_text_pipeline(chunk_with={"target_tokens": 16}), registry=registry)
    assert min_exc.value.custom_code == 40031

    # (d) 高于 max 约束 -> 40031
    with pytest.raises(CustomException) as max_exc:
        compile_pipeline(_single_text_pipeline(chunk_with={"target_tokens": 99_999}), registry=registry)
    assert max_exc.value.custom_code == 40031

    # (e) 非法枚举值 -> 40031
    with pytest.raises(CustomException) as enum_exc:
        compile_pipeline(_single_text_pipeline(vision_with={"mixed_missing": "drop_all"}), registry=registry)
    assert enum_exc.value.custom_code == 40031

    # (f) 类型错误（期望 bool 传入 str）-> 40031
    with pytest.raises(CustomException) as type_exc:
        compile_pipeline(_single_text_pipeline(vision_with={"prefer_layout": "yes"}), registry=registry)
    assert type_exc.value.custom_code == 40031

    # (g) timeout_ms 超过算子 resource_budget.max_timeout_ms (60_000) -> 40032
    with pytest.raises(CustomException) as timeout_exc:
        compile_pipeline(_single_text_pipeline(timeout_ms=60_001), registry=registry)
    assert timeout_exc.value.status_code == 400
    assert timeout_exc.value.custom_code == 40032

    # (h) 通过 POST /v1/admin/releases/validate 接口端到端返回 40031 与 40032
    app = create_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    with TestClient(app) as client:
        resp_param = client.post(
            "/v1/admin/releases/validate",
            json={"definition": _single_text_pipeline(with_params={"bogus": 1})},
        )
        assert resp_param.status_code == 400
        assert resp_param.json()["code"] == 40031

        resp_budget = client.post(
            "/v1/admin/releases/validate",
            json={"definition": _single_text_pipeline(timeout_ms=999_999)},
        )
        assert resp_budget.status_code == 400
        assert resp_budget.json()["code"] == 40032


def test_compiler_default_param_merging_digest_determinism_and_all_yaml_files() -> None:
    """验证默认参数合并、确定性摘要一致性及 pipelines/*.yaml 全部模板编译通过。"""
    registry = ensure_builtin_operators_registered(OperatorRegistry())

    implicit_defaults = compile_pipeline(_single_text_pipeline(), registry=registry)
    explicit_defaults = compile_pipeline(
        _single_text_pipeline(
            with_params={
                "max_input_bytes": 104_857_600,
                "encoding_fallback": "gb18030",
            },
            timeout_ms=15_000,
            chunk_with={
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        ),
        registry=registry,
    )
    assert implicit_defaults.compiled_digest == explicit_defaults.compiled_digest
    assert implicit_defaults.nodes["decoded"].params == {
        "max_input_bytes": 104_857_600,
        "encoding_fallback": "gb18030",
    }
    assert implicit_defaults.nodes["decoded"].timeout_ms == 15_000

    modified = compile_pipeline(
        _single_text_pipeline(chunk_with={"target_tokens": 512}),
        registry=registry,
    )
    assert modified.compiled_digest != implicit_defaults.compiled_digest

    # 编译仓库根目录 pipelines/*.yaml 全部文件，并校验与 Python 模板摘要一致
    yaml_files = sorted(_PIPELINES_DIR.glob("*.yaml"))
    assert len(yaml_files) >= 8

    expected_template_parity: dict[str, dict[str, Any]] = {
        "pdf-multimodal.yaml": DEFAULT_PDF_INGEST_PIPELINE,
        "image-vision.yaml": DEFAULT_IMAGE_INGEST_PIPELINE,
        "office-document.yaml": DEFAULT_OFFICE_INGEST_PIPELINE,
        "spreadsheet-table.yaml": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
        "structured-text.yaml": DEFAULT_TEXT_INGEST_PIPELINE,
        "enterprise-hybrid.yaml": DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    }

    compiled_yaml_names: set[str] = set()
    for yaml_path in yaml_files:
        raw_text = yaml_path.read_text(encoding="utf-8")
        parsed = yaml.safe_load(raw_text)
        if parsed.get("kind") == "release":
            assert parsed["name"] == "default-enterprise"
            assert len(parsed["ingest_routes"]) == 17
            for route_target in parsed["ingest_routes"].values():
                base_name = str(route_target).split("@", 1)[0]
                assert base_name in INGEST_PIPELINE_TEMPLATES
            continue

        compiled = compile_pipeline(raw_text, registry=registry)
        compiled_yaml_names.add(yaml_path.name)
        assert len(compiled.compiled_digest) == 64
        if yaml_path.name in expected_template_parity:
            py_compiled = compile_pipeline(expected_template_parity[yaml_path.name], registry=registry)
            assert compiled.compiled_digest == py_compiled.compiled_digest

    assert set(expected_template_parity.keys()).issubset(compiled_yaml_names)
    assert "native-pdf.yaml" in compiled_yaml_names

    # 确认 DEFAULT_RELEASE_DEFINITION 全部 17 条入库路由与检索配置均可编译
    assert len(DEFAULT_RELEASE_DEFINITION["ingest_routes"]) == 17
    for route_def in DEFAULT_RELEASE_DEFINITION["ingest_routes"].values():
        assert compile_pipeline(route_def, registry=registry).kind == "ingest"


# ---------------------------------------------------------------------------
# 3. Direct Handler Isolation Tests & Failure Semantics
# ---------------------------------------------------------------------------


def _default_handlers(**overrides: Any) -> dict[str, Any]:
    """构造用于单算子隔离测试的标准入库处理函数映射表。"""
    kwargs: dict[str, Any] = {
        "doc_title": "企业云平台架构标准",
        "tenant_id": "t-unit",
        "kb_id": "kb-unit",
        "doc_uid": "0194b1a0-0000-7000-8000-000000000001",
        "doc_version": 1,
        "build_uid": "0194b1a0-0000-7000-8000-000000000002",
    }
    kwargs.update(overrides)
    return build_ingest_handlers(**kwargs)


def test_direct_decode_handlers_across_all_families() -> None:
    """隔离调用 pdf/image/office/sheet/text/doc 六类解码算子并校验 UnitStream 契约。"""
    handlers = _default_handlers()

    # 1. pdf.decode@1.0.0（原生 PDF 与 OFD）
    pdf_bytes = _build_binary_pdf_bytes([["# 第1章 总则", "核心服务必须支持灰度发布与快速回滚。"]])
    pdf_stream = handlers["pdf.decode@1.0.0"](
        _make_source("arch.pdf", pdf_bytes, "application/pdf"),
        {},
        {},
    )
    assert isinstance(pdf_stream, UnitStream)
    assert pdf_stream.input_family == "pdf_ofd"
    assert pdf_stream.doc_format == "pdf"
    assert len(pdf_stream.pages) == 1
    assert "灰度发布" in pdf_stream.pages[0].raw_text

    ofd_bytes = _build_ofd_bytes(["OFD 电子档案保存规范", "所有归档文件必须校验哈希完整性。"])
    ofd_stream = handlers["pdf.decode@1.0.0"](
        _make_source("archive.ofd", ofd_bytes, "application/ofd"),
        {},
        {},
    )
    assert ofd_stream.input_family == "pdf_ofd"
    assert ofd_stream.doc_format == "ofd"
    assert "哈希完整性" in ofd_stream.pages[0].raw_text

    # 2. image.decode@1.0.0（单帧 PNG 保留 image_bytes；2 页 TIFF image_bytes 为 None 以区分每页缓存键）
    png_stream = handlers["image.decode@1.0.0"](
        _make_source("scan.png", _MINIMAL_PNG_BYTES, "image/png"),
        {},
        {},
    )
    assert png_stream.input_family == "image"
    assert png_stream.doc_format == "png"
    assert len(png_stream.pages) == 1
    assert png_stream.pages[0].is_scan_page is True
    assert png_stream.pages[0].image_bytes == _MINIMAL_PNG_BYTES

    tiff_bytes = _build_multipage_tiff_bytes(page_count=2)
    tiff_stream = handlers["image.decode@1.0.0"](
        _make_source("multi.tiff", tiff_bytes, "image/tiff"),
        {},
        {},
    )
    assert tiff_stream.input_family == "image"
    assert tiff_stream.doc_format == "tiff"
    assert len(tiff_stream.pages) == 2
    assert all(page.is_scan_page and page.image_bytes is None for page in tiff_stream.pages)

    # 3. office.decode@1.0.0（DOCX 壳套图 + PPTX 演讲备注）
    docx_stream = handlers["office.decode@1.0.0"](
        _make_source("shell.docx", _build_docx_shell_scan_bytes(), "application/octet-stream"),
        {},
        {},
    )
    assert docx_stream.input_family == "office_doc"
    assert docx_stream.doc_format == "docx"
    assert docx_stream.media_count == 1

    pptx_stream = handlers["office.decode@1.0.0"](
        _make_source("deck.pptx", _build_pptx_with_notes_bytes(), "application/octet-stream"),
        {},
        {},
    )
    assert pptx_stream.input_family == "office_doc"
    assert pptx_stream.doc_format == "pptx"
    assert any("INTERNAL_SPEAKER_NOTE_ONLY" in b.text for b in pptx_stream.pages[0].notes_blocks)

    # 4. sheet.decode@1.0.0（XLSX 合并单元格展开 + CSV 行预算截断告警）
    xlsx_stream = handlers["sheet.decode@1.0.0"](
        _make_source("quota.xlsx", _build_xlsx_bytes(), "application/octet-stream"),
        {"max_rows_per_sheet": 3},
        {},
    )
    assert xlsx_stream.input_family == "spreadsheet"
    assert xlsx_stream.doc_format == "xlsx"
    assert any(w["code"] == "SHEET_ROW_BUDGET_TRUNCATED" for w in xlsx_stream.warnings)
    table_block = next(b for b in xlsx_stream.pages[0].blocks if b.kind == "table")
    assert table_block.table_rows is not None
    assert len(table_block.table_rows) == 3

    csv_stream = handlers["sheet.decode@1.0.0"](
        _make_source("sla.csv", "组件,阈值\n网关,99.95%\n索引,99.90%\n".encode(), "text/csv"),
        {},
        {},
    )
    assert csv_stream.input_family == "spreadsheet"
    assert csv_stream.doc_format == "csv"
    assert "99.95%" in csv_stream.pages[0].raw_text

    # 5. text.decode@1.0.0（Markdown + HTML + GB18030 回退）
    gbk_bytes = "# 服务治理手册\n高可用集群支持多活容灾。".encode("gb18030")
    text_stream = handlers["text.decode@1.0.0"](
        _make_source("guide.md", gbk_bytes, "text/markdown"),
        {"encoding_fallback": "gb18030"},
        {},
    )
    assert text_stream.input_family == "markup_text"
    assert text_stream.doc_format == "markdown"
    assert "多活容灾" in text_stream.pages[0].raw_text

    html_stream = handlers["text.decode@1.0.0"](
        _make_source("spec.html", b"<html><body><h1>API Spec</h1><p>Rate limit is 1000 rps.</p></body></html>", "text/html"),
        {},
        {},
    )
    assert html_stream.input_family == "markup_text"
    assert html_stream.doc_format == "html"
    assert "Rate limit is 1000 rps." in html_stream.pages[0].raw_text

    # 6. doc.decode@1.0.0（通用自动派发跨全部 5 族）
    for src, expected_family in (
        (_make_source("a.pdf", pdf_bytes), "pdf_ofd"),
        (_make_source("b.png", _MINIMAL_PNG_BYTES), "image"),
        (_make_source("c.pptx", _build_pptx_with_notes_bytes()), "office_doc"),
        (_make_source("d.xlsx", _build_xlsx_bytes()), "spreadsheet"),
        (_make_source("e.md", b"# Hello\nWorld"), "markup_text"),
    ):
        uni_stream = handlers["doc.decode@1.0.0"](src, {}, {})
        assert uni_stream.input_family == expected_family


def test_direct_probe_vision_dom_assemble_without_double_vision_call() -> None:
    """隔离测试 page.probe、vision.resolve/page.resolve 与 dom.assemble，确保不会重复调用视觉提供方。"""
    vision_calls: list[tuple[int, str, str]] = []

    async def _fake_vision(page_no: int, page_bytes: bytes, page_mime: str) -> VisionResolvedPage | None:
        vision_calls.append((page_no, hashlib.sha256(page_bytes).hexdigest(), page_mime))
        return VisionResolvedPage(
            page_no=page_no,
            text=f"# 第{page_no}页视觉识别\n扫描识别正文 OCR-TOKEN-P{page_no}。",
            tables=[[["字段", "数值"], [f"Key-{page_no}", "OK"]]],
            bbox_precision=BBoxPrecision.PAGE_ANCHOR,
            degraded=(page_no == 3),
            provider_kind="paddleocr" if page_no != 3 else "qwen_vlm",
            cached=(page_no == 2),
        )

    handlers = _default_handlers(
        vision_resolver=_fake_vision,
        caller_tags=["org_domain:平台工程", "合规基线"],
    )
    source = _make_source("mixed.pdf", b"%PDF-1.4\n%%EOF", "application/pdf")
    stream = UnitStream(
        source=source,
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=[
            UnitPage(page_no=1, raw_text="# 第1章 总则\n正常数字页正文内容，无乱码特征。"),
            UnitPage(page_no=2, raw_text="", is_scan_page=True),
            UnitPage(page_no=3, raw_text="乱码内容\ufffd\ufffd\ufffd\ufffd\ufffd(cid:99)(cid:100)"),
        ],
    )

    ctx: dict[str, Any] = {}
    probed = handlers["page.probe@1.0.0"](stream, {}, ctx)
    assert probed.probed is True
    assert ctx["_probe_metrics"] == {
        "total_pages": 3,
        "digital_pages": 1,
        "scan_pages": 1,
        "garbled_pages": 1,
    }
    assert probed.pages[0].probe is not None
    assert probed.pages[0].probe.needs_vision is False
    assert probed.pages[1].probe is not None
    assert probed.pages[1].probe.needs_vision is True
    assert probed.pages[2].probe is not None
    assert probed.pages[2].probe.is_garbled is True

    # 通过 page.resolve@1.0.0（vision.resolve 协议别名）解析页 2 与页 3，透传未篡改的原始字节流
    resolved = asyncio.run(handlers["page.resolve@1.0.0"](probed, {"window_pages": 16}, ctx))
    assert resolved.vision_resolved is True
    assert len(vision_calls) == 2
    assert [call[0] for call in vision_calls] == [2, 3]
    expected_sha = hashlib.sha256(source.raw_bytes).hexdigest()
    assert vision_calls[0][1] == expected_sha
    assert vision_calls[1][1] == expected_sha
    assert ctx["_vision_metrics"] == {
        "vision_pages_total": 2,
        "resolved_pages": 2,
        "provider_calls": 2,
        "cache_hits": 1,
        "degraded_pages": 1,
        "skipped_pages": 0,
        "window_count": 1,
        "resumed_skipped_windows": 0,
    }
    assert any(w["code"] == "VISION_DEGRADED" and w["page_no"] == 3 for w in resolved.warnings)

    # dom.assemble@1.0.0 不应再次调用 vision_resolver
    dom = asyncio.run(handlers["dom.assemble@1.0.0"](resolved, {"extract_relations": True, "extract_rule_tags": True}, ctx))
    assert isinstance(dom, UnifiedDOM)
    assert len(vision_calls) == 2
    assert "平台工程" in dom.tags.get("org_domain", [])
    assert "合规基线" in dom.tags.get("org_domain", [])
    all_dom_text = "\n".join(node.text for node in _walk_dom_nodes(dom.root_nodes))
    assert "OCR-TOKEN-P2" in all_dom_text
    assert "OCR-TOKEN-P3" in all_dom_text
    assert "Key-2" in all_dom_text


def test_direct_structure_repair_chunk_index_prepare_and_write() -> None:
    """隔离测试 structure.repair（四项结构修复）、chunk.hybrid、index.prepare 与 index.write。"""
    handlers = _default_handlers()

    # 构造包含：3 页重复页眉/页脚、跨页续表、未拆分 KV+明细表、跳级标题 的 UnifiedDOM
    dom = UnifiedDOM(
        doc_title="企业研发管理规范",
        std_series_key="ENT_STD_100",
        std_year=2026,
        is_draft=False,
        root_nodes=[
            # 跳级根标题 level=3 -> 应归一化为 1
            DOMNode(
                node_id="n1",
                parent_id=None,
                kind="heading",
                title="第一章 总则",
                text="",
                level=3,
                page_no=1,
                children=[
                    # 跳级子标题 level=4 -> 应归一化为 2
                    DOMNode(
                        node_id="n2",
                        parent_id="n1",
                        kind="heading",
                        title="1.1 适用范围",
                        text="",
                        level=4,
                        page_no=1,
                        children=[
                            # 单行重复页眉（第 1 页）
                            DOMNode(
                                node_id="n3",
                                parent_id="n2",
                                kind="paragraph",
                                title="",
                                text="企业研发管理规范 第1页",
                                level=3,
                                page_no=1,
                            ),
                            # 含首尾重复页脚的多行段落（第 1 页）
                            DOMNode(
                                node_id="n4",
                                parent_id="n2",
                                kind="paragraph",
                                title="",
                                text="核心系统发布前必须通过自动化安全基线扫描。\n内部公开 机密等级-1",
                                level=3,
                                page_no=1,
                            ),
                            # 未拆分 KV + 明细表（第 1 页）
                            DOMNode(
                                node_id="n5",
                                parent_id="n2",
                                kind="table",
                                title="变更审批表",
                                text="",
                                level=3,
                                page_no=1,
                                table_rows=[
                                    ["审批单号", "CHG-2026-001"],
                                    ["负责人", "架构委员会"],
                                    ["模块", "阈值", "说明"],
                                    ["网关", "120ms", "P99上限"],
                                    ["检索", "80ms", "P99上限"],
                                ],
                            ),
                            # 第 2 页重复页眉 + 续表（同表头）+ 重复页脚
                            DOMNode(
                                node_id="n6",
                                parent_id="n2",
                                kind="paragraph",
                                title="",
                                text="企业研发管理规范 第2页",
                                level=3,
                                page_no=2,
                            ),
                            DOMNode(
                                node_id="n7",
                                parent_id="n2",
                                kind="table",
                                title="续表 变更审批表",
                                text="",
                                level=3,
                                page_no=2,
                                table_rows=[
                                    ["模块", "阈值", "说明"],
                                    ["存储", "50ms", "写入延迟"],
                                ],
                            ),
                            DOMNode(
                                node_id="n8",
                                parent_id="n2",
                                kind="paragraph",
                                title="",
                                text="内部公开 机密等级-2",
                                level=3,
                                page_no=2,
                            ),
                            # 第 3 页重复页眉 + 重复页脚
                            DOMNode(
                                node_id="n9",
                                parent_id="n2",
                                kind="paragraph",
                                title="",
                                text="企业研发管理规范 第3页",
                                level=3,
                                page_no=3,
                            ),
                            DOMNode(
                                node_id="n10",
                                parent_id="n2",
                                kind="paragraph",
                                title="",
                                text="所有生产变更均需保留完整审计日志。\n内部公开 机密等级-3",
                                level=3,
                                page_no=3,
                            ),
                        ],
                    ),
                ],
            ),
        ],
    )

    ctx: dict[str, Any] = {
        "_probe_metrics": {"total_pages": 3, "digital_pages": 3, "scan_pages": 0, "garbled_pages": 0},
        "_vision_metrics": {"vision_pages_total": 0, "resolved_pages": 0, "provider_calls": 0},
    }
    repaired = handlers["structure.repair@1.0.0"](
        dom,
        {
            "demote_running_furniture": True,
            "furniture_min_repeat_pages": 3,
            "stitch_cross_page_tables": True,
            "split_kv_headers": True,
            "normalize_heading_levels": True,
        },
        ctx,
    )

    # 1. 验证 _repair_metrics 全部 4 项修复均生效
    assert ctx["_repair_metrics"]["furniture_demoted"] == 6
    assert ctx["_repair_metrics"]["kv_split_tables"] == 1
    assert ctx["_repair_metrics"]["stitched_tables"] == 1
    assert ctx["_repair_metrics"]["normalized_headings"] == 2

    flat_nodes = _walk_dom_nodes(repaired.root_nodes)
    furniture_nodes = [n for n in flat_nodes if n.layer == ContentLayer.FURNITURE]
    assert len(furniture_nodes) == 6
    assert any("企业研发管理规范 第1页" in n.text for n in furniture_nodes)
    assert any("内部公开 机密等级-1" in n.text for n in furniture_nodes)

    # 2. 验证标题层级归一化
    h1 = next(n for n in flat_nodes if n.node_id == "n1")
    h2 = next(n for n in flat_nodes if n.node_id == "n2")
    assert h1.level == 1
    assert h2.level == 2

    # 3. 验证 KV 拆分 + 跨页续表拼接（n7 已合入 n5 且去重重复表头）
    tables = [n for n in flat_nodes if n.kind == "table"]
    assert len(tables) == 1
    merged_table = tables[0]
    assert merged_table.kv_header == {"审批单号": "CHG-2026-001", "负责人": "架构委员会"}
    assert merged_table.table_rows == [
        ["模块", "阈值", "说明"],
        ["网关", "120ms", "P99上限"],
        ["检索", "80ms", "P99上限"],
        ["存储", "50ms", "写入延迟"],
    ]

    # 4. chunk.hybrid@1.0.0 排除 FURNITURE 并包含 KV 上下文与续表行
    chunks: list[ChunkRecord] = asyncio.run(
        handlers["chunk.hybrid@1.0.0"](repaired, {"target_tokens": 640, "max_table_rows_per_chunk": 12}, ctx),
    )
    assert len(chunks) >= 2
    joined_chunks = "\n".join(c.chunk_text for c in chunks)
    assert "企业研发管理规范 第1页" not in joined_chunks
    assert "内部公开 机密等级-" not in joined_chunks
    assert "CHG-2026-001" in joined_chunks
    assert "写入延迟" in joined_chunks

    # 5. index.prepare@1.0.0 产出确定性 IndexBundle 并嵌入算子指标
    bundle = handlers["index.prepare@1.0.0"]([repaired, chunks], {}, ctx)
    assert isinstance(bundle, IndexBundle)
    assert bundle.write_prepared is False
    assert bundle.chunk_count == len(chunks)
    assert bundle.total_tokens == repaired.total_tokens
    assert len(bundle.bundle_sha256) == 64
    assert bundle["dom"] is repaired
    assert bundle.get("operator_metrics")["repair"] == ctx["_repair_metrics"]
    assert bundle.get("operator_metrics")["probe"] == ctx["_probe_metrics"]
    assert bundle.get("operator_metrics")["vision"] == ctx["_vision_metrics"]

    # 同输入重复打包 SHA-256 确定性一致
    bundle_repeat = handlers["index.prepare@1.0.0"]([repaired, chunks], {}, ctx)
    assert bundle_repeat.bundle_sha256 == bundle.bundle_sha256

    # 6. index.write@1.0.0 标记 write_prepared=True
    receipt = handlers["index.write@1.0.0"](bundle, {}, ctx)
    assert isinstance(receipt, IndexBundle)
    assert receipt.write_prepared is True
    assert receipt.bundle_sha256 == bundle.bundle_sha256


def test_direct_handler_failure_semantics_and_mixed_scan_allow_partial() -> None:
    """验证解析失败语义（40030/41301/42202/42203/42204/42201/42205）与 allow_partial NodeVisionSkip。"""
    handlers = _default_handlers(vision_resolver=None, vision_policy="strict")

    # 40030 空内容
    with pytest.raises(CustomException) as empty_exc:
        handlers["text.decode@1.0.0"](_make_source("empty.md", b""), {}, {})
    assert empty_exc.value.status_code == 400
    assert empty_exc.value.custom_code == 40030

    # 41301 超字节预算 & 超页数预算
    with pytest.raises(CustomException) as oversize_bytes_exc:
        handlers["text.decode@1.0.0"](_make_source("big.txt", b"a" * 128), {"max_input_bytes": 64}, {})
    assert oversize_bytes_exc.value.status_code == 413
    assert oversize_bytes_exc.value.custom_code == 41301

    two_page_tiff = _build_multipage_tiff_bytes(page_count=2)
    with pytest.raises(CustomException) as oversize_pages_exc:
        handlers["image.decode@1.0.0"](_make_source("multi.tiff", two_page_tiff, "image/tiff"), {"max_pages": 1}, {})
    assert oversize_pages_exc.value.status_code == 413
    assert oversize_pages_exc.value.custom_code == 41301

    # 42202 加密 PDF
    encrypted_pdf = _build_binary_pdf_bytes([["Secret"]], encrypted=True)
    with pytest.raises(CustomException) as enc_exc:
        handlers["pdf.decode@1.0.0"](_make_source("enc.pdf", encrypted_pdf, "application/pdf"), {}, {})
    assert enc_exc.value.status_code == 422
    assert enc_exc.value.custom_code == 42202

    # 42203 Zip Slip 路径穿越
    zip_slip_bytes = _build_zip_bytes(
        {
            "word/document.xml": "<w:document xmlns:w='http://schemas.openxmlformats.org/wordprocessingml/2006/main'/>",
            "../../etc/passwd": "root:x:0:0",
        },
    )
    with pytest.raises(CustomException) as slip_exc:
        handlers["office.decode@1.0.0"](_make_source("evil.docx", zip_slip_bytes), {}, {})
    assert slip_exc.value.status_code == 422
    assert slip_exc.value.custom_code == 42203

    # 42204 损坏 PDF 与损坏 PNG
    with pytest.raises(CustomException) as corrupt_pdf_exc:
        handlers["pdf.decode@1.0.0"](_make_source("broken.pdf", b"not-a-pdf-at-all", "application/pdf"), {}, {})
    assert corrupt_pdf_exc.value.status_code == 422
    assert corrupt_pdf_exc.value.custom_code == 42204

    with pytest.raises(CustomException) as corrupt_png_exc:
        handlers["image.decode@1.0.0"](_make_source("broken.png", b"\x89PNG-short", "image/png"), {}, {})
    assert corrupt_png_exc.value.status_code == 422
    assert corrupt_png_exc.value.custom_code == 42204

    # 42201 纯扫描文档无视觉提供方
    pure_scan_pdf = _build_binary_pdf_bytes([None])
    scan_stream = handlers["pdf.decode@1.0.0"](_make_source("scan.pdf", pure_scan_pdf, "application/pdf"), {}, {})
    scan_probed = handlers["page.probe@1.0.0"](scan_stream, {}, {})
    with pytest.raises(CustomException) as no_vision_exc:
        asyncio.run(handlers["vision.resolve@1.0.0"](scan_probed, {}, {}))
    assert no_vision_exc.value.status_code == 422
    assert no_vision_exc.value.custom_code == 42201

    # 42205 混合扫描文档在 strict 模式下拒收
    mixed_pdf = _build_binary_pdf_bytes([["# 第1章 数字页", "原生可提取正文内容"], None])
    mixed_stream = handlers["pdf.decode@1.0.0"](_make_source("mixed.pdf", mixed_pdf, "application/pdf"), {}, {})
    mixed_probed = handlers["page.probe@1.0.0"](mixed_stream, {}, {})
    with pytest.raises(CustomException) as strict_mixed_exc:
        asyncio.run(handlers["vision.resolve@1.0.0"](mixed_probed, {"mixed_missing": "strict"}, {}))
    assert strict_mixed_exc.value.status_code == 422
    assert strict_mixed_exc.value.custom_code == 42205

    # allow_partial 模式下跳过扫描页并在 dom.assemble 中插入 NodeVisionSkip 占位节点
    partial_handlers = _default_handlers(vision_resolver=None, vision_policy="allow_partial")
    partial_ctx: dict[str, Any] = {"vision_policy": "allow_partial"}
    partial_stream = partial_handlers["pdf.decode@1.0.0"](_make_source("mixed.pdf", mixed_pdf, "application/pdf"), {}, partial_ctx)
    partial_probed = partial_handlers["page.probe@1.0.0"](partial_stream, {}, partial_ctx)
    partial_resolved = asyncio.run(
        partial_handlers["vision.resolve@1.0.0"](partial_probed, {"mixed_missing": "allow_partial"}, partial_ctx),
    )
    assert partial_resolved.pages[1].vision_skipped is True
    assert partial_ctx["_vision_metrics"]["skipped_pages"] == 1
    assert any(w["code"] == "PARTIAL_VISION_SKIPPED" for w in partial_resolved.warnings)

    partial_dom = asyncio.run(partial_handlers["dom.assemble@1.0.0"](partial_resolved, {}, partial_ctx))
    flat_nodes = _walk_dom_nodes(partial_dom.root_nodes)
    assert any(node.kind == "NodeVisionSkip" and node.page_no == 2 for node in flat_nodes)
    assert any(w["code"] == "VISION_SKIP_PAGE" and w["page_no"] == 2 for w in partial_dom.warnings)


def test_execute_pipeline_propagates_metrics_and_summarizes_unit_stream_and_bundle() -> None:
    """验证 execute_pipeline 正确回写 _ 前缀算子指标并在 PipelineStageTrace 中记录结构化摘要。"""
    registry = ensure_builtin_operators_registered(OperatorRegistry())
    compiled = compile_pipeline(DEFAULT_TEXT_INGEST_PIPELINE, registry=registry)
    handlers = _default_handlers()
    source = _make_source("note.md", "# 第1章 摘要验证\n执行器应完整回写阶段摘要与指标。".encode(), "text/markdown")

    exec_ctx: dict[str, Any] = {"tenant_id": "t-unit"}
    bundle, traces = asyncio.run(
        execute_pipeline(
            compiled=compiled,
            initial_input=source,
            handlers=handlers,
            context=exec_ctx,
        ),
    )
    assert isinstance(bundle, IndexBundle)
    assert "_probe_metrics" in exec_ctx
    assert "_repair_metrics" in exec_ctx
    trace_by_op = {trace.op: trace for trace in traces}
    assert trace_by_op["text.decode@1.0.0"].detail["schema_version"] == "unit_stream/v1"
    assert trace_by_op["dom.assemble@1.0.0"].detail["schema_version"] == "dom_ref/v1"
    assert trace_by_op["index.prepare@1.0.0"].detail["schema_version"] == "index_bundle/v1"
