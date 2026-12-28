# -*- coding: utf-8 -*-
"""控制台动态持久化端点的端到端 API 回归测试。"""

import asyncio
from pathlib import Path

import httpx

from app.tasks.ingest_tasks import execute_ingest_job
from tests.ingest_support import create_ingest_app

app = create_ingest_app()


def test_console_dynamic_endpoints_roundtrip(isolated_db: Path) -> None:
    """验证知识库、目录、文档列表/标签/重解析、发布回滚、血缘墓碑、本体抽取、监控与凭证全链路闭环。"""
    del isolated_db

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 创建与列出知识库工作空间
            r_create_kb = await client.post(
                "/v1/admin/kbs",
                json={
                    "name": "企业合规动态测试库",
                    "template_name": "制度标准解析模板",
                    "embedding_model": "sparse_local_v1",
                    "ontology_enabled": True,
                },
            )
            assert r_create_kb.status_code == 201, r_create_kb.text
            kb_id = r_create_kb.json()["data"]["kb_id"]
            headers = {"X-KB-ID": kb_id}

            r_kbs = await client.get("/v1/admin/kbs")
            assert r_kbs.status_code == 200, r_kbs.text
            assert any(item["kb_id"] == kb_id and item["name"] == "企业合规动态测试库" for item in r_kbs.json()["data"])

            # 2. 目录树持久化读写
            dirs_payload = [{"id": "dir-sec", "kbId": kb_id, "parentId": None, "name": "安全规范", "defaultTags": ["信息安全"], "children": []}]
            r_put_dir = await client.put(f"/v1/admin/kbs/{kb_id}/directories", headers=headers, json={"directories": dirs_payload})
            assert r_put_dir.status_code == 200, r_put_dir.text
            r_get_dir = await client.get(f"/v1/admin/kbs/{kb_id}/directories", headers=headers)
            assert r_get_dir.status_code == 200
            assert r_get_dir.json()["data"][0]["name"] == "安全规范"

            # 3. 文档上传、列表（含 all_kbs）、标签编辑与强制重解析
            r_doc = await client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=headers,
                json={
                    "title": "ENT-SEC-2026-001 生产权限审批制度.md",
                    "content": "# 第1章 访问控制\nL3 核心管理账号必须每月复核一次，且须经双人审批后方可导出敏感数据。",
                    "mime_type": "text/markdown",
                    "caller_tags": ["信息安全"],
                    "directory_id": "dir-sec",
                },
            )
            assert r_doc.status_code == 200, r_doc.text
            doc_uid = r_doc.json()["data"]["doc_uid"]

            r_docs = await client.get("/v1/documents?all_kbs=true", headers=headers)
            assert r_docs.status_code == 200, r_docs.text
            records = r_docs.json()["data"]["records"]
            matched = next(rec for rec in records if rec["doc_uid"] == doc_uid)
            assert matched["directory_id"] == "dir-sec"
            assert matched["chunk_count"] >= 1

            r_meta = await client.patch(
                f"/v1/documents/{doc_uid}/metadata",
                headers=headers,
                json={"tags": ["信息安全", "权限审批"], "directory_id": "dir-sec"},
            )
            assert r_meta.status_code == 200, r_meta.text
            assert "权限审批" in r_meta.json()["data"]["tags"]

            r_reparse = await client.post(f"/v1/documents/{doc_uid}/reparse?wait_timeout_ms=10000", headers=headers)
            assert r_reparse.status_code == 200, r_reparse.text
            assert r_reparse.json()["data"]["active_version"] >= 2

            # 4. 发布版本历史与原子切换/回滚
            r_rels = await client.get(f"/v1/admin/kbs/{kb_id}/releases", headers=headers)
            assert r_rels.status_code == 200, r_rels.text
            first_release = r_rels.json()["data"]["active_release_code"]
            r_act = await client.post(f"/v1/admin/kbs/{kb_id}/releases/{first_release}/activate", headers=headers)
            assert r_act.status_code == 200, r_act.text

            # 5. 标签编辑与删除
            r_pool = await client.get("/v1/admin/tags/pool", headers=headers)
            assert r_pool.status_code == 200
            assert len(r_pool.json()["data"]["tags"]) >= 1
            tag_id = r_pool.json()["data"]["tags"][0]["id"]
            r_edit_tag = await client.patch(
                f"/v1/admin/tags/{tag_id}",
                headers=headers,
                json={"aliases": ["权限治理", "ACL"]},
            )
            assert r_edit_tag.status_code == 200
            assert "ACL" in r_edit_tag.json()["data"]["aliases"]
            r_del_tag = await client.delete(f"/v1/admin/tags/{tag_id}", headers=headers)
            assert r_del_tag.status_code == 200
            assert r_del_tag.json()["data"]["deleted"] is True

            # 6. 血缘墓碑登记、查询与删除
            r_tm = await client.post(
                "/v1/admin/tombstones",
                headers=headers,
                json={
                    "target_std_key": "ENT-SEC-2020-001",
                    "declared_by_doc_uid": doc_uid,
                    "rel_type": "SUPERSEDES",
                    "abolish_matching_docs": True,
                },
            )
            assert r_tm.status_code == 201, r_tm.text
            tm_id = r_tm.json()["data"]["id"]

            r_lin = await client.get("/v1/admin/lineage", headers=headers)
            assert r_lin.status_code == 200
            assert any(t["id"] == tm_id for t in r_lin.json()["data"]["tombstones"])

            r_del_tm = await client.delete(f"/v1/admin/tombstones/{tm_id}", headers=headers)
            assert r_del_tm.status_code == 200
            assert r_del_tm.json()["data"]["deleted"] is True

            # 7. 从文档自动抽取本体候选规则
            r_ext = await client.post("/v1/ontology/extract", headers=headers, json={"max_rules": 10})
            assert r_ext.status_code == 200, r_ext.text
            assert r_ext.json()["data"]["created_assertions"] >= 1

            # 8. 系统监控总览、QoS 动态策略与接入凭证持久化
            r_mon = await client.get("/v1/admin/monitor/overview", headers=headers)
            assert r_mon.status_code == 200, r_mon.text
            assert r_mon.json()["data"]["total_engine_count"] == 4
            assert len(r_mon.json()["data"]["activity"]) >= 1

            r_qos = await client.post(
                "/v1/admin/qos/policy",
                headers=headers,
                json={"day_bulk_quota": 6, "night_bulk_quota": 32, "pause_bulk": True},
            )
            assert r_qos.status_code == 200, r_qos.text
            assert r_qos.json()["data"]["runtime_policy"]["pause_bulk"] is True

            r_cred = await client.post("/v1/admin/credentials", headers=headers, json={"name": "Dify 生产接入"})
            assert r_cred.status_code == 201, r_cred.text
            cred_id = r_cred.json()["data"]["id"]
            r_creds = await client.get("/v1/admin/credentials", headers=headers)
            assert r_creds.status_code == 200
            assert any(c["id"] == cred_id for c in r_creds.json()["data"])
            r_rev = await client.delete(f"/v1/admin/credentials/{cred_id}", headers=headers)
            assert r_rev.status_code == 200
            assert r_rev.json()["data"]["revoked"] is True

            # 9. 二进制 multipart/form-data 流式上传与独立消费者回放
            r_upload = await client.post(
                "/v1/documents/upload?wait_timeout_ms=10000",
                headers=headers,
                files={"file": ("multipart-policy.md", "# 二进制直传规范\n测试流式表单上传并自动解析切块。".encode(), "text/markdown")},
                data={"vision_policy": "strict", "caller_tags_json": '["直传验证"]'},
            )
            assert r_upload.status_code == 200, r_upload.text
            upload_data = r_upload.json()["data"]
            assert upload_data["ingest_status"] == "COMPLETED"
            assert upload_data["chunk_count"] >= 1

            # 10. 异步 202 排队文档由显式 Worker 任务入口执行并完成激活（API 不再后台接管）

            r_queued = await client.post(
                "/v1/documents/upload?wait_timeout_ms=0",
                headers=headers,
                files={"file": ("async-resume-doc.md", "# 异步续跑文档\n验证显式 Worker 执行入库任务并完成激活。".encode(), "text/markdown")},
            )
            assert r_queued.status_code == 202, r_queued.text
            queued_doc_uid = r_queued.json()["data"]["doc_uid"]
            queued_run_uid = r_queued.json()["data"]["run_uid"]
            worker_res = await execute_ingest_job(
                "default-tenant",
                kb_id,
                queued_doc_uid,
                queued_run_uid,
                settings=app.state.settings,
                storage_client=getattr(app.state, "rustfs_client", None),
                opensearch_gateway=app.state.opensearch_gateway,
                model_gateway=app.state.model_gateway,
            )
            assert worker_res["status"] == "completed"

            r_detail = await client.get(f"/v1/documents/{queued_doc_uid}", headers=headers)
            assert r_detail.status_code == 200, r_detail.text
            detail_payload = r_detail.json()["data"]
            assert detail_payload["ingest_status"] == "COMPLETED"
            assert detail_payload["active_version"] >= 1
            assert detail_payload["pipeline_name"]
            assert len(detail_payload["operator_traces"]) >= 3

            r_raw = await client.get(f"/v1/documents/{queued_doc_uid}/raw", headers=headers)
            assert r_raw.status_code == 200
            assert "异步续跑文档".encode() in r_raw.content

    asyncio.run(_run())


def test_pdfium_cid_mojibake_preference_and_line_coalescing() -> None:
    """验证中文 CID PDF 优先采用 PDFium 清晰中文文本并按视觉行合并字符级 BBox。"""
    from app.documents.decoders import _coalesce_pdfium_line_items, _should_prefer_pdfium_text

    garbled_pike = "\x00ü\x04Ý\x08n\x10Ã\x0e£\x0eÀ" * 80
    clean_pdfium = "集团安监〔2024〕21号附件2\n现场作业违章扣分通用条款（2024版）\n无票作业"
    assert _should_prefer_pdfium_text(clean_pdfium, garbled_pike) is True

    merged = _coalesce_pdfium_line_items(
        [
            {"text": "现", "bbox": [100, 200, 116, 224]},
            {"text": "场", "bbox": [118, 200, 134, 224]},
            {"text": "作", "bbox": [136, 201, 152, 224]},
            {"text": "业", "bbox": [154, 200, 170, 224]},
            {"text": "A01", "bbox": [260, 200, 290, 224]},
            {"text": "下一行", "bbox": [100, 260, 160, 284]},
        ],
    )
    assert len(merged) == 2
    assert merged[0]["text"] == "现场作业 A01"
    assert merged[0]["bbox"] == [100, 200, 290, 224]
    assert merged[1]["text"] == "下一行"
