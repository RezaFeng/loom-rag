"""Unit tests for the unseen scanned/degraded document generalization benchmark harness."""

from __future__ import annotations

import json

from scripts.benchmarks.colab_flagship import run_unseen_scanned_generalization as unseen_mod


def test_funsd_reading_order_reconstructs_geometric_lines_from_entity_order() -> None:
    """Entity-ordered FUNSD words are grouped into top-to-bottom, left-to-right reading lines."""
    words = ["DATE:", "1998-12-10", "Fax:", "614-466-5087", "TO:", "Attorney"]
    bboxes = [
        [130, 400, 190, 420],
        [210, 402, 320, 421],
        [330, 84, 365, 100],
        [375, 82, 470, 100],
        [135, 345, 175, 362],
        [190, 344, 290, 362],
    ]
    text, tokens = unseen_mod.reconstruct_funsd_reading_order(words, bboxes)
    assert text.splitlines() == [
        "Fax: 614-466-5087",
        "TO: Attorney",
        "DATE: 1998-12-10",
    ]
    assert tokens == ["fax", "614", "466", "5087", "to", "attorney", "date", "1998", "12", "10"]
    wf = unseen_mod.word_f1_rec(text, "TO: Attorney\nFax: 614-466-5087\nDATE: 1998-12-10")
    assert wf == {"word_recall": 1.0, "word_precision": 1.0, "word_f1": 1.0}


def test_omni_filter_excludes_captcha_and_allows_photo_tables() -> None:
    """CAPTCHA samples are strictly rejected while PHOTO/LOW_QUALITY docs and tables are accepted."""
    ok_captcha, fmt, _ = unseen_mod.is_allowed_omni_sample(json.dumps({"format": "CAPTCHA", "documentQuality": "PHOTO"}))
    assert not ok_captcha
    assert fmt == "CAPTCHA"

    ok_clean, _, _ = unseen_mod.is_allowed_omni_sample(json.dumps({"format": "TABLE", "documentQuality": "CLEAN"}))
    assert not ok_clean

    ok_photo_tbl, fmt_t, qual_t = unseen_mod.is_allowed_omni_sample(json.dumps({"format": "SCANNED_TABLE ", "documentQuality": "LOW_QUALITY"}))
    assert ok_photo_tbl
    assert fmt_t == "SCANNED_TABLE"
    assert qual_t == "LOW_QUALITY"


def test_markdown_to_gt_views_converts_pipe_table_to_canonical_html() -> None:
    """JSON-quoted Markdown with a pipe table splits cleanly into body text, all text, and HTML table."""
    raw_md = json.dumps("# Summary\n\n| Metric | Value |\n|---|---|\n| **Revenue** | 120 |\n| Margin | 25% |\n\nTotal confirmed.")
    unwrapped = unseen_mod.unwrap_markdown_literal(raw_md)
    views = unseen_mod.markdown_to_gt_views(unwrapped)
    assert views["gt_body_text"] == "Summary\nTotal confirmed."
    assert len(views["gt_tables"]) == 1
    assert views["gt_tables"][0] == (
        "<table><tr><th>Metric</th><th>Value</th></tr><tr><td>Revenue</td><td>120</td></tr><tr><td>Margin</td><td>25%</td></tr></table>"
    )
    assert "Revenue 120" in views["gt_all_content_text"]


def test_select_disjoint_real5_excludes_locked_source_ids_and_prioritizes_zh_tables() -> None:
    """Held-out Real5 selection enforces zero overlap with S8a/S8b and prefers non-PPT2PDF Chinese/table pages."""
    gt_by_name = {
        "locked_slide.png": {
            "page_info": {"image_path": "locked_slide.png", "page_attribute": {"data_source": "PPT2PDF", "language": "english"}},
            "layout_dets": [{"category_type": "text_block", "text": "slide"}],
        },
        "en_slide.png": {
            "page_info": {"image_path": "en_slide.png", "page_attribute": {"data_source": "PPT2PDF", "language": "english"}},
            "layout_dets": [{"category_type": "text_block", "text": "english slide"}],
        },
        "zh_news_tbl.png": {
            "page_info": {"image_path": "zh_news_tbl.png", "page_attribute": {"data_source": "newspaper", "language": "simplified_chinese"}},
            "layout_dets": [{"category_type": "table", "html": "<table><tr><td>A</td></tr></table>"}],
        },
    }
    files = [
        "Real5-OmniDocBench-Scanning/locked_slide.png",
        "Real5-OmniDocBench-Scanning/en_slide.png",
        "Real5-OmniDocBench-Scanning/zh_news_tbl.png",
    ]
    picked = unseen_mod.select_disjoint_real5_candidates(files, gt_by_name, excluded_source_ids={"locked_slide"}, per_cat=1)
    assert len(picked) == 1
    assert picked[0]["source_page_id"] == "zh_news_tbl"
    assert picked[0]["category"] == "Scanning"
