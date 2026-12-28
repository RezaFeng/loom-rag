# -*- coding: utf-8 -*-
"""PR14 测试替身包：仅限 tests/ 使用的内存 OpenSearch 与确定性 Embedding 网关替身。"""

from tests.fakes.docpack_helper import index_test_chunks, write_test_docpack
from tests.fakes.embedding_fake import DeterministicEmbeddingGateway, deterministic_unit_vector
from tests.fakes.opensearch_fake import InMemoryOpenSearchGateway
from tests.fakes.vision_fake import (
    FakeMineruClient,
    build_scanned_pdf_bytes,
    decode_paddle_payload_page_count,
    paddle_block,
    paddle_layout_response,
    scanned_page_no_from_image,
)

__all__ = [
    "DeterministicEmbeddingGateway",
    "FakeMineruClient",
    "InMemoryOpenSearchGateway",
    "build_scanned_pdf_bytes",
    "decode_paddle_payload_page_count",
    "deterministic_unit_vector",
    "index_test_chunks",
    "paddle_block",
    "paddle_layout_response",
    "scanned_page_no_from_image",
    "write_test_docpack",
]
