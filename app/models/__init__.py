# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:06:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""ORM 模型包入口，新增业务模型后必须在此显式导入并加入 __all__。"""

from app.models.access import KbAuditLog, KbCredential
from app.models.catalog import KbCatalog, KbDirectory
from app.models.document import (
    KbActivePointer,
    KbBulkAdmission,
    KbChunkEvidence,
    KbDocBuild,
    KbDocTree,
    KbDocument,
    KbDocVersion,
    KbIngestRun,
    KbIngestSubmission,
)
from app.models.lineage import KbDocReference
from app.models.ontology import (
    KbConcept,
    KbEntity,
    KbOntologyAudit,
    KbOntologyGoldenCase,
    KbOntologyLink,
    KbOntologyModule,
    KbOntologyProcess,
    KbOntologyRule,
)
from app.models.operations import KbQosPolicy
from app.models.outbox import KbOutboxEvent
from app.models.raw_object import KbRawObject
from app.models.release import KbBinding, KbRelease
from app.models.taxonomy import KbTableMeta

__all__ = [
    "KbActivePointer",
    "KbAuditLog",
    "KbBinding",
    "KbBulkAdmission",
    "KbCatalog",
    "KbChunkEvidence",
    "KbConcept",
    "KbCredential",
    "KbDirectory",
    "KbDocBuild",
    "KbDocReference",
    "KbDocTree",
    "KbDocVersion",
    "KbDocument",
    "KbEntity",
    "KbIngestRun",
    "KbIngestSubmission",
    "KbOntologyAudit",
    "KbOntologyGoldenCase",
    "KbOntologyLink",
    "KbOntologyModule",
    "KbOntologyProcess",
    "KbOntologyRule",
    "KbOutboxEvent",
    "KbQosPolicy",
    "KbRawObject",
    "KbRelease",
    "KbTableMeta",
]
