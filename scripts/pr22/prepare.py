"""用本地 CMRC 2018、仓库冻结集和量化 BGE 生成一次性对照输入。"""

import json
import random
import sys
from pathlib import Path

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer

from app.services.evidence.evaluation import FROZEN_EVAL_CORPUS, FROZEN_EVAL_QUERIES
from app.utils.doc_code_parser import extract_primary_doc_series


def _prepare(folder: Path) -> None:
    docs = []
    cases = []
    rng = random.Random(813026)  # noqa: S311 -- 可复现抽样
    for part in ("dev", "train"):
        articles = json.loads((folder / f"{part}.json").read_text())["data"]
        for article in articles:
            for paragraph in article["paragraphs"]:
                if part == "dev":
                    qa = rng.choice(paragraph["qas"])
                    if qa["answers"][0]["text"] not in paragraph["context"]:
                        raise ValueError(qa["id"])
                    cases.append([qa["question"], len(docs), "cmrc"])
                docs.append([article["title"], paragraph["context"], None, None])
    cases = rng.sample(cases, 256)
    for doc in FROZEN_EVAL_CORPUS:
        case = next(q for q in FROZEN_EVAL_QUERIES if doc.doc_key in q.relevant_doc_grades)
        std_code, _ = extract_primary_doc_series(case.query)
        cases.append([case.query, len(docs), "pr09"])
        docs.append([doc.title, doc.content, std_code, None])
    for standard in range(10):
        for clause in range(1, 7):
            code = f"CORP {7300 + standard}-2025"
            clause_no = f"4.{clause}.1"
            question = f"{code} 第{clause_no}条 断路器试验时限"
            std_code, _ = extract_primary_doc_series(question)
            cases.append([question, len(docs), "clause"])
            docs.append([code, f"{code} 第{clause_no}条 断路器试验时限为{clause + standard * 10}毫秒。", std_code, clause_no])
    rng.shuffle(cases)
    (folder / "dataset.json").write_text(json.dumps([docs, cases], ensure_ascii=False))
    tokenizer = Tokenizer.from_file(str(folder / "tokenizer.json"))
    tokenizer.enable_truncation(max_length=512)
    tokenizer.enable_padding()
    options = ort.SessionOptions()
    options.intra_op_num_threads = 4
    model = ort.InferenceSession(str(folder / "bge.onnx"), options, providers=["CPUExecutionProvider"])
    texts = [f"{title} {body}" for title, body, _, _ in docs] + ["为这个句子生成表示以用于检索相关文章：" + q for q, _, _ in cases]
    order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
    vectors = np.empty((len(order), 512), dtype=np.float32)
    for offset in range(0, len(order), 16):
        indices = order[offset : offset + 16]
        tokens = tokenizer.encode_batch([texts[i] for i in indices])
        inputs = {
            "input_ids": np.array([t.ids for t in tokens]),
            "attention_mask": np.array([t.attention_mask for t in tokens]),
            "token_type_ids": np.array([t.type_ids for t in tokens]),
        }
        cls = model.run(None, inputs)[0][:, 0, :]
        vectors[indices] = cls / np.linalg.norm(cls, axis=1, keepdims=True)
        if offset % 320 == 0:
            sys.stderr.write(f"{offset}/{len(order)}\n")
    np.save(folder / "vectors.npy", vectors)


if __name__ == "__main__":
    _prepare(Path(sys.argv[1]))
