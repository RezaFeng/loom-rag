"""Daemonless OCI image puller and layer extractor for Docker Hub and GHCR (linux/amd64)."""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import shutil
import sys
import tarfile
import urllib.request
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pull_oci_image")


def _get_token(registry: str, repo: str) -> str:
    """Fetch an anonymous pull bearer token from Docker Hub or GHCR."""
    if registry == "ghcr.io":
        url = f"https://ghcr.io/token?service=ghcr.io&scope=repository:{repo}:pull"
    else:
        url = f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull"
    with urllib.request.urlopen(url, timeout=30) as resp:  # noqa: S310
        return str(json.loads(resp.read().decode("utf-8"))["token"])


def _get_json(url: str, token: str, accept: str) -> dict[str, Any]:
    """GET a JSON manifest document from an OCI registry."""
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}", "Accept": accept})  # noqa: S310
    with urllib.request.urlopen(req, timeout=60) as resp:  # noqa: S310
        return dict(json.loads(resp.read().decode("utf-8")))


def _safe_extract_layer(tar_stream: io.BufferedReader, out_dir: Path, prefixes: tuple[str, ...] | None = None) -> int:
    """Safely extract an OCI tar layer, honoring whiteouts and rejecting path traversal."""
    count = 0
    with tarfile.open(fileobj=tar_stream, mode="r|*") as tf:
        for member in tf:
            name = member.name.lstrip("./")
            if not name or name == ".":
                continue
            parts = name.split("/")
            if ".." in parts:
                continue
            base = parts[-1]
            parent = out_dir / "/".join(parts[:-1]) if len(parts) > 1 else out_dir
            if base == ".wh..wh..opq":
                if parent.is_dir():
                    for child in list(parent.iterdir()):
                        if child.is_dir() and not child.is_symlink():
                            shutil.rmtree(child, ignore_errors=True)
                        else:
                            child.unlink(missing_ok=True)
                continue
            if base.startswith(".wh."):
                target = parent / base[4:]
                if target.is_dir() and not target.is_symlink():
                    shutil.rmtree(target, ignore_errors=True)
                else:
                    target.unlink(missing_ok=True)
                continue
            if prefixes is not None and not any(name == p or name.startswith(p + "/") for p in prefixes):
                continue

            dest = out_dir / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            if member.isdir():
                dest.mkdir(parents=True, exist_ok=True)
                continue
            if member.issym():
                dest.unlink(missing_ok=True)
                os.symlink(member.linkname, dest)
                count += 1
                continue
            if member.islnk():
                link_target = out_dir / member.linkname.lstrip("./")
                if link_target.exists():
                    dest.unlink(missing_ok=True)
                    os.link(link_target, dest)
                    count += 1
                continue
            if member.isfile():
                src = tf.extractfile(member)
                if src is not None:
                    dest.unlink(missing_ok=True)
                    with dest.open("wb") as handle:
                        while True:
                            chunk = src.read(1024 * 1024)
                            if not chunk:
                                break
                            handle.write(chunk)
                    dest.chmod(member.mode & 0o7777)
                    count += 1
    return count


def pull_image(repo: str, tag: str, out_dir: Path, prefixes: tuple[str, ...] | None = None) -> None:
    """Pull, SHA-256 verify, and extract all layers of a linux/amd64 OCI image."""
    out_dir.mkdir(parents=True, exist_ok=True)
    if repo.startswith("ghcr.io/"):
        registry = "ghcr.io"
        repo_path = repo[len("ghcr.io/") :]
        base = f"https://ghcr.io/v2/{repo_path}"
    else:
        registry = "registry-1.docker.io"
        repo_path = repo
        base = f"https://registry-1.docker.io/v2/{repo_path}"

    token = _get_token(registry, repo_path)
    manifest = _get_json(
        f"{base}/manifests/{tag}",
        token,
        "application/vnd.oci.image.index.v1+json,"
        "application/vnd.docker.distribution.manifest.list.v2+json,"
        "application/vnd.docker.distribution.manifest.v2+json,"
        "application/vnd.oci.image.manifest.v1+json",
    )
    if "manifests" in manifest:
        chosen = None
        for item in manifest["manifests"]:
            plat = item.get("platform", {})
            if plat.get("os") == "linux" and plat.get("architecture") == "amd64":
                chosen = item["digest"]
                break
        if not chosen:
            raise RuntimeError(f"No linux/amd64 manifest in {repo}:{tag}")
        log.info("Resolved linux/amd64 manifest: %s", chosen)
        manifest = _get_json(
            f"{base}/manifests/{chosen}",
            token,
            "application/vnd.docker.distribution.manifest.v2+json,application/vnd.oci.image.manifest.v1+json",
        )

    layers = manifest.get("layers", [])
    total_bytes = sum(int(layer.get("size", 0)) for layer in layers)
    log.info("Pulling %s:%s (%d layers, %.1f MB compressed)...", repo, tag, len(layers), total_bytes / 1e6)

    cache_dir = out_dir.parent / f".oci_cache_{repo.replace('/', '_')}_{tag}"
    cache_dir.mkdir(parents=True, exist_ok=True)
    for i, layer in enumerate(layers):
        digest = str(layer["digest"])
        size = int(layer.get("size", 0))
        blob_path = cache_dir / digest.replace(":", "_")
        if not blob_path.exists() or blob_path.stat().st_size != size:
            log.info("  [%d/%d] downloading %s (%.1f MB)...", i + 1, len(layers), digest[:19], size / 1e6)
            req = urllib.request.Request(f"{base}/blobs/{digest}", headers={"Authorization": f"Bearer {token}"})  # noqa: S310
            tmp = blob_path.with_suffix(".part")
            digest_hash = hashlib.sha256()
            with urllib.request.urlopen(req, timeout=300) as resp, tmp.open("wb") as handle:  # noqa: S310
                while True:
                    chunk = resp.read(2 * 1024 * 1024)
                    if not chunk:
                        break
                    digest_hash.update(chunk)
                    handle.write(chunk)
            if digest.startswith("sha256:") and f"sha256:{digest_hash.hexdigest()}" != digest:
                tmp.unlink(missing_ok=True)
                raise RuntimeError(f"Digest mismatch for {digest}")
            tmp.rename(blob_path)
        log.info("  [%d/%d] extracting %s...", i + 1, len(layers), digest[:19])
        with blob_path.open("rb") as bf:
            extracted = _safe_extract_layer(bf, out_dir, prefixes=prefixes)
        log.info("    extracted %d entries", extracted)
    log.info("Done extracting %s:%s -> %s", repo, tag, out_dir)


def main() -> None:
    """CLI entrypoint: pull_oci_image.py <repo> <tag> <out_dir> [comma_prefixes]."""
    if len(sys.argv) < 4:
        raise SystemExit("Usage: pull_oci_image.py <repo> <tag> <out_dir> [comma_prefixes]")
    repo = sys.argv[1]
    tag = sys.argv[2]
    out_dir = Path(sys.argv[3])
    prefixes = tuple(sys.argv[4].split(",")) if len(sys.argv) > 4 and sys.argv[4] else None
    pull_image(repo, tag, out_dir, prefixes)


if __name__ == "__main__":
    main()
