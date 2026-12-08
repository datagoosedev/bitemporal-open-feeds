"""Content-addressed zstd raw Bronze archival layer before Silver parsing."""

from __future__ import annotations

import contextvars
import hashlib
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date

import pyarrow as pa

from pit_catalog.r2_client import CatalogStorageAdapter


def zstd_compress(raw_bytes: bytes) -> bytes:
    """Compress raw bytes as a standard RFC 8878 zstd frame via PyArrow."""
    sink = pa.BufferOutputStream()
    with pa.CompressedOutputStream(sink, "zstd") as out:
        out.write(raw_bytes)
    return bytes(sink.getvalue().to_pybytes())


def zstd_decompress(compressed_bytes: bytes) -> bytes:
    """Decompress a standard zstd frame back to raw upstream payload bytes."""
    with pa.CompressedInputStream(pa.BufferReader(compressed_bytes), "zstd") as inp:
        return bytes(inp.read())


def bronze_object_key(dataset_id: str, run_date: date, sha256_hex: str, ext: str = "bin") -> str:
    """Build deterministic content-addressed Bronze key."""
    clean_ext = ext.lstrip(".").lower() or "bin"
    return f"bronze/{dataset_id}/dt={run_date.isoformat()}/{sha256_hex}.{clean_ext}.zst"


def infer_bronze_ext(content_type: str | None, url: str = "") -> str:
    """Infer file extension for a captured upstream response."""
    ct = (content_type or "").lower()
    low_u = url.lower()
    if "json" in ct or low_u.endswith(".json"):
        return "json"
    if "csv" in ct or ".csv" in low_u or "format=csv" in low_u:
        return "csv"
    if "spreadsheet" in ct or low_u.endswith(".xlsx"):
        return "xlsx"
    if "zip" in ct or low_u.endswith(".zip"):
        return "zip"
    if "gzip" in ct or low_u.endswith(".gz"):
        return "gz"
    if "html" in ct or ".aspx" in low_u or ".jsf" in low_u:
        return "html"
    if "text/plain" in ct or low_u.endswith(".txt"):
        return "txt"
    return "bin"


@dataclass(slots=True)
class BronzeRecorder:
    """Per-dataset Bronze writer that deduplicates by SHA-256 and writes before Silver."""

    storage: CatalogStorageAdapter
    dataset_id: str
    run_date: date
    known_hashes: set[str] = field(default_factory=set)
    dry_run: bool = False
    max_http_status: int = 0
    captured_hashes: list[str] = field(default_factory=list)
    written_keys: list[str] = field(default_factory=list)
    skipped_dedup_count: int = 0
    latest_sha256: str = ""

    def record_bytes(
        self,
        raw_bytes: bytes,
        *,
        ext: str = "bin",
        http_status: int = 200,
    ) -> str:
        """Hash raw upstream payload, deduplicate via known hashes / HEAD, and write .zst."""
        if http_status > self.max_http_status:
            self.max_http_status = http_status
        if not raw_bytes:
            return self.latest_sha256

        sha = hashlib.sha256(raw_bytes).hexdigest()
        key = bronze_object_key(self.dataset_id, self.run_date, sha, ext=ext)
        if sha in self.known_hashes:
            self.skipped_dedup_count += 1
        elif not self.dry_run:
            if self.storage.head_exists(key):
                self.skipped_dedup_count += 1
            else:
                compressed = zstd_compress(raw_bytes)
                self.storage.put_bytes(key, compressed, content_type="application/zstd")
                self.written_keys.append(key)

        self.known_hashes.add(sha)
        self.latest_sha256 = sha
        self.captured_hashes.append(sha)
        return sha

    def batch_raw_sha256(self) -> str:
        """Return deterministic SHA-256 fingerprint across all raw responses captured."""
        if not self.captured_hashes:
            return ""
        if len(self.captured_hashes) == 1:
            return self.captured_hashes[0]
        joined = "|".join(sorted(set(self.captured_hashes))).encode("utf-8")
        return hashlib.sha256(joined).hexdigest()


_ACTIVE_BRONZE_RECORDER: contextvars.ContextVar[BronzeRecorder | None] = contextvars.ContextVar(
    "pit_active_bronze_recorder",
    default=None,
)


@contextmanager
def activate_bronze_recorder(recorder: BronzeRecorder | None) -> Iterator[BronzeRecorder | None]:
    """Bind a BronzeRecorder to the active execution context for HTTP hooks."""
    token = _ACTIVE_BRONZE_RECORDER.set(recorder)
    try:
        yield recorder
    finally:
        _ACTIVE_BRONZE_RECORDER.reset(token)


def get_active_bronze_recorder() -> BronzeRecorder | None:
    """Return the currently bound BronzeRecorder if active."""
    return _ACTIVE_BRONZE_RECORDER.get()
