"""Cloudflare R2 REST API and local stage storage adapters for catalog synchronization."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol, cast
from urllib.parse import quote

import httpx

DEFAULT_R2_BUCKET = "bitemporal-catalog-prod"
_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})


class MissingCredentialsError(RuntimeError):
    """Raised when required Cloudflare R2 environment variables are missing or empty."""


class PreconditionFailedError(RuntimeError):
    """Raised when conditional ETag If-Match upload hits HTTP 412 concurrent modification."""


@dataclass(frozen=True, slots=True)
class R2Credentials:
    """Resolved credentials and bucket target for Cloudflare R2 REST access."""

    account_id: str
    api_token: str
    bucket_name: str = DEFAULT_R2_BUCKET


def _clean_env_value(raw: str | None) -> str:
    if raw is None:
        return ""
    return raw.replace("\r", "").strip()


def resolve_r2_credentials(
    env: Mapping[str, str] | None = None,
    *,
    default_bucket: str = DEFAULT_R2_BUCKET,
) -> R2Credentials:
    """Resolve and validate required Cloudflare R2 environment variables, failing fast."""
    source = os.environ if env is None else env
    api_token = _clean_env_value(source.get("CLOUDFLARE_API_TOKEN")) or _clean_env_value(
        source.get("CLOUDFLARE_TOKEN")
    )
    account_id = _clean_env_value(source.get("CLOUDFLARE_ACCOUNT_ID"))
    bucket_name = _clean_env_value(source.get("R2_BUCKET_NAME")) or default_bucket

    missing: list[str] = []
    if not api_token:
        missing.append("CLOUDFLARE_API_TOKEN")
    if not account_id:
        missing.append("CLOUDFLARE_ACCOUNT_ID")
    if missing:
        raise MissingCredentialsError(
            "Missing required environment variable(s) for R2 sync: " + ", ".join(missing)
        )
    return R2Credentials(
        account_id=account_id,
        api_token=api_token,
        bucket_name=bucket_name,
    )


class CatalogStorageAdapter(Protocol):
    """Minimal byte-level storage interface shared by R2 REST and local stage adapters."""

    def head_exists(self, key: str) -> bool:
        """Return True when object key exists in storage, False on 404."""
        ...

    def get_bytes(self, key: str) -> bytes | None:
        """Fetch object bytes by key, returning None when absent (404)."""
        ...

    def put_bytes(self, key: str, data: bytes, *, content_type: str) -> None:
        """Upload or overwrite object bytes atomically."""
        ...


import hashlib
import hmac
import urllib.parse
from datetime import UTC, datetime


class CloudflareR2S3Adapter:
    """Zero-dependency S3-compatible AWS SigV4 adapter for bucket-scoped Cloudflare R2 tokens."""

    def __init__(
        self,
        *,
        account_id: str,
        access_key_id: str,
        secret_access_key: str,
        bucket_name: str,
        timeout_seconds: float = 120.0,
    ) -> None:
        self.account_id = account_id.strip()
        self.access_key_id = access_key_id.strip()
        self.secret_access_key = secret_access_key.strip()
        self.bucket_name = bucket_name.strip()
        self.host = f"{self.account_id}.r2.cloudflarestorage.com"
        self.timeout_seconds = timeout_seconds

    def _sign_headers(
        self, method: str, key: str, payload: bytes, content_type: str | None = None
    ) -> tuple[str, dict[str, str]]:
        clean_key = key.lstrip("/")
        encoded_path = "/" + self.bucket_name + "/" + urllib.parse.quote(clean_key, safe="/-_.~")
        now = datetime.now(UTC)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")
        payload_hash = hashlib.sha256(payload).hexdigest()

        headers: dict[str, str] = {
            "host": self.host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
        }
        if content_type:
            headers["content-type"] = content_type

        sorted_keys = sorted(headers.keys())
        canonical_headers = "".join(f"{k}:{headers[k]}\n" for k in sorted_keys)
        signed_headers = ";".join(sorted_keys)
        canonical_request = "\n".join(
            [method, encoded_path, "", canonical_headers, signed_headers, payload_hash]
        )
        scope = f"{date_stamp}/auto/s3/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )

        def _hmac(k: bytes, msg: str) -> bytes:
            return hmac.new(k, msg.encode("utf-8"), hashlib.sha256).digest()

        k_date = _hmac(("AWS4" + self.secret_access_key).encode("utf-8"), date_stamp)
        k_region = _hmac(k_date, "auto")
        k_service = _hmac(k_region, "s3")
        k_signing = _hmac(k_service, "aws4_request")
        signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

        headers["Authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key_id}/{scope}, "
            f"SignedHeaders={signed_headers}, Signature={signature}"
        )
        return f"https://{self.host}{encoded_path}", headers

    def get_bytes(self, key: str) -> bytes | None:
        url, headers = self._sign_headers("GET", key, b"")
        resp = httpx.get(url, headers=headers, timeout=self.timeout_seconds)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return resp.content

    def put_bytes(
        self, key: str, data: bytes, *, content_type: str = "application/octet-stream"
    ) -> None:
        url, headers = self._sign_headers("PUT", key, data, content_type=content_type)
        resp = httpx.put(url, content=data, headers=headers, timeout=self.timeout_seconds)
        resp.raise_for_status()


class CloudflareR2RestAdapter:
    """Pure-HTTP Cloudflare R2 REST API client (no S3 keys or Wrangler subprocess needed)."""

    def __init__(
        self,
        creds: R2Credentials,
        *,
        client: httpx.Client | None = None,
        timeout_s: float = 60.0,
        max_retries: int = 3,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._creds = creds
        self._owns_client = client is None
        self._client = (
            httpx.Client(timeout=httpx.Timeout(timeout_s, connect=15.0))
            if client is None
            else client
        )
        self._max_retries = max(1, max_retries)
        self._sleep = sleep_fn

    def __enter__(self) -> CloudflareR2RestAdapter:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP client when owned by this adapter."""
        if self._owns_client:
            self._client.close()

    def _objects_base_url(self) -> str:
        return (
            f"https://api.cloudflare.com/client/v4/accounts/{self._creds.account_id}"
            f"/r2/buckets/{self._creds.bucket_name}/objects"
        )

    def _object_url(self, key: str) -> str:
        cleaned = key.lstrip("/")
        if not cleaned:
            raise ValueError("R2 object key cannot be empty")
        encoded_path = "/".join(quote(segment, safe="") for segment in cleaned.split("/"))
        return f"{self._objects_base_url()}/{encoded_path}"

    def _request_url_with_retry(
        self,
        method: str,
        url: str,
        *,
        error_label: str,
        content: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, str | int] | None = None,
        allow_404: bool = False,
    ) -> httpx.Response:
        req_headers: dict[str, str] = {"Authorization": f"Bearer {self._creds.api_token}"}
        if headers is not None:
            req_headers.update(headers)

        last_exc: Exception | None = None
        for attempt in range(self._max_retries):
            try:
                resp = self._client.request(
                    method, url, content=content, headers=req_headers, params=params
                )
            except httpx.TransportError as exc:
                last_exc = exc
                if attempt + 1 < self._max_retries:
                    self._sleep(0.5 * (3**attempt))
                    continue
                raise RuntimeError(
                    f"Cloudflare R2 {method} {error_label} failed after {self._max_retries} "
                    f"attempts: {exc}"
                ) from exc

            if allow_404 and resp.status_code == 404:
                return resp
            if resp.status_code == 412:
                raise PreconditionFailedError(
                    f"Cloudflare R2 {method} {error_label} failed HTTP 412 (ETag conflict)"
                )
            if resp.status_code in _RETRYABLE_STATUS_CODES and attempt + 1 < self._max_retries:
                self._sleep(0.5 * (3**attempt))
                continue
            if resp.status_code >= 400:
                snippet = resp.text[:300].strip()
                raise RuntimeError(
                    f"Cloudflare R2 {method} {error_label} failed with "
                    f"HTTP {resp.status_code}: {snippet}"
                )
            return resp

        raise RuntimeError(
            f"Cloudflare R2 {method} {error_label} failed after "
            f"{self._max_retries} attempts: {last_exc}"
        )

    def _request_with_retry(
        self,
        method: str,
        key: str,
        *,
        content: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        allow_404: bool = False,
    ) -> httpx.Response:
        return self._request_url_with_retry(
            method,
            self._object_url(key),
            error_label=key,
            content=content,
            headers=headers,
            allow_404=allow_404,
        )

    def head_exists(self, key: str) -> bool:
        """Check whether an R2 object exists via prefix listing (R2 v4 API rejects HEAD 405)."""
        cleaned = key.lstrip("/")
        if not cleaned:
            raise ValueError("R2 object key cannot be empty")
        resp = self._request_url_with_retry(
            "GET",
            self._objects_base_url(),
            error_label=f"LIST?prefix={cleaned}",
            params={"prefix": cleaned, "per_page": 5},
        )
        doc = cast("dict[str, object]", resp.json())
        items = cast("list[object]", doc.get("result") or [])
        return any(isinstance(item, dict) and item.get("key") == cleaned for item in items)

    def get_bytes(self, key: str) -> bytes | None:
        """Download an R2 object, returning None if it returns HTTP 404."""
        resp = self._request_with_retry("GET", key, allow_404=True)
        if resp.status_code == 404:
            return None
        return resp.content

    def get_bytes_with_etag(self, key: str) -> tuple[bytes | None, str | None]:
        """Download an R2 object along with its HTTP ETag header for CAS updates."""
        resp = self._request_with_retry("GET", key, allow_404=True)
        if resp.status_code == 404:
            return None, None
        etag = (resp.headers.get("etag") or resp.headers.get("ETag") or "").strip() or None
        return resp.content, etag

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str,
        if_match: str | None = None,
        if_none_match: str | None = None,
    ) -> None:
        """Upload bytes to an R2 object key with optional conditional ETag check."""
        hdrs: dict[str, str] = {"Content-Type": content_type}
        if if_match:
            hdrs["If-Match"] = if_match
        if if_none_match:
            hdrs["If-None-Match"] = if_none_match
        self._request_with_retry(
            "PUT",
            key,
            content=data,
            headers=hdrs,
        )

    def update_json_atomic(
        self,
        key: str,
        mutator: Callable[[dict[str, object] | None], dict[str, object]],
        *,
        compact: bool = False,
        max_attempts: int = 5,
    ) -> None:
        """Atomically read-modify-write a JSON object using ETag If-Match retries."""
        for attempt in range(max(1, max_attempts)):
            raw, etag = self.get_bytes_with_etag(key)
            current = (
                cast("dict[str, object]", json.loads(raw.decode("utf-8")))
                if raw is not None
                else None
            )
            updated = mutator(current)
            body = (
                json.dumps(updated, separators=(",", ":"), sort_keys=True)
                if compact
                else json.dumps(updated, indent=2, sort_keys=True) + "\n"
            ).encode("utf-8")
            try:
                self.put_bytes(
                    key,
                    body,
                    content_type="application/json; charset=utf-8",
                    if_match=etag,
                    if_none_match="*" if raw is None else None,
                )
                return
            except PreconditionFailedError:
                if attempt + 1 >= max_attempts:
                    raise
                self._sleep(min(2.0, 0.25 * (2**attempt)))

    def delete_key(self, key: str) -> None:
        """Delete an R2 object if present (ignoring HTTP 404)."""
        self._request_with_retry("DELETE", key, allow_404=True)

    def list_keys_with_mtime(self, prefix: str) -> list[tuple[str, datetime | None]]:
        """List object keys and UTC last-modified timestamps under a key prefix."""
        cleaned = prefix.lstrip("/")
        if not cleaned:
            raise ValueError("R2 list prefix cannot be empty")
        out: list[tuple[str, datetime | None]] = []
        cursor = ""
        seen_cursors: set[str] = set()
        while True:
            params: dict[str, str | int] = {"prefix": cleaned, "per_page": 1000}
            if cursor:
                params["cursor"] = cursor
            resp = self._request_url_with_retry(
                "GET",
                self._objects_base_url(),
                error_label=f"LIST?prefix={cleaned}",
                params=params,
            )
            doc = cast("dict[str, object]", resp.json())
            items = cast("list[object]", doc.get("result") or [])
            for item in items:
                if not isinstance(item, dict):
                    continue
                raw_key = item.get("key")
                if not isinstance(raw_key, str) or not raw_key:
                    continue
                raw_lm = item.get("last_modified")
                parsed_dt: datetime | None = None
                if isinstance(raw_lm, str) and raw_lm.strip():
                    norm = raw_lm.strip()
                    if norm.endswith("Z"):
                        norm = norm[:-1] + "+00:00"
                    try:
                        parsed_dt = datetime.fromisoformat(norm)
                        if parsed_dt.tzinfo is None:
                            parsed_dt = parsed_dt.replace(tzinfo=UTC)
                        else:
                            parsed_dt = parsed_dt.astimezone(UTC)
                    except ValueError:
                        parsed_dt = None
                out.append((raw_key, parsed_dt))
            result_info = doc.get("result_info")
            if not isinstance(result_info, dict) or not result_info.get("is_truncated"):
                break
            next_cursor = str(result_info.get("cursor") or "")
            if not next_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        return out


class WranglerCliR2Adapter:
    """R2 storage adapter delegating object get/put to Wrangler CLI OAuth credentials."""

    def __init__(
        self,
        bucket_name: str = DEFAULT_R2_BUCKET,
        *,
        repo_root: Path | None = None,
        max_retries: int = 3,
        sleep_fn: Callable[[float], None] = time.sleep,
        runner: Callable[..., subprocess.CompletedProcess[bytes]] | None = None,
    ) -> None:
        self._bucket = bucket_name.strip() or DEFAULT_R2_BUCKET
        self._repo_root = (
            repo_root if repo_root is not None else Path(__file__).resolve().parents[2]
        )
        self._max_retries = max(1, max_retries)
        self._sleep = sleep_fn
        self._runner = runner if runner is not None else subprocess.run

    def _wrangler_cmd(self) -> list[str]:
        local_bin = self._repo_root / "node_modules" / ".bin" / "wrangler"
        if local_bin.is_file():
            return [str(local_bin)]
        return ["npx", "wrangler"]

    @staticmethod
    def _clean_key(key: str) -> str:
        cleaned = key.lstrip("/")
        if not cleaned:
            raise ValueError("R2 object key cannot be empty")
        return cleaned

    @staticmethod
    def _is_not_found(proc: subprocess.CompletedProcess[bytes]) -> bool:
        msg = (
            (proc.stderr or b"").decode("utf-8", errors="replace")
            + "\n"
            + (proc.stdout or b"").decode("utf-8", errors="replace")
        ).lower()
        return any(
            tok in msg
            for tok in ("does not exist", "nosuchkey", "not found", "404")
        )

    def get_bytes(self, key: str) -> bytes | None:
        """Download object bytes via `wrangler r2 object get --pipe --remote`, None on 404."""
        clean_key = self._clean_key(key)
        cmd = [
            *self._wrangler_cmd(),
            "r2",
            "object",
            "get",
            f"{self._bucket}/{clean_key}",
            "--pipe",
            "--remote",
        ]
        last_err = ""
        for attempt in range(self._max_retries):
            proc = self._runner(cmd, cwd=self._repo_root, capture_output=True, timeout=120)
            if proc.returncode == 0:
                return bytes(proc.stdout)
            if self._is_not_found(proc):
                return None
            last_err = (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")[-600:]
            if attempt + 1 < self._max_retries:
                self._sleep(float(2**attempt))
        raise RuntimeError(f"wrangler r2 object get failed for {clean_key}: {last_err}")

    def head_exists(self, key: str) -> bool:
        """Return True when object key exists in R2 bucket."""
        return self.get_bytes(key) is not None

    def put_bytes(self, key: str, data: bytes, *, content_type: str) -> None:
        """Upload object bytes via `wrangler r2 object put --file ... --remote`."""
        clean_key = self._clean_key(key)
        fd, tmp_name = tempfile.mkstemp(prefix=".r2put_", suffix=".bin")
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            tmp_path.write_bytes(data)
            cmd = [
                *self._wrangler_cmd(),
                "r2",
                "object",
                "put",
                f"{self._bucket}/{clean_key}",
                "--file",
                str(tmp_path),
                "--content-type",
                content_type,
                "--remote",
            ]
            last_err = ""
            for attempt in range(self._max_retries):
                proc = self._runner(cmd, cwd=self._repo_root, capture_output=True, timeout=120)
                if proc.returncode == 0:
                    return
                last_err = (
                    (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")[-600:]
                )
                if attempt + 1 < self._max_retries:
                    self._sleep(float(2**attempt))
            raise RuntimeError(f"wrangler r2 object put failed for {clean_key}: {last_err}")
        finally:
            tmp_path.unlink(missing_ok=True)


class LocalStageAdapter:
    """Filesystem-backed storage adapter mirroring R2 keys under a local directory."""

    def __init__(self, root_dir: Path) -> None:
        self._root = root_dir.resolve()

    @property
    def root_dir(self) -> Path:
        """Return resolved stage root path."""
        return self._root

    def _resolve_key(self, key: str) -> Path:
        rel = Path(*[part for part in key.lstrip("/").split("/") if part and part != "."])
        target = (self._root / rel).resolve()
        if not target.is_relative_to(self._root):
            raise ValueError(f"Invalid storage key escaping root: {key!r}")
        return target

    def head_exists(self, key: str) -> bool:
        """Return True when object exists in local stage directory."""
        return self._resolve_key(key).is_file()

    def get_bytes(self, key: str) -> bytes | None:
        """Read bytes from local stage directory, returning None if absent."""
        target = self._resolve_key(key)
        if not target.is_file():
            return None
        return target.read_bytes()

    def put_bytes(self, key: str, data: bytes, *, content_type: str) -> None:
        """Atomically write bytes to local stage directory via temporary file + replace."""
        del content_type
        target = self._resolve_key(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".tmp", dir=str(target.parent)
        )
        os.close(fd)
        try:
            tmp_path = Path(tmp_name)
            tmp_path.write_bytes(data)
            os.chmod(tmp_path, 0o644)
            os.replace(tmp_path, target)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    def delete_key(self, key: str) -> None:
        """Delete an object from local stage directory if present."""
        self._resolve_key(key).unlink(missing_ok=True)

    def list_keys_with_mtime(self, prefix: str) -> list[tuple[str, datetime | None]]:
        """List files and UTC mtimes under a key prefix in the local stage directory."""
        cleaned = prefix.lstrip("/")
        if not cleaned:
            raise ValueError("Storage list prefix cannot be empty")
        base_dir = self._resolve_key(cleaned.rstrip("/"))
        if not base_dir.exists():
            return []
        files = (
            [base_dir]
            if base_dir.is_file()
            else sorted(p for p in base_dir.rglob("*") if p.is_file())
        )
        out: list[tuple[str, datetime | None]] = []
        for path in files:
            rel_key = path.relative_to(self._root).as_posix()
            if not rel_key.startswith(cleaned):
                continue
            mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=UTC)
            out.append((rel_key, mtime))
        return out
