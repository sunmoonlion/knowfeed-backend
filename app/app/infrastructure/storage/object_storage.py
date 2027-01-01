from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from core.config import get_settings


@dataclass(frozen=True)
class StoredObject:
    bucket: str
    object_key: str
    version_id: str | None
    sha256: str
    size_bytes: int
    content_type: str


class ObjectStorage:
    def __init__(self) -> None:
        self._settings = get_settings()

    @property
    def bucket(self) -> str:
        return self._settings.s3_bucket

    def put_bytes(
        self,
        *,
        object_key: str,
        data: bytes,
        content_type: str,
        metadata: Mapping[str, str] | None = None,
    ) -> StoredObject:
        sha256 = hashlib.sha256(data).hexdigest()
        if self._settings.storage_backend.lower() == "s3":
            return self._put_s3(
                object_key=object_key,
                data=data,
                content_type=content_type,
                sha256=sha256,
                metadata=metadata,
            )
        return self._put_local(
            object_key=object_key,
            data=data,
            content_type=content_type,
            sha256=sha256,
            metadata=metadata,
        )

    def get_bytes(
        self,
        *,
        object_key: str,
        version_id: str | None = None,
        expected_sha256: str | None = None,
        max_bytes: int = 64 * 1024 * 1024,
    ) -> bytes:
        """读回已留存的对象。给了校验值就核对，对不上不返回内容。"""
        if self._settings.storage_backend.lower() == "s3":
            client = self.s3_client()
            try:
                extra = {"VersionId": version_id} if version_id else {}
                response = client.get_object(
                    Bucket=self.bucket, Key=object_key, **extra
                )
                if int(response["ContentLength"]) > max_bytes:
                    raise RuntimeError("stored_object_too_large")
                data = response["Body"].read(max_bytes + 1)
            finally:
                client.close()
        else:
            target = self._local_path(object_key)
            if target.stat().st_size > max_bytes:
                raise RuntimeError("stored_object_too_large")
            data = target.read_bytes()
        if len(data) > max_bytes:
            raise RuntimeError("stored_object_too_large")
        if expected_sha256 and hashlib.sha256(data).hexdigest() != expected_sha256:
            raise RuntimeError("stored_object_digest_mismatch")
        return data

    def original_versions(self, key: str, sha256: str, size: int) -> list[str]:
        """Inspect only this generation. A prefix match cannot authorize deletion."""
        if self._settings.storage_backend.lower() != "s3":
            targets = (self._local_path(key), self._local_path(key + ".metadata.json"))
            versions = []
            for i, path in enumerate(targets):
                if path.exists():
                    digest = hashlib.sha256(path.read_bytes()).hexdigest()
                    if not i and (path.stat().st_size != size or digest != sha256):
                        raise RuntimeError("original_changed")
                    versions.append(f"{i}:{digest}")
            return versions
        client = self.s3_client()
        try:
            versions = []
            marker: dict[str, str] = {}
            seen = set()
            while True:
                page = client.list_object_versions(
                    Bucket=self.bucket, Prefix=key, **marker
                )
                for collection in ("Versions", "DeleteMarkers"):
                    for obj in page.get(collection, []):
                        if obj["Key"] != key:
                            continue
                        version = obj["VersionId"]
                        if not version or version == "null" or version in versions:
                            raise RuntimeError("original_version_unknown")
                        if collection == "Versions":
                            self.get_bytes(
                                object_key=key,
                                version_id=version,
                                max_bytes=size,
                                expected_sha256=sha256,
                            )
                        versions.append(version)
                if page.get("IsTruncated") is False:
                    return versions
                cursor = (page["NextKeyMarker"], page["NextVersionIdMarker"])
                if cursor in seen or not all(cursor):
                    raise RuntimeError("original_list_incomplete")
                seen.add(cursor)
                marker = dict(KeyMarker=cursor[0], VersionIdMarker=cursor[1])
        finally:
            client.close()

    def erase_original_version(self, key: str, version: str) -> None:
        if not version or version == "null":
            raise RuntimeError("original_version_unknown")
        if self._settings.storage_backend.lower() != "s3":
            index, digest = version.split(":", 1)
            path = self._local_path(key + {"0": "", "1": ".metadata.json"}[index])
            if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                raise RuntimeError("original_changed")
            path.unlink()
            return
        client = self.s3_client(single_attempt=True)
        try:
            client.delete_object(Bucket=self.bucket, Key=key, VersionId=version)
        finally:
            client.close()

    def put_json(self, *, object_key: str, payload: object) -> StoredObject:
        data = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        return self.put_bytes(
            object_key=object_key,
            data=data,
            content_type="application/json; charset=utf-8",
        )

    def _local_path(self, object_key: str) -> Path:
        root = Path(self._settings.storage_local_root).resolve()
        bucket = (root / self.bucket).resolve()
        target = (bucket / object_key).resolve()
        if bucket.parent != root or bucket not in target.parents:
            raise RuntimeError("stored_object_key_invalid")
        return target

    def _put_local(
        self,
        *,
        object_key: str,
        data: bytes,
        content_type: str,
        sha256: str,
        metadata: Mapping[str, str] | None,
    ) -> StoredObject:
        target = self._local_path(object_key)
        meta_path = self._local_path(object_key + ".metadata.json")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        if metadata:
            meta_path.write_text(
                json.dumps(dict(metadata), ensure_ascii=False, indent=2)
            )
        else:
            meta_path.unlink(missing_ok=True)
        return StoredObject(
            bucket=self.bucket,
            object_key=object_key,
            version_id=None,
            sha256=sha256,
            size_bytes=len(data),
            content_type=content_type,
        )

    def _put_s3(
        self,
        *,
        object_key: str,
        data: bytes,
        content_type: str,
        sha256: str,
        metadata: Mapping[str, str] | None,
    ) -> StoredObject:
        client = self.s3_client()
        try:
            response = client.put_object(
                Bucket=self.bucket,
                Key=object_key,
                Body=data,
                ContentType=content_type,
                Metadata=dict(metadata or {}) | {"sha256": sha256},
            )
            version_id = response.get("VersionId")
            if not version_id or version_id.lower() == "null":
                raise RuntimeError("s3_version_required")
            # Never inspect latest: another writer can create a newer version
            # between PUT and HEAD. The returned version is the durable reference.
            head = client.head_object(
                Bucket=self.bucket, Key=object_key, VersionId=version_id
            )
            if (
                head.get("VersionId") != version_id
                or int(head["ContentLength"]) != len(data)
                or head.get("Metadata", {}).get("sha256") != sha256
            ):
                raise RuntimeError("s3_version_metadata_mismatch")
            return StoredObject(
                bucket=self.bucket,
                object_key=object_key,
                version_id=version_id,
                sha256=sha256,
                size_bytes=len(data),
                content_type=content_type,
            )
        finally:
            client.close()

    def s3_client(self, *, single_attempt: bool = False):
        """Info-domain S3 client; callers close it. No implicit local fallback."""
        if self._settings.storage_backend.lower() != "s3":
            raise ValueError("artifact_reconcile_requires_s3")
        import boto3
        from botocore.config import Config

        endpoint_url = self._settings.s3_endpoint
        addressing_style = "path" if self._settings.s3_force_path_style else "virtual"
        return boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=self._settings.s3_region,
            aws_access_key_id=self._settings.s3_access_key_id,
            aws_secret_access_key=self._settings.s3_secret_access_key,
            use_ssl=self._settings.s3_use_tls,
            config=Config(
                s3={"addressing_style": addressing_style},
                connect_timeout=3,
                read_timeout=5,
                retries={
                    "mode": "standard",
                    "total_max_attempts": 1 if single_attempt else 2,
                },
            ),
        )


def make_artifact_key(
    *,
    source_code: str,
    date_path: str,
    job_id: str,
    artifact_name: str,
) -> str:
    safe_source = "".join(c if c.isalnum() or c in "-_" else "-" for c in source_code)
    safe_name = artifact_name.replace("/", "-").replace("\\", "-")
    return f"knowfeed/original/source={safe_source}/date={date_path}/job={job_id}/{safe_name}"


def get_object_storage() -> ObjectStorage:
    return ObjectStorage()
