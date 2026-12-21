"""Immutable S3 lookup releases. Only the two approved synthetic CSVs are transferred."""

import csv
import hashlib
import io
import re
from pathlib import Path

from databricks_notebooks.config.sources import LOOKUPS, Lookup


def validate_csv(spec: Lookup, raw: bytes) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO(raw.decode("utf-8"), newline=""), strict=True)
    if reader.fieldnames != list(spec.columns):
        raise ValueError(f"Unexpected header in {spec.filename}")
    seen = set()
    rows = []
    for row in reader:
        if None in row or any(not v or v.strip() != v for v in row.values()):
            raise ValueError(f"Blank, padded or extra field in {spec.filename}")
        key = row[spec.key]
        if key in seen or not re.fullmatch(r"[A-Z_]+", key):
            raise ValueError(f"Duplicate or malformed key in {spec.filename}")
        seen.add(key)
        rows.append(row)
    if not rows:
        raise ValueError(f"Empty lookup {spec.filename}")
    return rows


def read_release(directory: Path) -> dict[str, bytes]:
    data = {item.filename: (directory / item.filename).read_bytes() for item in LOOKUPS}
    for spec in LOOKUPS:
        validate_csv(spec, data[spec.filename])
    return data


def release_id(data: dict[str, bytes]) -> str:
    digest = hashlib.sha256()
    for spec in LOOKUPS:
        digest.update(spec.filename.encode())
        digest.update(hashlib.sha256(data[spec.filename]).digest())
    return digest.hexdigest()[:20]


def object_prefix(prefix: str, release: str) -> str:
    if not re.fullmatch(
        r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", prefix.strip("/")
    ) or not re.fullmatch(r"[a-f0-9]{20}", release):
        raise ValueError("Invalid S3 prefix or lookup release")
    return f"{prefix.strip('/')}/{release}/"


def publish(s3, bucket: str, prefix: str, directory: Path) -> str:
    from botocore.exceptions import ClientError

    data = read_release(directory)
    release = release_id(data)
    base = object_prefix(prefix, release)
    for filename, payload in data.items():
        key = base + filename
        try:
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=payload,
                ContentType="text/csv",
                ServerSideEncryption="AES256",
                IfNoneMatch="*",
            )
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
        if s3.get_object(Bucket=bucket, Key=key)["Body"].read() != payload:
            raise ValueError("Remote lookup content does not match the release")
    return release


def download(s3, bucket: str, prefix: str, release: str) -> dict[str, bytes]:
    base = object_prefix(prefix, release)
    data = {}
    for spec in LOOKUPS:
        payload = s3.get_object(Bucket=bucket, Key=base + spec.filename)["Body"].read()
        validate_csv(spec, payload)
        data[spec.filename] = payload
    if release_id(data) != release:
        raise ValueError("Downloaded S3 release checksum mismatch")
    return data
