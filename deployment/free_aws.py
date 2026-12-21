"""Optional two-object private S3 round trip restricted to an active Free account plan."""

from __future__ import annotations

import hashlib
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from uuid import uuid4

import boto3
from botocore.config import Config

from databricks_notebooks.shared.lookups import download, publish, read_release, release_id
from databricks_notebooks.shared.staging import check_batch, filenames

from .common import ROOT, load, require, save
from .prepare_source import LOOKUPS

ACCESS = {
    "BlockPublicAcls": True,
    "BlockPublicPolicy": True,
    "IgnorePublicAcls": True,
    "RestrictPublicBuckets": True,
}
PREFIX = "walmart/lookups/"


def require_free(plan: dict, identity: str) -> None:
    """Reject paid plans even if they still have promotional credits."""
    require(
        isinstance(identity, str)
        and re.fullmatch(r"[0-9]{12}", identity)
        and identity == plan.get("accountId"),
        "Account mismatch.",
    )
    require(
        plan.get("accountPlanType") == "FREE" and plan.get("accountPlanStatus") == "ACTIVE",
        "An active Free account plan is required.",
    )
    expires = plan.get("accountPlanExpirationDate")
    require(
        isinstance(expires, datetime)
        and expires.tzinfo
        and expires > datetime.now(UTC) + timedelta(hours=1),
        "Expired or unknown plan expiry.",
    )
    credits = plan.get("accountPlanRemainingCredits") or {}
    try:
        amount = Decimal(str(credits.get("amount", "0")))
    except InvalidOperation:
        amount = Decimal(0)
    require(
        credits.get("unit") == "USD" and amount.is_finite() and amount > 0,
        "No verified remaining Free account credits.",
    )


class Owned:
    """Require the same S3 owner for every object operation."""

    def __init__(self, client: Any, account: str):
        self.api, self.account = client, account

    def put_object(self, **values: Any) -> dict:
        return self.api.put_object(ExpectedBucketOwner=self.account, **values)

    def get_object(self, **values: Any) -> dict:
        return self.api.get_object(ExpectedBucketOwner=self.account, **values)


def transfer(
    client: Any, region: str, account: str, batch: Path, session: Path
) -> dict[str, bytes]:
    """Create one private bucket and resume individual uploads with conditional writes."""
    approved = read_release(LOOKUPS)
    require(approved == read_release(batch), "Unapproved lookup files.")
    owner = hashlib.sha256(account.encode()).hexdigest()
    if session.exists():
        saved = load(session)
        require(saved["owner"] == owner and saved["region"] == region, "Different AWS environment.")
        bucket = saved["bucket"]
        require(re.fullmatch("retail-lab-[0-9a-f]{32}", bucket), "Unexpected lab bucket.")
    else:
        bucket = "retail-lab-" + uuid4().hex
        args = {"Bucket": bucket, "ObjectOwnership": "BucketOwnerEnforced"}
        if region != "us-east-1":
            args["CreateBucketConfiguration"] = {"LocationConstraint": region}
        client.create_bucket(**args)
        save(session, {"bucket": bucket, "owner": owner, "region": region})
        client.put_public_access_block(
            Bucket=bucket, ExpectedBucketOwner=account, PublicAccessBlockConfiguration=ACCESS
        )
    current = client.get_public_access_block(Bucket=bucket, ExpectedBucketOwner=account)
    require(
        current["PublicAccessBlockConfiguration"] == ACCESS,
        "Public access block was not confirmed.",
    )
    owned = Owned(client, account)
    key = publish(owned, bucket, PREFIX, LOOKUPS)
    fetched = download(owned, bucket, PREFIX, key)
    require(fetched == approved and key == release_id(approved), "Downloaded release mismatch.")
    return fetched


def live_lookup(batch: Path, state: dict) -> Path:
    """Verify billing before acquiring an S3 client, then stage the actual downloaded bytes."""
    conf = Config(
        ignore_configured_endpoint_urls=True,
        connect_timeout=8,
        read_timeout=25,
        retries={"total_max_attempts": 2},
    )
    session = boto3.Session(profile_name="retail-free")
    region = session.region_name
    require(
        region and re.fullmatch("[a-z]{2}-[a-z]+-[1-9]", region),
        "Select a supported AWS region in the retail-free profile.",
    )
    account = session.client("sts", region_name=region, config=conf).get_caller_identity()[
        "Account"
    ]
    api = session.client("freetier", region_name="us-east-1", config=conf)
    require_free(api.get_account_plan_state(), account)
    client = session.client("s3", region_name=region, config=conf)
    fetched = transfer(client, region, account, batch, ROOT / "s3-session.json")
    require(release_id(fetched) == state["lookup_release"], "Unexpected S3 download.")
    destination = ROOT / (batch.name + "_s3")
    require(
        not destination.is_symlink() and destination.resolve().parent == ROOT.resolve(),
        "Unexpected S3 staging directory.",
    )
    destination.mkdir(exist_ok=True)
    for name in [*filenames(), "manifest.json"]:
        payload = fetched[name] if name in fetched else (batch / name).read_bytes()
        dest = destination / name
        if dest.exists():
            require(
                not dest.is_symlink() and dest.read_bytes() == payload,
                "Changed S3 staging directory.",
            )
        else:
            with dest.open("xb") as handle:
                handle.write(payload)
    check_batch(destination)
    return destination
