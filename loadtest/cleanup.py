"""Wipe object-storage and local on-disk state for a finished load-test run.

Removes objects only under the run's configured `LLOG_ROOT_PREFIX` from the
target S3/MinIO bucket, then removes the local MinIO data directory and the
local Oxia tree under the run directory. Logs and metadata under the run
directory are preserved for post-run analysis.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any


def cleanup_run(run_dir: str | Path) -> dict[str, Any]:
    from loadtest.orchestrate import (
        DEFAULT_MINIO_REGION,
        load_run_scenario,
        load_stack_resources,
    )

    run_dir = Path(run_dir)
    resources = load_stack_resources(run_dir)
    scenario = load_run_scenario(run_dir)
    run_env = _load_run_environment(run_dir)
    root_prefix = _resolved_root_prefix(run_env)
    external_s3 = _env_enabled(run_env.get("LLOG_LOADTEST_EXTERNAL_S3"))
    bucket = _resolved_bucket(
        run_env=run_env,
        scenario_bucket=scenario.minio_bucket,
        external_s3=external_s3,
    )
    endpoint_url = _resolved_endpoint_url(run_env, resources, external_s3=external_s3)
    access_key_id = _resolved_access_key_id(resources, external_s3=external_s3)
    secret_access_key = _resolved_secret_access_key(
        resources,
        external_s3=external_s3,
    )
    session_token = _resolved_session_token()
    region_name = _resolved_region_name(run_env, default=DEFAULT_MINIO_REGION)

    report: dict[str, Any] = {
        "run_dir": str(run_dir),
        "bucket": bucket,
        "root_prefix": root_prefix,
        "objects_deleted": 0,
        "s3_skipped_reason": None,
        "removed_paths": [],
    }

    try:
        report["objects_deleted"] = _delete_bucket_objects(
            bucket=bucket,
            prefix=root_prefix,
            endpoint_url=endpoint_url,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            session_token=session_token,
            region_name=region_name,
        )
    except _S3Unreachable as exc:
        report["s3_skipped_reason"] = str(exc)

    minio_data_dir = resources.minio.data_dir
    if minio_data_dir.exists():
        shutil.rmtree(minio_data_dir, ignore_errors=True)
        report["removed_paths"].append(str(minio_data_dir))

    oxia_dir = run_dir / "oxia"
    if oxia_dir.exists():
        shutil.rmtree(oxia_dir, ignore_errors=True)
        report["removed_paths"].append(str(oxia_dir))

    return report


class _S3Unreachable(RuntimeError):
    """Raised when the S3 endpoint cannot be reached for object deletion."""


def _env_enabled(value: str | None) -> bool:
    if value is None:
        return False
    return value.strip().lower() not in {"", "0", "false", "no", "off"}


def _load_run_environment(run_dir: Path) -> dict[str, str]:
    path = run_dir / "environment.json"
    if not path.exists():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise RuntimeError(f"invalid environment snapshot in {path}")
    return {
        str(key): str(value)
        for key, value in payload.items()
        if isinstance(key, str) and isinstance(value, str)
    }


def _resolved_root_prefix(run_env: dict[str, str]) -> str:
    prefix = run_env.get("LLOG_ROOT_PREFIX", "llog").strip().strip("/")
    if not prefix:
        raise RuntimeError("LLOG_ROOT_PREFIX must be non-empty for cleanup")
    return prefix


def _resolved_bucket(
    *,
    run_env: dict[str, str],
    scenario_bucket: str | None,
    external_s3: bool,
) -> str:
    if external_s3:
        bucket = run_env.get("LLOG_S3_BUCKET", "").strip()
        if not bucket:
            raise RuntimeError(
                "run used external S3 but environment snapshot does not contain LLOG_S3_BUCKET"
            )
        return bucket
    if isinstance(scenario_bucket, str):
        bucket = scenario_bucket.strip()
        if bucket:
            return bucket
    raise RuntimeError(
        "run used managed MinIO but resolved scenario config does not contain minio_bucket"
    )


def _resolved_endpoint_url(
    run_env: dict[str, str],
    resources: Any,
    *,
    external_s3: bool,
) -> str | None:
    if external_s3:
        value = run_env.get("LLOG_S3_ENDPOINT_URL", "").strip()
        return value or None
    return resources.minio.endpoint_url()


def _resolved_access_key_id(
    resources: Any,
    *,
    external_s3: bool,
) -> str | None:
    if external_s3:
        value = os.environ.get("LLOG_S3_ACCESS_KEY_ID") or os.environ.get("AWS_ACCESS_KEY_ID")
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None
    return resources.minio.root_user


def _resolved_secret_access_key(
    resources: Any,
    *,
    external_s3: bool,
) -> str | None:
    if external_s3:
        value = os.environ.get("LLOG_S3_SECRET_ACCESS_KEY") or os.environ.get(
            "AWS_SECRET_ACCESS_KEY"
        )
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None
    return resources.minio.root_password


def _resolved_session_token() -> str | None:
    value = os.environ.get("LLOG_S3_SESSION_TOKEN") or os.environ.get("AWS_SESSION_TOKEN")
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _resolved_region_name(run_env: dict[str, str], *, default: str) -> str:
    for key in ("LLOG_S3_REGION_NAME", "AWS_REGION", "AWS_DEFAULT_REGION"):
        value = run_env.get(key)
        if value is None:
            continue
        stripped = value.strip()
        if stripped:
            return stripped
    return default


def _delete_bucket_objects(
    *,
    bucket: str,
    prefix: str,
    endpoint_url: str | None,
    access_key_id: str | None,
    secret_access_key: str | None,
    session_token: str | None,
    region_name: str,
) -> int:
    try:
        import boto3
        from botocore.exceptions import (
            BotoCoreError,
            ClientError,
            EndpointConnectionError,
        )
    except ImportError as exc:
        raise _S3Unreachable(f"boto3 not available: {exc}") from exc

    client_kwargs: dict[str, object] = {
        "region_name": region_name,
    }
    if endpoint_url is not None:
        client_kwargs["endpoint_url"] = endpoint_url
    if access_key_id is not None:
        client_kwargs["aws_access_key_id"] = access_key_id
    if secret_access_key is not None:
        client_kwargs["aws_secret_access_key"] = secret_access_key
    if session_token is not None:
        client_kwargs["aws_session_token"] = session_token

    client = boto3.client("s3", **client_kwargs)

    deleted = 0
    paginator = client.get_paginator("list_objects_v2")
    normalized_prefix = prefix.rstrip("/") + "/"
    try:
        for page in paginator.paginate(Bucket=bucket, Prefix=normalized_prefix):
            contents = page.get("Contents") or []
            if not contents:
                continue
            response = client.delete_objects(
                Bucket=bucket,
                Delete={
                    "Objects": [{"Key": obj["Key"]} for obj in contents],
                    "Quiet": True,
                },
            )
            errors = response.get("Errors") or []
            if errors:
                raise RuntimeError(
                    f"failed to delete {len(errors)} object(s) from {bucket}: {errors[:3]}"
                )
            deleted += len(contents)
    except EndpointConnectionError as exc:
        raise _S3Unreachable(f"endpoint unreachable: {exc}") from exc
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"NoSuchBucket", "404", "NotFound"}:
            return deleted
        raise
    except BotoCoreError as exc:
        raise _S3Unreachable(f"boto error: {exc}") from exc

    return deleted


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Delete bucket objects and local Oxia/MinIO state for a load-test run."
        ),
    )
    parser.add_argument("--run-dir", required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = cleanup_run(args.run_dir)
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
