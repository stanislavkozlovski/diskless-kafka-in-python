from __future__ import annotations

import json
import sys
from types import SimpleNamespace
from types import ModuleType
import unittest
from unittest import mock

from pathlib import Path
import tempfile

from loadtest.cleanup import _delete_bucket_objects, cleanup_run


class CleanupTest(unittest.TestCase):
    def test_delete_bucket_objects_scopes_listing_to_root_prefix(self) -> None:
        paginate_calls: list[dict[str, object]] = []
        delete_calls: list[dict[str, object]] = []

        class _FakePaginator:
            def paginate(self, **kwargs: object):
                paginate_calls.append(dict(kwargs))
                return [
                    {
                        "Contents": [
                            {"Key": "public-demo/a"},
                            {"Key": "public-demo/b"},
                        ]
                    },
                    {"Contents": []},
                ]

        class _FakeClient:
            def get_paginator(self, name: str) -> _FakePaginator:
                self_name = "list_objects_v2"
                if name != self_name:
                    raise AssertionError(f"expected paginator {self_name}, got {name}")
                return _FakePaginator()

            def delete_objects(self, **kwargs: object) -> dict[str, object]:
                delete_calls.append(dict(kwargs))
                return {"Errors": []}

        fake_client = _FakeClient()

        fake_boto3 = ModuleType("boto3")
        fake_boto3.client = lambda *_args, **_kwargs: fake_client  # type: ignore[attr-defined]

        fake_exceptions = ModuleType("botocore.exceptions")

        class _FakeBotoCoreError(Exception):
            pass

        class _FakeClientError(Exception):
            pass

        class _FakeEndpointConnectionError(Exception):
            pass

        fake_exceptions.BotoCoreError = _FakeBotoCoreError  # type: ignore[attr-defined]
        fake_exceptions.ClientError = _FakeClientError  # type: ignore[attr-defined]
        fake_exceptions.EndpointConnectionError = _FakeEndpointConnectionError  # type: ignore[attr-defined]

        with mock.patch.dict(
            sys.modules,
            {
                "boto3": fake_boto3,
                "botocore.exceptions": fake_exceptions,
            },
        ):
            deleted = _delete_bucket_objects(
                bucket="demo-bucket",
                prefix="public-demo",
                endpoint_url="https://s3.example.test",
                access_key_id=None,
                secret_access_key=None,
                session_token=None,
                region_name="us-east-1",
            )

        self.assertEqual(2, deleted)
        self.assertEqual(
            [{"Bucket": "demo-bucket", "Prefix": "public-demo/"}],
            paginate_calls,
        )
        self.assertEqual(
            [
                {
                    "Bucket": "demo-bucket",
                    "Delete": {
                        "Objects": [
                            {"Key": "public-demo/a"},
                            {"Key": "public-demo/b"},
                        ],
                        "Quiet": True,
                    },
                }
            ],
            delete_calls,
        )

    def test_cleanup_run_uses_current_env_credentials_for_external_s3(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            run_dir = Path(tmpdir)
            (run_dir / "environment.json").write_text(
                json.dumps(
                    {
                        "LLOG_LOADTEST_EXTERNAL_S3": "1",
                        "LLOG_S3_BUCKET": "demo-bucket",
                        "LLOG_S3_REGION_NAME": "eu-central-1",
                        "LLOG_ROOT_PREFIX": "demo-prefix",
                    }
                ),
                encoding="utf-8",
            )

            fake_resources = SimpleNamespace(
                minio=SimpleNamespace(
                    data_dir=run_dir / "minio" / "data",
                    endpoint_url=lambda: "http://127.0.0.1:19000",
                    root_user="minioadmin",
                    root_password="minioadmin",
                )
            )
            fake_scenario = SimpleNamespace(minio_bucket="ignored-for-external-s3")

            with mock.patch(
                "loadtest.orchestrate.load_stack_resources",
                return_value=fake_resources,
            ), mock.patch(
                "loadtest.orchestrate.load_run_scenario",
                return_value=fake_scenario,
            ), mock.patch(
                "loadtest.cleanup._delete_bucket_objects",
                return_value=3,
            ) as delete_mock, mock.patch.dict(
                "os.environ",
                {
                    "AWS_ACCESS_KEY_ID": "live-access-key",
                    "AWS_SECRET_ACCESS_KEY": "live-secret-key",
                },
                clear=True,
            ):
                report = cleanup_run(run_dir)

        self.assertEqual(3, report["objects_deleted"])
        delete_mock.assert_called_once_with(
            bucket="demo-bucket",
            prefix="demo-prefix",
            endpoint_url=None,
            access_key_id="live-access-key",
            secret_access_key="live-secret-key",
            session_token=None,
            region_name="eu-central-1",
        )


if __name__ == "__main__":
    unittest.main()
