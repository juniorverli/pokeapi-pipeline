from __future__ import annotations

import os
import uuid

import pytest

from fake_pokeapi import FakePokeAPI
from pokeapi_pipeline.query import DatasetConfig

AWS_KEY = "testing"
AWS_SECRET = "testing-secret"


@pytest.fixture(scope="session")
def _fake_api_server():
    api = FakePokeAPI().start()
    yield api
    api.stop()


@pytest.fixture
def fake_api(_fake_api_server):
    """Fake PokeAPI with clean request counters for each test."""
    _fake_api_server.hits.clear()
    _fake_api_server.fail_once.clear()
    return _fake_api_server


@pytest.fixture(scope="session")
def s3_endpoint():
    """An S3-compatible endpoint: a real server (RustFS in CI) if configured, otherwise moto.

    CI points `POKEAPI_TEST_S3_ENDPOINT` (with `POKEAPI_TEST_S3_KEY` and
    `POKEAPI_TEST_S3_SECRET`) at a real RustFS container. Locally the tests fall
    back to moto's in-process S3 server, so no Docker is needed.
    """
    endpoint = os.getenv("POKEAPI_TEST_S3_ENDPOINT")
    if endpoint:
        yield {
            "endpoint": endpoint,
            "key": os.environ["POKEAPI_TEST_S3_KEY"],
            "secret": os.environ["POKEAPI_TEST_S3_SECRET"],
            "backend": "s3-server",
        }
        return
    from moto.server import ThreadedMotoServer

    server = ThreadedMotoServer(port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    yield {
        "endpoint": f"http://{host}:{port}",
        "key": AWS_KEY,
        "secret": AWS_SECRET,
        "backend": "moto",
    }
    server.stop()


@pytest.fixture
def s3_bucket(s3_endpoint):
    """A fresh bucket on the S3 endpoint; yields (bucket_url, credentials, config factory)."""
    import boto3

    bucket = f"pokeapi-test-{uuid.uuid4().hex[:12]}"
    client = boto3.client(
        "s3",
        endpoint_url=s3_endpoint["endpoint"],
        aws_access_key_id=s3_endpoint["key"],
        aws_secret_access_key=s3_endpoint["secret"],
        region_name="us-east-1",
    )
    client.create_bucket(Bucket=bucket)
    credentials = {
        "endpoint_url": s3_endpoint["endpoint"],
        "aws_access_key_id": s3_endpoint["key"],
        "aws_secret_access_key": s3_endpoint["secret"],
        "region_name": "us-east-1",
    }

    def dataset_config(dataset: str = "pokeapi") -> DatasetConfig:
        return DatasetConfig(
            root=f"s3://{bucket}/{dataset}",
            endpoint_url=s3_endpoint["endpoint"],
            access_key_id=s3_endpoint["key"],
            secret_access_key=s3_endpoint["secret"],
        )

    yield f"s3://{bucket}", credentials, dataset_config

    # Leave the endpoint clean (matters for a long-lived server).
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            client.delete_object(Bucket=bucket, Key=obj["Key"])
    client.delete_bucket(Bucket=bucket)
