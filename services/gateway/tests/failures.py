"""Run only on the disposable Compose project created by run-e2e.sh."""
import json
import os
import subprocess
import time
from pathlib import Path
from unittest.mock import patch
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

import grpc
from botocore.exceptions import ClientError, ConnectionClosedError

from shared.pkg.py.metadata.v1 import metadata_pb2 as meta, metadata_pb2_grpc
from shared.pkg.py.metadata.v1 import upload_pb2 as upload, upload_pb2_grpc
from s3 import ENDPOINT, client, signed


def wait_ready():
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            with urlopen(ENDPOINT + "/readyz", timeout=5) as response:
                if response.status == 200:
                    return
        except (URLError, TimeoutError):
            pass
        time.sleep(0.5)
    raise TimeoutError("Gateway dependencies did not recover")


def outage(service, owner, guest, obj):
    project = os.environ["COMPOSE_PROJECT_NAME"]
    if not project.startswith("grask-e2e-"):
        raise ValueError("expected isolated E2E project")
    before = owner.head_object(**obj)["VersionId"]
    caller = guest if service == "authz" else owner
    subprocess.run(["docker", "compose", "stop", service], check=True)
    try:
        operations = []
        if service != "quota":
            operations.append((caller.get_object, obj))
        if service != "authz":
            operations.append((owner.put_object, dict(obj, Body=b"replacement")))
        for operation, args in operations:
            try:
                operation(**args)
            except ClientError as exc:
                metadata = exc.response["ResponseMetadata"]
                print(service, operation.__name__, metadata["HTTPStatusCode"], metadata["RequestId"])
                allowed = (503, 504) if service in ("metadata", "storage") else (503,)
                assert metadata["HTTPStatusCode"] in allowed, exc
                assert exc.response["Error"]["Code"] == "ServiceUnavailable", exc
            else:
                raise AssertionError(f"{operation.__name__} succeeded without {service}")
    finally:
        subprocess.run(["docker", "compose", "start", service], check=True)
    wait_ready()
    recovered = caller.get_object(**obj)
    assert recovered["VersionId"] == before
    assert recovered["Body"].read() == b"payload"


def rejected_rpc(method, request, expected):
    try:
        method(request, timeout=5)
    except grpc.RpcError as exc:
        assert exc.code() == expected, exc
        return
    raise AssertionError(f"expected {expected}")


def lost_response(owner, obj):
    # Drop a real successful response at the transport boundary before SDK parsing.
    transport = owner._endpoint.http_session
    send = transport.send
    headers = {}

    def drop(request):
        response = send(request)
        assert response.status_code == 200
        headers.update({k.lower(): v for k, v in response.headers.items()})
        response.raw.close()
        raise ConnectionClosedError(endpoint_url=ENDPOINT)

    with patch.object(transport, "send", drop):
        try:
            owner.put_object(**obj, Body=b"payload")
        except ConnectionClosedError:
            pass
        else:
            raise AssertionError("SDK received a response")
    operation = headers["x-grask-operation-id"]
    version = headers["x-amz-version-id"]
    print("Dropped PUT response", operation, version)
    assert owner.head_object(**obj)["VersionId"] == version
    with grpc.insecure_channel(os.environ["METADATA_GRPC_ADDR"]) as channel:
        catalog = metadata_pb2_grpc.MetadataServiceStub(channel)
        journal = upload_pb2_grpc.UploadServiceStub(channel)
        bucket = catalog.HeadBucket(meta.HeadBucketRequest(bucket_name=obj["Bucket"]), timeout=5)
        entry = catalog.GetObjectMeta(meta.GetObjectMetaRequest(
            bucket_name=obj["Bucket"], key=obj["Key"]), timeout=5)
        request = upload.CommitUploadRequest(operation_id=operation, object=upload.UploadObject(
            bucket_name=obj["Bucket"], key=obj["Key"], bucket_id=bucket.bucket_id,
            owner_id=bucket.owner_id, blob_id=entry.blob_id, size_bytes=entry.size_bytes,
            etag=entry.etag, content_type=entry.content_type))
        result = journal.CommitUpload(request, timeout=5)
        assert result.committed and not result.aborted
        assert result.version.version_id == version == entry.version_id
        assert result.version.object_id == entry.object_id
        assert journal.CommitUpload(request, timeout=5) == result
        changed = upload.CommitUploadRequest()
        changed.CopyFrom(request)
        changed.object.key += "-changed"
        rejected_rpc(journal.CommitUpload, changed, grpc.StatusCode.ALREADY_EXISTS)
        rejected_rpc(journal.AbortUpload, upload.AbortUploadRequest(
            operation_id=operation, owner_id=str(uuid4())), grpc.StatusCode.NOT_FOUND)
        rejected_rpc(journal.AbortUpload, upload.AbortUploadRequest(
            operation_id=operation), grpc.StatusCode.INVALID_ARGUMENT)
        assert journal.AbortUpload(upload.AbortUploadRequest(
            operation_id=operation, owner_id=bucket.owner_id), timeout=5) == result
        retry = owner.put_object(**obj, Body=b"payload")
        assert retry["ResponseMetadata"]["HTTPHeaders"]["x-grask-operation-id"] != operation
        assert retry["VersionId"] != version
        assert owner.head_object(**obj)["VersionId"] == retry["VersionId"]
        assert journal.CommitUpload(request, timeout=5) == result
        assert owner.head_object(**obj)["VersionId"] == retry["VersionId"]
    print("PASS lost response, scoped replay, conflicts and independent PUT")


def run():
    admin, reader = json.loads(Path(".gateway.env").read_text().split("=", 1)[1].strip().strip("'"))
    owner, guest = client(admin), client(reader)
    bucket = f"grask-failure-{uuid4()}"
    obj = dict(Bucket=bucket, Key="object")
    owner.create_bucket(Bucket=bucket)
    lost_response(owner, obj)
    oid = owner.head_object(**obj)["ResponseMetadata"]["HTTPHeaders"]["x-grask-object-id"]
    grant = f"/_grask/grants/{oid}/{reader['user']}"
    signed(admin, "PUT", grant, 204)
    assert guest.get_object(**obj)["Body"].read() == b"payload"
    for service in ("storage", "metadata", "authz", "quota"):
        outage(service, owner, guest, obj)
    signed(admin, "DELETE", grant, 204)
    owner.delete_object(**obj)
    owner.delete_bucket(Bucket=bucket)
    print("PASS dependency outages and recovery")


if __name__ == "__main__":
    run()
