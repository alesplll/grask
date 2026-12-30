"""Crash and recovery checks for the disposable project from run-e2e.sh."""
import http.client
import json
import os
import subprocess
import time
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit
from urllib.request import urlopen
from uuid import uuid4

import grpc
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ConnectionClosedError

import s3
from shared.pkg.py.metadata.v1 import metadata_pb2 as meta, metadata_pb2_grpc
from shared.pkg.py.quota.v1 import quota_pb2 as quota, quota_pb2_grpc


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=90).strip()


def ready():
    # Docker can reassign ephemeral host ports after a hard restart.
    s3.ENDPOINT = "http://" + compose("port", "gateway", "8080")
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            with urlopen(s3.ENDPOINT + "/readyz", timeout=4) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        time.sleep(0.5)
    raise TimeoutError("Gateway recovery")


def interrupt(key, obj, service, bucket):
    # Sign the full PUT but withhold the final byte until the durable charge
    # can be observed independently. Killing the process skips all defers.
    body = b"pending"
    path = f"/{obj['Bucket']}/{obj['Key']}"
    req = AWSRequest(method="PUT", url=s3.ENDPOINT + path, data=body)
    S3SigV4Auth(Credentials(key["id"], key["secret"]), "s3", s3.REGION).add_auth(req)
    conn = http.client.HTTPConnection(urlsplit(s3.ENDPOINT).netloc, timeout=10)
    try:
        conn.putrequest("PUT", path)
        for k, v in req.headers.items():
            conn.putheader(k, v)
        conn.putheader("Content-Length", str(len(body)))
        conn.endheaders(body[:-1])
        deadline = time.monotonic() + 12
        while usage(service, bucket) != (len(body), 1, 0):
            if time.monotonic() > deadline:
                raise TimeoutError("PUT did not reserve quota")
            time.sleep(0.1)
        compose("kill", "-s", "SIGKILL", "gateway")
    finally:
        conn.close()
    compose("start", "gateway")
    ready()


def usage(service, subject):
    record = service.GetUsage(quota.GetUsageRequest(subject_id=subject), timeout=5).usage
    return record.bytes, record.objects, record.buckets


def set_limit(service, subject, size=-1, buckets=-1):
    assert service.SetQuota(quota.SetQuotaRequest(
        subject_id=subject, bytes_limit=size, objects_limit=-1, buckets_limit=buckets,
    ), timeout=5).success


def run():
    if not os.environ["COMPOSE_PROJECT_NAME"].startswith("grask-e2e-"):
        raise ValueError("isolated E2E project required")
    keys = json.loads(Path(".gateway.env").read_text().split("=", 1)[1].strip().strip("'"))
    key = next(k for k in keys if k["admin"])
    user = "user:" + key["user"]
    other = "user:" + next(k["user"] for k in keys if not k["admin"])
    name = f"recovery-{uuid4()}"
    obj = dict(Bucket=name, Key="file")
    ready()
    owner = s3.client(key)
    with grpc.insecure_channel(compose("port", "quota", "50055")) as qc, \
            grpc.insecure_channel(compose("port", "metadata", "50052")) as mc:
        service = quota_pb2_grpc.QuotaServiceStub(qc)
        catalog = metadata_pb2_grpc.MetadataServiceStub(mc)
        before = usage(service, user)
        unaffected = usage(service, other)
        set_limit(service, user, buckets=before[2] + 1)
        owner.create_bucket(Bucket=name)
        s3.denied(owner.create_bucket, {"Bucket": f"full-{uuid4()}"}, "QuotaExceeded")
        info = catalog.HeadBucket(meta.HeadBucketRequest(bucket_name=name), timeout=5)
        bucket = "bucket:" + info.bucket_id
        set_limit(service, bucket, size=7)
        interrupt(key, obj, service, bucket)
        assert usage(service, user) == (before[0]+7, before[1]+1, before[2]+1)
        # Advance only this abandoned reservation past Metadata's 24h lease.
        sql = ("UPDATE upload_operations SET created_at=now()-interval '25 hours' "
               "WHERE version_result IS NULL AND NOT aborted AND object_id IN "
               f"(SELECT id FROM objects WHERE bucket_id='{info.bucket_id}')")
        result = compose("exec", "-T", "postgres-metadata", "sh", "-c",
                         'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
                         "sh", sql)
        assert result == "UPDATE 1", result
        for _ in range(2):
            compose("restart", "metadata")
            ready()
            assert usage(service, bucket) == (0, 0, 0)
            assert usage(service, user) == (before[0], before[1], before[2]+1)
        print("PASS gateway killed after reserve, expired intent recovered twice")

        owner = s3.client(key)
        transport = owner._endpoint.http_session
        send = transport.send

        def lose_after_commit(request):
            response = send(request)
            assert response.status_code == 200
            response.raw.close()
            compose("kill", "-s", "SIGKILL", "gateway", "quota")
            raise ConnectionClosedError(endpoint_url=s3.ENDPOINT)

        with patch.object(transport, "send", lose_after_commit):
            try:
                owner.put_object(**obj, Body=b"durable")
            except ConnectionClosedError:
                pass
            else:
                raise AssertionError("unexpected acknowledgement")
    compose("restart", "quota-redis")
    compose("start", "quota", "gateway")
    ready()
    owner = s3.client(key)
    with grpc.insecure_channel(compose("port", "quota", "50055")) as qc:
        service = quota_pb2_grpc.QuotaServiceStub(qc)
        assert usage(service, bucket) == (7, 1, 0)
        assert usage(service, user) == (before[0]+7, before[1]+1, before[2]+1)
        assert usage(service, other) == unaffected
        s3.denied(owner.put_object, obj, "QuotaExceeded", Body=b"x")
        assert owner.get_object(**obj)["Body"].read() == b"durable"
        compose("stop", "quota")
        try:
            s3.denied(owner.create_bucket, {"Bucket": f"offline-{uuid4()}"}, "ServiceUnavailable")
            assert owner.get_object(**obj)["Body"].read() == b"durable"
            owner.delete_object(**obj)
            owner.delete_bucket(Bucket=name)
        finally:
            compose("start", "quota")
    ready()
    with grpc.insecure_channel(compose("port", "quota", "50055")) as qc:
        service = quota_pb2_grpc.QuotaServiceStub(qc)
        assert usage(service, user) == before
        assert usage(service, bucket) == (0, 0, 0)
        assert usage(service, other) == unaffected
        for subject in (bucket, user):
            service.DeleteSubject(quota.DeleteSubjectRequest(subject_id=subject), timeout=5)
    print("PASS lost commit reply, quota and Redis restart, offline read and delete")


if __name__ == "__main__":
    run()
