"""Shared fixtures. AWS is a moto server on 127.0.0.1; no test can reach the real one."""

import atexit
import importlib.util
import io
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(Path(__file__).parent)]

for _name in [name for name in os.environ if name.startswith(("AWS_", "SQS_", "HERMES_"))]:
    del os.environ[_name]
AWS_ENV = {
    "AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing", "AWS_DEFAULT_REGION": "us-east-1",
    "AWS_EC2_METADATA_DISABLED": "true", "AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    # Anything that is not on this machine goes to a closed port.
    "HTTP_PROXY": "http://127.0.0.1:9", "HTTPS_PROXY": "http://127.0.0.1:9", "NO_PROXY": "127.0.0.1,localhost",
}
os.environ.update(AWS_ENV)
# The plugin's own key. The one in AWS_ENV stands for the host's, which the plugin must never use.
PLUGIN_KEYS = {"SQS_ACCESS_KEY_ID": "plugin-key", "SQS_SECRET_ACCESS_KEY": "plugin-secret"}
# For the tests that import Hermes in this process: never the user's own Hermes home.
os.environ["HERMES_HOME"] = tempfile.mkdtemp(prefix="hermes-sqs-test-")
atexit.register(shutil.rmtree, os.environ["HERMES_HOME"], ignore_errors=True)

import boto3
import pytest
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from moto.server import DomainDispatcherApplication, create_backend_app
from werkzeug.serving import make_server

from aws_proxy import Proxy

HERMES = importlib.util.find_spec("gateway") is not None and importlib.util.find_spec("hermes_cli") is not None
needs_hermes = pytest.mark.skipif(not HERMES, reason="Hermes is not importable; see README, Tests")


def signer(environ):
    """Whose key signed this request, checked the way AWS does it. A wrong secret, region or an extra session token shows in
    the name, so that no test takes it for the plugin's."""
    fields = dict(part.strip().split("=", 1) for part in environ.get("HTTP_AUTHORIZATION", "=").partition(" ")[2].split(","))
    key, _, region, service, _ = fields["Credential"].split("/")
    body = environ["wsgi.input"].read(int(environ.get("CONTENT_LENGTH") or 0))
    environ["wsgi.input"] = io.BytesIO(body)
    headers = {name: environ.get("HTTP_" + name.upper().replace("-", "_")) or environ[name.upper().replace("-", "_")]
               for name in fields["SignedHeaders"].split(";")}
    request = AWSRequest(environ["REQUEST_METHOD"], f"https://{environ['HTTP_HOST']}{environ['PATH_INFO']}", headers, body)
    request.context["timestamp"] = environ["HTTP_X_AMZ_DATE"]
    secrets = {"testing": "testing", PLUGIN_KEYS["SQS_ACCESS_KEY_ID"]: PLUGIN_KEYS["SQS_SECRET_ACCESS_KEY"]}
    auth = SigV4Auth(Credentials(key, secrets.get(key, "unknown")), service, region)
    signature = auth.signature(auth.string_to_sign(request, auth.canonical_request(request)), request)
    host = environ["HTTP_HOST"]
    return key + "".join(why for why, wrong in {
        " (wrong secret)": signature != fields["Signature"], " (session token)": "HTTP_X_AMZ_SECURITY_TOKEN" in environ,
        f" ({region})": not host.startswith("127.") and f".{region}." not in host}.items() if wrong)


class FakeAws:
    """moto behind a switch: ``error`` makes every call (or those whose target contains ``only``) fail."""

    def __init__(self):
        self._app = DomainDispatcherApplication(create_backend_app)
        self.error, self.only = None, ""
        self.calls = []
        self.signers = {}  # signer(), an access key id if all is well -> the calls it signed
        self._server = make_server("127.0.0.1", 0, self._wsgi, threaded=True)
        self.url = f"http://127.0.0.1:{self._server.server_port}"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()
        self.proxy = Proxy(Path(tempfile.mkdtemp(dir=os.environ["HERMES_HOME"])), self._server.server_port)
        self.sqs = boto3.client("sqs", endpoint_url=self.url)
        self.dynamodb = boto3.resource("dynamodb", endpoint_url=self.url)
        self._count = 0

    def _wsgi(self, environ, start_response):
        target = environ.get("HTTP_X_AMZ_TARGET", "").rpartition(".")[2]
        self.calls.append(target)
        self.signers.setdefault(signer(environ), []).append(target)
        if self.error and self.only in target:
            status, code = self.error
            start_response(f"{status} Error", [("Content-Type", "application/x-amz-json-1.0")])
            return [json.dumps({"__type": f"com.amazonaws.sqs#{code}", "message": "secret-arn"}).encode()]
        return self._app(environ, start_response)

    def fail(self, status=None, code="", only=""):
        self.error, self.only = (status, code) if status else None, only

    def close(self):
        self._server.shutdown()

    def queue(self, prefix="requests", **attributes):
        self._count += 1
        suffix = ".fifo" if "FifoQueue" in attributes else ""
        url = self.sqs.create_queue(QueueName=f"{prefix}-{self._count}{suffix}", Attributes=attributes)["QueueUrl"]
        return url.replace(self.url, "https://sqs.us-east-1.amazonaws.com")

    def table(self):
        self._count += 1
        return self.dynamodb.create_table(
            TableName=f"replies-{self._count}", BillingMode="PAY_PER_REQUEST",
            KeySchema=[{"AttributeName": "request_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "request_id", "AttributeType": "S"}]).name

    def put(self, queue_url, body=None, **fields):
        return self.sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(fields) if body is None else body)[
            "MessageId"]

    def item(self, table, request_id):
        return self.dynamodb.Table(table).get_item(Key={"request_id": request_id}).get("Item")

    def messages(self, queue_url):
        """Take everything that is visible now."""
        taken = []
        while batch := self.sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10,
                                                MessageAttributeNames=["All"]).get("Messages"):
            for message in batch:
                self.sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
            taken += batch
        return taken

    def held(self, queue_url):
        """Messages somebody received and did not delete yet."""
        return int(self.sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["All"])[
            "Attributes"]["ApproximateNumberOfMessagesNotVisible"])

    def left(self, queue_url):
        """Messages in the queue, visible or held."""
        return self.held(queue_url) + int(self.sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["All"])[
            "Attributes"]["ApproximateNumberOfMessages"])


@pytest.fixture(scope="session")
def aws_server():
    server = FakeAws()
    yield server
    server.close()


@pytest.fixture
def aws(aws_server):
    aws_server.calls.clear()
    aws_server.signers.clear()
    aws_server.proxy.asked.clear()
    yield aws_server
    aws_server.fail()


def wait_for(check, timeout=30.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := check():
            return value
        time.sleep(0.05)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}")
