"""End to end: ``hermes gateway run`` as its own process, with the plugin dropped into a temporary
HERMES_HOME. Only the model endpoint and AWS are local stand-ins; no Hermes code is patched."""

import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from aws_proxy import plant
from conftest import AWS_ENV, PLUGIN_KEYS, ROOT, needs_hermes, wait_for

pytestmark = needs_hermes


class Gateway:
    def __init__(self, home, aws, model, queue_url, config=None, **env):
        # Not $HOME/.hermes: Hermes refuses to open that one when it notices it runs under a test.
        self.home, self.aws, self.queue_url = home / "hermes-home", aws, queue_url
        self.home.mkdir(parents=True)
        shutil.copytree(ROOT / "sqs", self.home / "plugins" / "sqs", ignore=shutil.ignore_patterns("__pycache__"))
        settings = {
            "model": {"provider": "custom", "base_url": model.url, "api_key": "none", "default": "fake",
                      "context_length": 200_000},
            "plugins": {"enabled": ["sqs-platform"]},
            "platforms": {"sqs": {"enabled": True}},
            "terminal": {"cwd": str(home)},
            "agent": {"api_max_retries": 1},
        }
        settings.update(config or {})
        self.settings = settings
        (self.home / "config.yaml").write_text(json.dumps(settings))  # JSON is YAML
        paths = [p for p in sys.path if p and not p.startswith(str(ROOT))]
        self.env = {
            "PATH": os.environ["PATH"], "HOME": str(home), "HERMES_HOME": str(self.home), "TMPDIR": str(home),
            "PYTHONPATH": os.pathsep.join(paths), "PYTHONUNBUFFERED": "1", **AWS_ENV, **PLUGIN_KEYS,
            **aws.proxy.environment(), "SQS_QUEUE_URL": queue_url,
            "SQS_ALLOWED_USERS": queue_url.rpartition("/")[2], **env}
        self.log_path = home / "gateway.log"
        self.process, self.socket_dirs = None, set()

    def start(self, ready="Polling queue"):
        before = self.log().count(ready)
        with self.log_path.open("ab") as log:
            self.process = subprocess.Popen(
                [sys.executable, "-m", "hermes_cli.main", "gateway", "run", "-vv", "--force"],
                env=self.env, cwd=self.home.parent, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        wait_for(lambda: self.log().count(ready) > before or self.process.poll() is not None
                 or "No messaging platforms enabled" in self.log(), 60, "the gateway to start")
        assert self.log().count(ready) > before, self.log()[-4000:]
        pointer = self.home / "gateway.sock.path"  # Hermes puts its control socket in /tmp when the home's path is long
        if pointer.exists():
            self.socket_dirs.add(Path(pointer.read_text().strip()).parent)
        return self

    def stop(self, sig=signal.SIGTERM, timeout=60):
        if self.process and self.process.poll() is None:
            self.process.send_signal(sig)
            self.process.wait(timeout)

    def log(self):
        return self.log_path.read_text(errors="replace") if self.log_path.exists() else ""

    def plugin_log(self):
        """What the plugin itself logs at INFO and above."""
        return "\n".join(line for line in self.log().splitlines()
                         if "hermes_plugins.sqs" in line and " DEBUG " not in line)

    def rows(self):
        path = next(self.home.glob("plugin-data/*/requests.db"))
        with sqlite3.connect(path) as conn:
            return dict(conn.execute("SELECT request_id, state FROM requests"))

    def hermes(self, *args):
        done = subprocess.run([sys.executable, "-m", "hermes_cli.main", *args], env=self.env, cwd=self.home.parent,
                              capture_output=True, text=True, timeout=90, stdin=subprocess.DEVNULL)
        return done.returncode, done.stdout + done.stderr

    def schedule_alert(self):
        script = self.home / "scripts" / "door.sh"
        script.parent.mkdir(exist_ok=True)
        script.write_text("echo The door is open.\n")
        code, output = self.hermes("cron", "create", "--name", "door", "--script", "door.sh", "--no-agent",
                                   "--deliver", "sqs:alert", "0 0 1 1 *")
        assert code == 0, output
        jobs = json.loads((self.home / "cron" / "jobs.json").read_text())
        return (jobs["jobs"] if isinstance(jobs, dict) else jobs)[0]["id"]


@pytest.fixture
def model():
    from fake_model import FakeModel
    fake = FakeModel()
    yield fake
    fake.close()


@pytest.fixture
def gateway(tmp_path_factory, aws, model):
    """Factory: ``gateway(queue_url, **env)`` starts one; all are stopped at the end."""
    started = []

    def make(queue_url, config=None, ready="Polling queue", **env):
        started.append(Gateway(tmp_path_factory.mktemp("gw"), aws, model, queue_url, config, **env))
        return started[-1].start(ready)

    yield make
    for one in started:
        try:
            one.stop(timeout=15)
        except subprocess.TimeoutExpired:
            one.stop(signal.SIGKILL)
        for path in one.socket_dirs:
            shutil.rmtree(path, ignore_errors=True)


def reply(aws, table, request_id, timeout=40.0):
    return wait_for(lambda: aws.item(table, request_id), timeout, f"the reply to {request_id}")


def test_answers_and_follow_ups(aws, model, gateway):
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[say The answer is 42.]]", request_id="quick", conversation_id="a", sender="tester")
    item = reply(aws, table, "quick")
    assert (item["status"], item["text"], item["conversation_id"], item["error"], item["truncated"]) == (
        "ok", "The answer is 42.", "a", None, False)
    assert item["ttl"] == item["completed_at"] + 86_400

    # A follow-up in the same conversation sees the history; another conversation does not.
    aws.put(queue, text="[[history now]]", request_id="follow", conversation_id="a")
    assert reply(aws, table, "follow")["text"] == "say The answer is 42. | history now"
    aws.put(queue, text="[[history alone]]", request_id="other", conversation_id="b")
    assert reply(aws, table, "other")["text"] == "history alone"

    # Slash text is only text.
    aws.put(queue, text="/stop [[say not a command]]", request_id="slash", conversation_id="h")
    assert reply(aws, table, "slash")["text"] == "not a command"
    aws.put(queue, text="restart gateway", request_id="restart", conversation_id="h")
    assert reply(aws, table, "restart")["text"].startswith("no command")

    assert gw.process.poll() is None and aws.left(queue) == 0
    # The reply is in the table a moment before the plugin notes that it was sent.
    wait_for(lambda: set(gw.rows().values()) == {"done"}, what="the outcomes")
    assert "quick" in gw.plugin_log()
    assert "[[" not in gw.plugin_log() and "The answer is 42" not in gw.plugin_log()


def test_codex_app_server_reply(aws, model, gateway, tmp_path):
    """This runtime returns an answer without going through Hermes' turn finalizer."""
    codex = tmp_path / "codex"
    codex.write_text("""#!/usr/bin/env -S python3 -I
import json, sys

if "--version" in sys.argv:
    print("codex-cli 0.150.0")
    sys.exit()

def send(**message):
    print(json.dumps(message), flush=True)

for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    if request["method"] == "thread/start":
        send(id=request["id"], result={"thread": {"id": "thread"}})
    elif request["method"] == "turn/start":
        turn = {"id": "turn"}
        ids = {"threadId": "thread", "turnId": "turn"}
        send(id=request["id"], result={"turn": turn})
        send(method="turn/started", params={**ids, "turn": turn})
        send(method="item/completed", params={**ids, "item": {"type": "agentMessage", "id": "reply", "text": "Yes."}})
        send(method="turn/completed", params={**ids, "turn": {**turn, "status": "completed"}})
    else:
        send(id=request["id"], result={})
""")
    codex.chmod(0o700)
    queue, table = aws.queue(), aws.table()
    gateway(queue, SQS_REPLY_TABLE=table, config={
        "model": {"provider": "fake", "default": "fake", "openai_runtime": "codex_app_server",
                  "codex_bin": str(codex), "context_length": 200_000},
        "providers": {"fake": {"base_url": model.url, "api_key": "none", "default_model": "fake"}}})
    aws.put(queue, text="Ready?", request_id="r-1")
    item = reply(aws, table, "r-1")
    assert (item["status"], item["text"], model.turns) == ("ok", "Yes.", []), item


def test_requests_that_hermes_turns_away_run_later(aws, model, gateway):
    """During hermes pause and at the limit for sessions."""
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table, config={"max_concurrent_sessions": 1})
    aws.put(queue, text="[[say hello]]", request_id="a-0", conversation_id="a")
    assert reply(aws, table, "a-0")["text"] == "hello"
    assert gw.hermes("pause")[0] == 0
    aws.put(queue, text="[[say resumed]]", request_id="a-1", conversation_id="a")
    wait_for(lambda: "did not take request a-1" in gw.plugin_log(), what="the refusal")
    assert gw.hermes("resume")[0] == 0
    item = reply(aws, table, "a-1")
    assert (item["status"], item["text"]) == ("ok", "resumed")
    aws.put(queue, text="[[slow 6 first]]", request_id="a-2", conversation_id="b")
    wait_for(lambda: "slow 6 first" in model.turns, what="the slow turn")
    aws.put(queue, text="[[say second]]", request_id="a-3", conversation_id="c")
    assert reply(aws, table, "a-2")["text"] == "first"
    item = reply(aws, table, "a-3")
    assert (item["status"], item["text"]) == ("ok", "second") and "did not take request a-3" in gw.plugin_log()
    assert sorted(model.turns) == ["say hello", "say resumed", "say second", "slow 6 first"]


def test_overlapping_requests(aws, model, gateway):
    """Two in one conversation while a third runs in another, and one that expires while it waits. The first
    turn is longer than the adapter's checks for a turn that Hermes dropped."""
    queue, table = aws.queue(), aws.table()
    gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[slow 12 first]]", request_id="o-1", conversation_id="c")
    wait_for(lambda: "slow 12 first" in model.turns, what="the slow turn")
    aws.put(queue, text="[[say second]]", request_id="o-2", conversation_id="c")
    aws.put(queue, text="[[say too late]]", request_id="o-4", conversation_id="c", expires_at=time.time() + 1)
    aws.put(queue, text="[[say elsewhere]]", request_id="o-3", conversation_id="d")
    assert reply(aws, table, "o-3")["text"] == "elsewhere"
    assert aws.item(table, "o-1") is None and aws.item(table, "o-2") is None
    assert reply(aws, table, "o-1")["text"] == "first"
    assert reply(aws, table, "o-2")["text"] == "second"
    assert reply(aws, table, "o-4")["status"] == "expired"
    assert sorted(model.turns) == ["say elsewhere", "say second", "slow 12 first"]


def test_cancel(aws, model, gateway):
    """The running turn stops, the one behind it runs and remembers the conversation. Too late changes nothing."""
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[say hello]]", request_id="c-1", conversation_id="k")
    assert reply(aws, table, "c-1")["text"] == "hello"
    aws.put(queue, text="[[slow 60 never heard]]", request_id="c-2", conversation_id="k")
    wait_for(lambda: "slow 60 never heard" in model.turns, what="the slow turn")
    aws.put(queue, text="[[say dropped in line]]", request_id="c-3", conversation_id="k")
    aws.put(queue, text="[[history after]]", request_id="c-4", conversation_id="k")
    wait_for(lambda: aws.held(queue) == 2, what="the waiting requests to be received")
    began = time.monotonic()
    for name in ("c-1", "c-3", "c-2"):
        aws.put(queue, cancel=name, conversation_id="k")
    assert reply(aws, table, "c-2")["error"]["code"] == "cancelled" and time.monotonic() - began < 15
    assert reply(aws, table, "c-3")["error"]["code"] == "cancelled"
    after = reply(aws, table, "c-4")
    assert after["status"] == "ok" and after["text"].startswith("say hello") and after["text"].endswith("history after")
    assert aws.item(table, "c-1")["text"] == "hello" and "say dropped in line" not in model.turns
    wait_for(lambda: aws.left(queue) == 0, what="an empty queue")

    # A command it runs is stopped too.
    aws.put(queue, text=f"[[run sleep 5 && touch {gw.home.parent}/late]]", request_id="c-5", conversation_id="k")
    wait_for(lambda: any(turn.startswith("run sleep") for turn in model.turns), what="the command")
    time.sleep(1.5)
    aws.put(queue, cancel="c-5", conversation_id="k")
    assert reply(aws, table, "c-5")["error"]["code"] == "cancelled"
    time.sleep(5)
    assert not (gw.home.parent / "late").exists()


def test_only_the_final_answer(aws, model, gateway):
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[run echo tool-output-7]]", request_id="tool", conversation_id="e")
    item = reply(aws, table, "tool")
    assert item["status"] == "ok" and item["text"].startswith("Done:") and "tool-output-7" in item["text"]
    assert "Let me look" not in item["text"]

    # Nobody can answer a question or approve a command, and neither waits for a timeout.
    aws.put(queue, text="[[clarify x]]", request_id="clarify", conversation_id="f")
    text = reply(aws, table, "clarify")["text"]
    assert text.startswith("Nobody answered") and "could not be delivered" in text
    victim = gw.home.parent / "victim"
    victim.mkdir()
    aws.put(queue, text=f"[[run rm -rf {victim}]]", request_id="approval", conversation_id="g")
    item = reply(aws, table, "approval")
    assert item["status"] == "ok" and "BLOCKED" in item["text"] and victim.exists(), item

    # Hermes would take the path and the image out of the text to send them as attachments.
    report = gw.home.parent / "report.pdf"
    report.write_bytes(b"%PDF-1.4")
    aws.put(queue, text=f"[[file {report}]]", request_id="file", conversation_id="k")
    assert reply(aws, table, "file")["text"] == (
        f"The report is at {report} and the chart is ![chart](https://example.com/a.png) here.")


def test_a_subagent_is_waited_for_and_does_not_answer_the_request(aws, model, gateway):
    queue, table = aws.queue(), aws.table()
    gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[delegate slow 2 child-answer]]", request_id="parent", conversation_id="a")
    item = reply(aws, table, "parent")
    assert "slow 2 child-answer" in model.turns
    assert item["status"] == "ok" and item["text"].startswith("Done:") and "child-answer" in item["text"], item


def test_the_model_fails(aws, model, gateway):
    queue, table = aws.queue(), aws.table()
    gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[fail please]]", request_id="fails", conversation_id="i")
    item = reply(aws, table, "fails")
    assert (item["status"], item["text"], item["error"]["code"]) == ("error", "", "agent_failed")
    aws.put(queue, text="[[say recovered]]", request_id="after-fail", conversation_id="i")
    assert reply(aws, table, "after-fail")["text"] == "recovered"


def test_expired_malformed_and_duplicate_messages_never_reach_the_model(aws, model, gateway):
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[say original]]", request_id="same", conversation_id="a")
    assert reply(aws, table, "same")["text"] == "original"
    aws.put(queue, text="[[say late]]", request_id="late", expires_at=time.time() - 5)
    assert reply(aws, table, "late")["status"] == "expired"
    aws.put(queue, text="[[say typo]]", request_id="typo", expiresAt=1)
    assert reply(aws, table, "typo")["error"]["code"] == "malformed"
    message_id = aws.put(queue, body='{"text": "[[say cut off')
    assert reply(aws, table, message_id)["error"]["code"] == "malformed"
    aws.put(queue, text="[[say changed]]", request_id="same", conversation_id="a")
    wait_for(lambda: "duplicate of request same" in gw.log(), what="the duplicate to be dropped")
    assert aws.item(table, "same")["text"] == "original"
    assert model.turns == ["say original"]
    wait_for(lambda: aws.left(queue) == 0, what="an empty queue")


def test_aws_outage(aws, model, gateway):
    """AWS goes away in the middle of a turn and comes back."""
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table)
    aws.put(queue, text="[[slow 2 through the outage]]", request_id="outage-1", conversation_id="k")
    wait_for(lambda: "slow 2 through the outage" in model.turns, what="the slow turn")
    aws.fail(503, "ServiceUnavailable")
    wait_for(lambda: "Could not deliver the reply to request outage-1" in gw.log(), 60, "a failed reply")
    wait_for(lambda: "Receive failed (ServiceUnavailable)" in gw.log(), 60, "a failed receive")
    aws.fail()
    aws.put(queue, text="[[say back again]]", request_id="outage-2", conversation_id="k")
    assert reply(aws, table, "outage-2", 90)["text"] == "back again"
    assert reply(aws, table, "outage-1", 90)["text"] == "through the outage"
    assert model.turns == ["slow 2 through the outage", "say back again"]
    assert "secret-arn" not in gw.plugin_log()


def next_reply(aws, replies, timeout=60):
    message, = wait_for(lambda: aws.messages(replies), timeout, "a reply message")
    record = json.loads(message["Body"])
    assert message["MessageAttributes"]["request_id"]["StringValue"] == record["request_id"]
    return record


def test_crash_in_the_middle_of_a_turn(aws, model, gateway):
    queue, replies = aws.queue(), aws.queue("replies")
    gw = gateway(queue, SQS_REPLY_QUEUE_URL=replies)
    aws.put(queue, text="[[say once]]", request_id="r-once")
    assert next_reply(aws, replies)["text"] == "once"
    aws.put(queue, text="[[slow 30 never seen]]", request_id="r-crash", conversation_id="x")
    wait_for(lambda: "slow 30 never seen" in model.turns, what="the slow turn")
    aws.put(queue, text="[[say waited]]", request_id="r-waiting", conversation_id="x")
    wait_for(lambda: aws.held(queue) == 1, what="the second request to be received")
    gw.stop(signal.SIGKILL)
    assert gw.rows()["r-crash"] == "running" and "r-waiting" not in gw.rows()
    aws.put(queue, text="[[say once]]", request_id="r-once")
    aws.put(queue, text="[[slow 30 never seen]]", request_id="r-crash", conversation_id="x")
    gw.start()
    record = next_reply(aws, replies)
    assert (record["request_id"], record["status"], record["error"]["code"]) == ("r-crash", "error", "interrupted")
    wait_for(lambda: gw.log().count("Dropped a duplicate") == 2, what="both duplicates to be dropped")
    # The one that had not started comes back from SQS after its visibility timeout and runs normally.
    record = next_reply(aws, replies, 90)
    assert (record["request_id"], record["text"]) == ("r-waiting", "waited")
    assert model.turns == ["say once", "slow 30 never seen", "say waited"]


def test_clean_stop_in_the_middle_of_a_turn(aws, model, gateway):
    queue, replies = aws.queue(), aws.queue("replies")
    gw = gateway(queue, SQS_REPLY_QUEUE_URL=replies,
                 config={"agent": {"api_max_retries": 1, "restart_drain_timeout": 3}})
    aws.put(queue, text="[[slow 100 cut short]]", request_id="r-stop", conversation_id="y")
    wait_for(lambda: "slow 100 cut short" in model.turns, what="the slow turn")
    aws.put(queue, text="[[say after the restart]]", request_id="r-later", conversation_id="y")
    wait_for(lambda: aws.held(queue) == 1, what="the second request to be received")
    aws.calls.clear()
    gw.stop(timeout=20)
    assert "ChangeMessageVisibility" in aws.calls  # the waiting one was handed back
    record = next_reply(aws, replies)
    assert (record["request_id"], record["error"]["code"]) == ("r-stop", "interrupted")
    assert gw.rows() == {"r-stop": "done"}
    gw.start()
    record = next_reply(aws, replies)
    assert (record["request_id"], record["text"]) == ("r-later", "after the restart")
    time.sleep(5)  # would Hermes resume the stopped turn on its own?
    assert model.turns == ["slow 100 cut short", "say after the restart"]
    assert aws.messages(replies) == []


def hold_answer(model, text):
    answer, reloaded = model.answer, threading.Event()

    def during_reload(body):
        result = answer(body)
        if result[1] and result[1].get("content") == text:
            reloaded.wait(30)
        return result
    model.answer = during_reload
    return reloaded


def test_installing_another_plugin_keeps_the_adapter_running(aws, model, gateway):
    from gateway.control_socket import query_gateway_control, reload_gateway_plugins
    queue, table, outbound = aws.queue(), aws.table(), aws.queue("outbound")
    gw = gateway(queue, SQS_REPLY_TABLE=table, SQS_OUTBOUND_QUEUE_URL=outbound,
                 config={"plugins": {"enabled": ["sqs-platform", "other"]}})
    job = gw.schedule_alert()
    reloaded = hold_answer(model, "first")
    aws.put(queue, text="[[say first]]", request_id="r-1", conversation_id="a")
    wait_for(lambda: "say first" in model.turns and not aws.left(queue), what="the running turn")
    aws.put(queue, text="[[say second]]", request_id="r-2", conversation_id="a")
    wait_for(lambda: aws.held(queue) == 1, what="the waiting request")

    other = gw.home / "plugins" / "other"
    other.mkdir()
    (other / "plugin.yaml").write_text("name: other\nversion: 0.0.1\ndescription: Other plugin\n")
    (other / "__init__.py").write_text("def register(ctx):\n    pass\n")
    result = reload_gateway_plugins(gw.home)
    reloaded.set()
    assert result and result["reloaded"] and "other" in result["plugins"], result
    assert result["platforms_restarted"] == [] and gw.log().count("Polling queue") == 1
    aws.put(queue, text="[[say third]]", request_id="r-3", conversation_id="b")
    assert [reply(aws, table, key)["text"] for key in ("r-1", "r-2", "r-3")] == ["first", "second", "third"]
    assert sorted(model.turns) == ["say first", "say second", "say third"]

    # Reload the other plugin once more with the queue idle.
    (other / "__init__.py").write_text("def register(ctx):\n    pass\n# Updated\n")
    result = reload_gateway_plugins(gw.home)
    assert result and result["reloaded"] and result["platforms_restarted"] == [], result
    assert result["adapters_rewired"] == 1 and gw.log().count("Polling queue") == 1

    # The gateway must send it itself. A standalone retry would hide a broken live adapter.
    result = query_gateway_control(gw.home, "cron-run-now", params={"home": str(gw.home), "job_id": job})
    assert result and result["body"]["claimed"], result
    message, = wait_for(lambda: aws.messages(outbound), what="the scheduled message")
    assert "The door is open." in json.loads(message["Body"])["text"]
    gw.stop()
    assert "falling back to standalone" not in gw.log() and "plugin activation has been disposed" not in gw.log()
    assert "delivered to sqs:alert via live adapter" in gw.log()


@pytest.mark.parametrize("busy", [False, True], ids=["idle", "mid-turn"])
def test_reinstalling_the_same_files_keeps_the_adapter_running(aws, model, gateway, busy):
    from gateway.control_socket import reload_gateway_plugins
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table)
    reloaded = hold_answer(model, "during")
    if busy:
        aws.put(queue, text="[[say before]]", request_id="before")
        assert reply(aws, table, "before")["text"] == "before"
        aws.put(queue, text="[[say during]]", request_id="during")
        wait_for(lambda: "say during" in model.turns, what="the running turn")

    # A new import for the hooks, but Hermes keeps the adapter when the bytes are the same.
    for source in (gw.home / "plugins" / "sqs").glob("*.py"):
        source.write_bytes(source.read_bytes())
    result = reload_gateway_plugins(gw.home)
    reloaded.set()
    assert result and result["reloaded"] and result["platforms_restarted"] == [], result
    assert result["adapters_rewired"] == 1 and gw.log().count("Polling queue") == 1
    if busy:
        assert reply(aws, table, "during", 10)["text"] == "during"
    aws.put(queue, text="[[say after]]", request_id="after")
    assert reply(aws, table, "after", 10)["text"] == "after"
    assert model.turns == (["say before", "say during"] if busy else []) + ["say after"]


def update_plugin(gw):
    from gateway.control_socket import reload_gateway_plugins
    with (gw.home / "plugins" / "sqs" / "adapter.py").open("a") as source:
        source.write("\n# New revision\n")
    result = reload_gateway_plugins(gw.home)
    assert result and result["reloaded"] and result["platforms_restarted"] == ["sqs"], result


def test_two_plugin_updates_during_a_turn(aws, model, gateway):
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table, SQS_MAX_REPLY_CHARS="16",
                 config={"agent": {"api_max_retries": 1, "restart_drain_timeout": 8},
                         "display": {"show_reasoning": True, "runtime_footer": {"enabled": True}}})
    answer, finish = model.answer, threading.Event()

    def during_reload(body):
        result = answer(body)
        if result[1] and result[1].get("content") == "short":
            wait_for(lambda: "sqs waits for" in gw.log(), 10, "the old adapter to drain")
            result[1]["reasoning_content"] = "This is reasoning, not the answer."
        if result[1] and result[1].get("content") == "long":
            finish.wait(15)
        return result
    model.answer = during_reload
    aws.put(queue, text="[[say long]]", request_id="long", conversation_id="a")
    wait_for(lambda: "say long" in model.turns, what="the long turn")
    aws.put(queue, text="[[say short]]", request_id="short", conversation_id="b")
    wait_for(lambda: "say short" in model.turns and not aws.left(queue), what="both running turns")
    aws.put(queue, text="[[say waiting]]", request_id="waiting", conversation_id="b")
    wait_for(lambda: aws.held(queue) == 1, what="the waiting request")

    drain = time.monotonic()
    with ThreadPoolExecutor(2) as pool:
        try:
            first = pool.submit(update_plugin, gw)
            wait_for(lambda: "sqs waits for" in gw.log(), 10, "the old adapter to drain")
            drain = time.monotonic()
            aws.put(queue, text="[[say during]]", request_id="during", conversation_id="c")
            for name in ("short", "waiting", "during"):
                item = reply(aws, table, name, 6)
                assert item["text"] == name and not item["truncated"], item
            before = gw.log().count("Re-wired plugin handlers")
            second = pool.submit(update_plugin, gw)
            wait_for(lambda: gw.log().count("Re-wired plugin handlers") > before, 5, "the second reload")
            assert not first.done() and not aws.item(table, "long")
        finally:
            # Every 0.5 s Hermes looks whether the model still works. If not, it stops the adapter, even when the
            # answer is still on its way there. End the last turn right after a look.
            time.sleep((drain + 0.1 - time.monotonic()) % 0.5)
            finish.set()
        first.result()
        second.result()
    assert reply(aws, table, "long", 5)["text"] == "long"
    assert sorted(model.turns) == ["say during", "say long", "say short", "say waiting"]
    assert not aws.left(queue) and "disconnect error" not in gw.log()


def test_plugin_update_without_a_drain(aws, model, gateway):
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table, SQS_MAX_CONCURRENCY="2")
    aws.put(queue, text="[[slow 30 cut short]]", request_id="r-long", conversation_id="a")
    wait_for(lambda: "slow 30 cut short" in model.turns and not aws.left(queue), what="the running turn")
    aws.put(queue, text="[[say second]]", request_id="r-waiting", conversation_id="a")
    wait_for(lambda: aws.held(queue) == 1, what="the waiting request")
    update_plugin(gw)
    assert gw.log().count("Polling queue") == 2 and "disconnect error" not in gw.log()
    assert reply(aws, table, "r-long", 5)["error"]["code"] == "interrupted"
    assert reply(aws, table, "r-waiting", 12)["text"] == "second"
    wait_for(lambda: gw.rows() == {"r-long": "done", "r-waiting": "done"}, what="both outcomes")
    assert model.turns == ["slow 30 cut short", "say second"] and not aws.left(queue)


def test_disabling_the_plugin_does_not_start_a_request_without_hooks(aws, model, gateway):
    from gateway.control_socket import reload_gateway_plugins
    queue, table = aws.queue(), aws.table()
    gw = gateway(queue, SQS_REPLY_TABLE=table, GATEWAY_ALLOWED_USERS=queue.rpartition("/")[2],
                 config={"agent": {"api_max_retries": 1, "restart_drain_timeout": 4}})
    answer, seen = model.answer, []

    def record(body):
        # Without the plugin a turn can reach the endpoint without tools and look like a side call.
        for message in body["messages"]:
            if message["role"] == "user" and "[[say late" in str(message["content"]):
                seen.append(message["content"])
        return answer(body)
    model.answer = record
    aws.put(queue, text="[[slow 30 cut short]]", request_id="r-stop", conversation_id="a")
    wait_for(lambda: "slow 30 cut short" in model.turns and not aws.left(queue), what="the running turn")
    path = gw.home / "config.yaml"
    path.write_text(json.dumps({**gw.settings, "plugins": {"disabled": ["sqs-platform"]}}))
    with ThreadPoolExecutor(1) as pool:
        reload = pool.submit(reload_gateway_plugins, gw.home)
        wait_for(lambda: "sqs waits for" in gw.log(), what="the gateway to drain the old adapter")
        aws.put(queue, text="[[say later]]", request_id="r-later", conversation_id="b")
        aws.put(queue, text="[[say late]]", request_id="r-expired", conversation_id="c", expires_at=time.time() + 2)
        wait_for(lambda: aws.held(queue) == 2, 3, "both requests during the drain")
        result = reload.result()
    assert result and result["reloaded"] and result["platforms_restarted"] == [], result
    assert result["adapters_rewired"] == 0 and not result["platforms_pending"], result
    assert reply(aws, table, "r-stop", 5)["error"]["code"] == "interrupted"
    assert not seen and model.turns == ["slow 30 cut short"] and aws.left(queue) == 2
    assert gw.rows() == {"r-stop": "done"}

    path.write_text(json.dumps(gw.settings))
    result = reload_gateway_plugins(gw.home)
    assert result and result["reloaded"] and result["platforms_restarted"] == [], result
    assert result["adapters_rewired"] == 1 and gw.log().count("Polling queue") == 2, result
    assert reply(aws, table, "r-later", 12)["text"] == "later"
    assert reply(aws, table, "r-expired", 5)["status"] == "expired"
    assert not any("[[say late]]" in str(text) for text in seen)
    assert model.turns == ["slow 30 cut short", "say later"] and not aws.left(queue)


def test_voice_style_and_user_display_settings(aws, model, gateway):
    """Settings from config.yaml only. The answer stays clean when the user turned on progress, commentary,
    reasoning and streaming."""
    queue, table = aws.queue(), aws.table()
    gateway(queue, SQS_QUEUE_URL="", config={
        "platforms": {"sqs": {"enabled": True, "extra": {
            "queue_url": queue, "reply_table": table, "voice_style": True, "max_reply_chars": 40}}},
        "display": {"tool_progress": "all", "interim_assistant_messages": True, "show_reasoning": True,
                    "long_running_notifications": True, "runtime_footer": {"enabled": True}},
        "streaming": {"enabled": True}})
    aws.put(queue, text="[[say It is **warm** outside. See [this](https://example.com/x). More text here.]]",
            request_id="v-1", conversation_id="a")
    item = reply(aws, table, "v-1")
    assert (item["text"], item["truncated"]) == ("It is warm outside. See this.", True)
    prompt = json.dumps(model.requests[-1]["messages"])
    assert "read aloud" in prompt and "as few steps as you can" in prompt
    aws.put(queue, text="[[run echo tool-output-8]]", request_id="v-2", conversation_id="a")
    text = reply(aws, table, "v-2")["text"]
    assert text.startswith("Done:") and "Let me look" not in text
    assert "sqs:notification" not in prompt  # there is no outbound queue


@pytest.mark.parametrize("whole_queue", [True, False])
def test_a_model_for_the_queue_or_for_one_conversation(aws, model, gateway, whole_queue):
    queue, table = aws.queue(), aws.table()
    override = {queue.rpartition("/")[2] if whole_queue else "b": {"model": "quick"}}
    gateway(queue, SQS_REPLY_TABLE=table, config={"platforms": {"sqs": {"channel_overrides": override}}})
    for conversation in ("a", "b"):
        aws.put(queue, text="[[say hello]]", request_id=f"m-{conversation}", conversation_id=conversation)
        assert reply(aws, table, f"m-{conversation}")["text"] == "hello"
    assert [request["model"] for request in model.requests] == ["quick" if whole_queue else "fake", "quick"]


def test_one_way(aws, model, gateway):
    queue = aws.queue()
    gw = gateway(queue)
    aws.calls.clear()
    aws.put(queue, body="[[say nobody hears this]]")
    wait_for(lambda: "say nobody hears this" in model.turns, what="the turn")
    wait_for(lambda: set(gw.rows().values()) == {"done"}, what="the outcome")
    assert aws.calls.count("SendMessage") == 1 and "PutItem" not in aws.calls  # the one is the test's own


def test_messages_of_its_own(aws, model, gateway):
    """From the command line, from a scheduled job, and the agent knows how."""
    queue, table, outbound = aws.queue(), aws.table(), aws.queue("outbound")
    gw = gateway(queue, SQS_REPLY_TABLE=table, SQS_OUTBOUND_QUEUE_URL=outbound)

    def sent():
        return [(body["kind"], body["text"]) for body in (json.loads(m["Body"]) for m in aws.messages(outbound))]

    code, output = gw.hermes("send", "--to", "sqs:notification", "The backup is done.")
    assert code == 0 and sent() == [("notification", "The backup is done.")], output
    code, output = gw.hermes("send", "--to", "sqs:somewhere", "Hello?")
    assert code != 0 and sent() == [], output

    code, output = gw.hermes("cron", "run", gw.schedule_alert())
    assert code == 0, output
    kind, text = wait_for(sent, 30, "the scheduled message")[0]
    assert kind == "alert" and "The door is open." in text

    aws.put(queue, text="[[say hello]]", request_id="o-1", conversation_id="a")
    assert reply(aws, table, "o-1")["text"] == "hello"
    assert "send --to sqs:notification" in json.dumps(model.requests[-1]["messages"])


def test_proxy_mode_is_refused(aws, model, gateway):
    queue = aws.queue()
    aws.put(queue, body="[[say hello]]")
    gw = gateway(queue, ready="SQS does not work in gateway proxy mode", GATEWAY_PROXY_URL="http://127.0.0.1:9")
    assert "Polling queue" not in gw.log() and aws.left(queue) == 1


@pytest.mark.parametrize("missing", PLUGIN_KEYS)
def test_the_hosts_aws_credentials_are_not_used(aws, model, gateway, missing):
    """The host has a working key in AWS_ACCESS_KEY_ID. Neither the gateway nor ``hermes send`` may take it."""
    queue, outbound = aws.queue(), aws.queue("outbound")
    aws.put(queue, body="[[say hello]]")
    aws.signers.clear()
    gw = gateway(queue, ready=f"Not set in this Hermes profile: {missing}", SQS_OUTBOUND_QUEUE_URL=outbound,
                 **{missing: ""})
    sent = subprocess.run([sys.executable, "-m", "hermes_cli.main", "send", "--to", "sqs:alert", "hi"], env=gw.env,
                          cwd=gw.home.parent, capture_output=True, text=True, timeout=60)
    assert sent.returncode != 0 and missing in sent.stdout + sent.stderr
    assert "Polling queue" not in gw.log() and aws.signers == {}
    assert aws.left(queue) == 1 and aws.left(outbound) == 0


def test_a_hostile_host(aws, model, gateway, tmp_path):
    """Logins, a region and addresses that belong to something else on the machine: the gateway and ``hermes send`` still use
    the plugin's key, at AWS's own address."""
    queue, table, outbound = aws.queue(), aws.table(), aws.queue("outbound")
    aws.put(queue, text="[[say hello]]", request_id="r-1")
    aws.signers.clear()
    gw = gateway(queue, SQS_REPLY_TABLE=table, SQS_OUTBOUND_QUEUE_URL=outbound, **plant(tmp_path / "host"))
    wait_for(lambda: "PutItem" in aws.signers.get("plugin-key", []), 40, "the reply")
    sent = subprocess.run([sys.executable, "-m", "hermes_cli.main", "send", "--to", "sqs:alert", "hi"], env=gw.env,
                          cwd=gw.home.parent, capture_output=True, text=True, timeout=60)
    assert sent.returncode == 0, sent.stdout + sent.stderr
    gw.stop()
    assert list(aws.signers) == ["plugin-key"]
    assert {address for address in aws.proxy.asked if "aws" in address or "planted" in address} == {
        "sqs.us-east-1.amazonaws.com:443", "dynamodb.us-east-1.amazonaws.com:443"}
    assert reply(aws, table, "r-1")["text"] == "hello" and aws.left(outbound) == 1
