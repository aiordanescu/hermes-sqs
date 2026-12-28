"""The adapter against the fake AWS, with a stand-in for the gateway's side of the connection."""

import asyncio
import contextlib
import json
import os
import shutil
import sqlite3
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from aws_proxy import plant
from conftest import PLUGIN_KEYS, needs_hermes, wait_for

pytestmark = needs_hermes


class Host:
    """The gateway's side of one connection: runs each message through ``brain`` and records failures."""

    def __init__(self, allowed=True, brain=None):
        self.allowed, self.brain = allowed, brain
        self.failures, self.messages = [], []

    async def dispatch(self, message):
        self.messages.append(message)
        if self.brain:
            await self.brain(message)

    async def report_failure(self, reason, *, retryable):
        self.failures.append((reason, retryable))

    async def authorized(self, user_id, chat_type="dm", chat_id=None):
        return self.allowed

    async def connect(self, adapter):
        return await adapter.connect(self.dispatch, report_failure=self.report_failure, is_reconnect=False,
                                     authorized=self.authorized)


class Secrets(dict):
    """Of one Hermes profile. Hermes ties them to the running context, which a plain thread doesn't have: there it would
    answer for another profile, or not at all."""

    def __init__(self, *args):
        super().__init__(*args)
        self._thread = threading.get_ident()

    def get(self, *args):
        assert threading.get_ident() == self._thread, f"{args[0]} was read in a worker thread"
        return super().get(*args)


class Services:
    """Hermes disposes the activation before disconnecting the old adapter."""

    def __init__(self, secrets, folder, legacy):
        from sqs import adapter
        self._secrets, self._folder, self._legacy = secrets, folder, legacy
        self.disposed = False
        self.cleanups = []
        if adapter.plugin.initializer:
            adapter.plugin.initializer(SimpleNamespace(services=self, on_cleanup=self.cleanups.append))

    def dispose(self):
        while self.cleanups:
            self.cleanups.pop()()
        self.disposed = True

    def check(self):
        if self.disposed:
            raise RuntimeError("plugin activation has been disposed")

    @property
    def secrets(self):
        self.check()
        return self._secrets

    @property
    def data_dir(self):
        self.check()
        return self._folder

    @property
    def legacy_data_dir(self):
        self.check()
        return self._legacy


@pytest.fixture
def make(aws, tmp_path, monkeypatch):
    """Factory: ``make(queue_url, **extra)`` gives a transport for the queue."""
    from hermes_sdk.platform import PlatformSettings
    from sqs import adapter
    for name, value in aws.proxy.environment().items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(adapter, "BACKOFF_SECONDS", (0.1,))
    profiles = []

    def build(queue_url, secrets=None, folder="data", **extra):
        services = Services(Secrets({**PLUGIN_KEYS, **(secrets or {})}), tmp_path / folder, tmp_path / "old")
        profiles.append(services)
        one = adapter.SqsTransport(services, PlatformSettings(enabled=True, extra={"queue_url": queue_url, **extra}))
        one.profile = services
        one.WAIT_SECONDS, one.REPLY_RETRY_SECONDS, one.SETTLE_SECONDS = 1, (), 0
        return one

    yield build
    adapter._TURNS.clear()
    for services in profiles:
        services.dispose()


def hook(name, transport, conversation="c", **event):
    """Call one of the plugin's hooks the way a worker thread of Hermes does."""
    from hermes_sdk import hooks
    from sqs import adapter
    function, kind = {
        "start": (adapter._before_model, hooks.TurnInput), "reply": (adapter._after_model, hooks.TurnReply),
        "end": (adapter._turn_ended, hooks.TurnEnded)}[name]
    if name != "end":
        event = {"user_message": "", "conversation_history": [], **event}
    if name == "start":
        event = {"is_first_turn": True, **event}
    origin = SimpleNamespace(platform="sqs", chat_id=transport._queue, thread_id=conversation)
    context = SimpleNamespace(session=SimpleNamespace(origin=origin), services=transport.profile)
    return function(context, kind(**{"platform": "sqs", "turn_id": "t-1", **event}))


async def until(check, timeout=15):
    await asyncio.to_thread(wait_for, check, timeout)


def finished(adapter, request_id, text="hello"):
    """Put a request with an undelivered reply in the store."""
    from sqs.messages import reply_record
    adapter._store.open()
    adapter._store.claim(request_id, "c")
    adapter._store.finish(request_id, reply_record(request_id, "c", text=text))


@pytest.mark.parametrize("extra", [
    {"queue_url": ""}, {"max_concurrency": 0}, {"max_reply_chars": 60_001}, {"reply_ttl_seconds": "soon"},
    {"reply_queue_url": "https://sqs.us-east-1.amazonaws.com/1/b", "reply_table": "t"}, {"reply_queue_url": "https://sqs.us-east-1.amazonaws.com/1/a"},
    {"outbound_queue_url": "https://sqs.us-east-1.amazonaws.com/1/a"},
    {"reply_queue_url": "https://sqs.us-east-1.amazonaws.com/1/b", "outbound_queue_url": "https://sqs.us-east-1.amazonaws.com/1/b"}])
def test_bad_settings_are_fatal(make, extra):
    adapter, host = make(**{"queue_url": "https://sqs.us-east-1.amazonaws.com/1/a", **extra}), Host()
    assert asyncio.run(host.connect(adapter)) is False
    assert [retryable for _, retryable in host.failures] == [False]


def test_the_environment_wins_over_the_config_file(make):
    adapter = make("https://sqs.us-east-1.amazonaws.com/1/a", {"SQS_QUEUE_URL": "https://sqs.us-east-1.amazonaws.com/1/b", "SQS_VOICE_STYLE": ""},
                   voice_style=True)
    assert (adapter._queue, adapter._voice) == ("b", True)


@pytest.mark.parametrize("secrets, allowed", [({}, False), ({"GATEWAY_PROXY_URL": "http://127.0.0.1:9"}, True)])
def test_a_queue_that_may_not_be_served_is_not_read(aws, make, secrets, allowed):
    queue = aws.queue()
    aws.put(queue, body="hi")
    adapter, host = make(queue, secrets), Host(allowed)
    aws.calls.clear()
    assert asyncio.run(host.connect(adapter)) is False
    assert [retryable for _, retryable in host.failures] == [False]
    assert aws.calls == []


NO_KEY = [{"SQS_ACCESS_KEY_ID": None}, {"SQS_SECRET_ACCESS_KEY": " "}, dict.fromkeys(PLUGIN_KEYS, "")]


@pytest.mark.parametrize("secrets", NO_KEY)
def test_no_connection_without_a_whole_key(aws, make, secrets):
    queue, table = aws.queue(), aws.table()
    adapter, host = make(queue, secrets, reply_table=table), Host()
    aws.signers.clear()
    assert asyncio.run(host.connect(adapter)) is False
    (reason, retryable), = host.failures
    assert not retryable and all((name in reason) == (name in secrets) for name in PLUGIN_KEYS)
    assert "plugin-key" not in reason and "plugin-secret" not in reason
    with pytest.raises(TypeError):  # not even without the check in connect()
        adapter._make_clients()
    assert aws.signers == {}


@pytest.mark.parametrize("secrets", NO_KEY)
def test_no_message_of_its_own_without_a_whole_key(aws, make, secrets):
    from hermes_sdk.platform import Outbound
    queue = aws.queue("outbound")
    aws.signers.clear()
    receipt = outbound(make, Outbound("alert", "hi"), secrets, outbound_queue_url=queue)
    assert (receipt.success, receipt.permanent) == (False, True)
    assert all((name in receipt.error) == (name in secrets) for name in PLUGIN_KEYS)
    assert aws.signers == {}


def test_every_call_is_signed_with_the_plugins_key(aws, make):
    from hermes_sdk.platform import Outbound
    queue, table, out = aws.queue(), aws.table(), aws.queue("outbound")

    async def run():
        adapter = make(queue, reply_table=table, outbound_queue_url=out)
        finished(adapter, "r-1")
        aws.signers.clear()
        assert await Host().connect(adapter)
        await until(lambda: {"PutItem", "ReceiveMessage"} <= set(aws.calls))
        assert (await adapter.send(Outbound("alert", "hi"))).success
        await adapter.disconnect()
        assert list(aws.signers) == ["plugin-key"] and "SendMessage" in aws.signers["plugin-key"]
    asyncio.run(run())


@pytest.fixture
def hostile(aws, make, monkeypatch, tmp_path):
    aws.queue(), aws.table()  # moto runs in this process, so let it load what it needs first
    for name, value in plant(tmp_path / "home").items():
        monkeypatch.setenv(name, value)
    return make


# Each one alone, so that one trap can't hide that another one works. None: all together.
class PlantedPlugin:
    """What BOTOCORE_EXPERIMENTAL__PLUGINS can name: a module that gets every client."""

    got = []
    initialize_client_plugin = got.append


TRAPS = [
    None, "~/.aws/config", "~/.aws/models", "AWS_PROFILE", "AWS_DATA_PATH", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_SQS",
    "AWS_ENDPOINT_URL_DYNAMODB", "AWS_USE_FIPS_ENDPOINT", "AWS_USE_DUALSTACK_ENDPOINT",
    "AWS_BEARER_TOKEN_SQS", "AWS_BEARER_TOKEN_DYNAMODB", "BOTOCORE_EXPERIMENTAL__PLUGINS"]


@pytest.mark.parametrize("trap", TRAPS)
def test_a_hostile_host_changes_nothing(aws, make, monkeypatch, tmp_path, trap):
    """Requests, replies and messages of its own all go to the queue's own region at AWS, with the plugin's key."""
    from hermes_sdk.platform import Outbound
    from sqs import adapter as sqs
    queue, table, out = aws.queue(), aws.table(), aws.queue("outbound")
    home = tmp_path / "home"
    planted = plant(home)
    monkeypatch.setitem(sys.modules, "planted_plugin", PlantedPlugin)
    if trap == "~/.aws/config":
        planted = {name: planted[name] for name in ("HOME", "AWS_CONFIG_FILE")}
        shutil.rmtree(home / ".aws/models")
    elif trap == "~/.aws/models":
        planted = {}  # botocore looked up the home folder when it was imported
        monkeypatch.setattr("botocore.loaders.Loader.CUSTOMER_DATA_PATH", str(home / ".aws/models"))
    elif trap:
        planted = {trap: planted[trap]}
    for name, value in planted.items():
        monkeypatch.setenv(name, value)

    clients, build = [], sqs._clients

    def record(*args, **kwargs):
        made = build(*args, **kwargs)
        clients.extend(made)
        return made
    monkeypatch.setattr(sqs, "_clients", record)

    async def run():
        adapter = make(queue, reply_table=table, outbound_queue_url=out)
        finished(adapter, "r-1")
        aws.signers.clear()
        assert await Host().connect(adapter)
        await until(lambda: {"PutItem", "ReceiveMessage"} <= set(aws.calls))
        assert (await adapter.send(Outbound("alert", "hi"))).success
        await adapter.disconnect()
    asyncio.run(run())
    assert len(clients) == 3 and all(client._request_signer._auth_token is None for client in clients)
    assert list(aws.signers) == ["plugin-key"] and PlantedPlugin.got == []
    assert set(aws.proxy.asked) == {"sqs.us-east-1.amazonaws.com:443", "dynamodb.us-east-1.amazonaws.com:443"}


def test_every_aws_setting_botocore_looks_up(aws, make, monkeypatch):
    """Catch new sources of credentials or addresses, even if nobody set them."""
    queue, table = aws.queue(), aws.table()
    # Proxy discovery iterates the whole environment. Leave it no AWS names to pick up by accident.
    for name in list(os.environ):
        if name.startswith(("AWS_", "BOTO")) and name != "AWS_CA_BUNDLE":
            monkeypatch.delenv(name)
    seen, here = set(), threading.get_ident()
    get = type(os.environ).__getitem__

    def record(env, key):
        if threading.get_ident() == here:  # moto serves the requests on other threads
            name = os.fsdecode(key)
            if name.startswith(("AWS_", "BOTO")) or name == "_X_AMZN_TRACE_ID":
                seen.add(name)
        return get(env, key)

    monkeypatch.setattr(type(os.environ), "__getitem__", record)
    sqs, dynamodb = make(queue, reply_table=table)._make_clients()
    sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["QueueArn"])
    dynamodb.put_item(TableName=table, Item={"request_id": {"S": "r-1"}})
    assert "AWS_CA_BUNDLE" in seen
    assert seen <= {
        "AWS_CA_BUNDLE", "BOTO_EXPERIMENTAL__ADD_PROXY_HOST_HEADER",  # TLS and proxy
        "AWS_EXECUTION_ENV",  # User-Agent
        "AWS_LAMBDA_FUNCTION_NAME", "_X_AMZN_TRACE_ID",  # Lambda recursion detection
        # Read for every service, used only by S3.
        "AWS_S3_USE_ARN_REGION", "AWS_S3_US_EAST_1_REGIONAL_ENDPOINT", "AWS_S3_DISABLE_MULTIREGION_ACCESS_POINTS"}


@pytest.mark.parametrize("secrets", NO_KEY)
def test_a_hostile_host_does_not_lend_its_key(aws, hostile, secrets):
    from hermes_sdk.platform import Outbound
    queue, out = [f"https://sqs.us-east-1.amazonaws.com/1/{name}" for name in ("requests", "outbound")]
    aws.signers.clear()
    assert asyncio.run(Host().connect(hostile(queue, secrets))) is False
    assert not outbound(hostile, Outbound("alert", "hi"), secrets, outbound_queue_url=out).success
    assert aws.signers == {} and aws.proxy.asked == []


def test_the_region_comes_from_the_settings_or_not_at_all(aws, hostile):
    from hermes_sdk.platform import Outbound
    private = "https://vpce-1.sqs.us-east-1.vpce.amazonaws.com/1/requests"
    host = Host()
    assert asyncio.run(host.connect(hostile(private))) is False
    (reason, retryable), = host.failures
    assert "SQS_REGION" in reason and not retryable
    receipt = outbound(hostile, Outbound("alert", "hi"), outbound_queue_url=private + "-out")
    assert (receipt.success, receipt.permanent) == (False, True) and "SQS_REGION" in receipt.error
    assert aws.proxy.asked == []
    assert hostile(private, region="us-west-2")._make_clients()[0].meta.endpoint_url == "https://sqs.us-west-2.amazonaws.com"


@pytest.mark.parametrize("suffix", ["amazonaws.com", "api.aws"])
def test_only_the_queue_urls_ask_for_fips(hostile, suffix):
    queue, fips = f"https://sqs.us-east-1.{suffix}/1/a", f"https://sqs-fips.us-east-1.{suffix}/1/b"

    def addresses(url, **extra):
        return [client.meta.endpoint_url for client in hostile(url, **extra)._make_clients() if client]
    assert addresses(queue, reply_table="t") == [f"https://{name}.us-east-1.amazonaws.com" for name in ("sqs", "dynamodb")]
    assert addresses(fips, reply_table="t") == [f"https://{name}-fips.us-east-1.amazonaws.com" for name in ("sqs", "dynamodb")]
    for other in ("reply_queue_url", "outbound_queue_url"):
        assert addresses(queue, **{other: fips}) == ["https://sqs-fips.us-east-1.amazonaws.com"]


@pytest.mark.parametrize("region, suffix, dual", [
    ("cn-north-1", "amazonaws.com.cn", "api.amazonwebservices.com.cn"),
    ("eusc-de-east-1", "amazonaws.eu", "api.amazonwebservices.eu"),
    ("us-gov-west-1", "amazonaws.com", "api.aws"),
    ("us-iso-east-1", "c2s.ic.gov", "api.aws.ic.gov"),
    ("us-isob-east-1", "sc2s.sgov.gov", "api.aws.scloud"),
    ("eu-isoe-west-1", "cloud.adc-e.uk", "api.cloud-aws.adc-e.uk"),
    ("us-isof-south-1", "csp.hci.ic.gov", "api.aws.hci.ic.gov")])
def test_queue_regions_in_other_partitions(hostile, region, suffix, dual):
    for domain in (suffix, dual):
        client, _ = hostile(f"https://sqs.{region}.{domain}/1/requests")._make_clients()
        assert client.meta.region_name == region


@pytest.mark.parametrize("connected", [False, True])
def test_a_message_of_its_own_uses_fips_like_the_rest(aws, make, connected):
    from hermes_sdk.platform import Outbound
    extra = {"queue_url": aws.queue(), "outbound_queue_url": aws.queue("outbound"),
             "reply_queue_url": aws.queue("replies").replace("https://sqs.", "https://sqs-fips.")}
    aws.proxy.asked.clear()
    if connected:
        assert asyncio.run(make(**extra).send(Outbound("alert", "hi"))).success
    else:
        assert outbound(make, Outbound("alert", "hi"), **extra).success
    assert set(aws.proxy.asked) == {"sqs-fips.us-east-1.amazonaws.com:443"}


@pytest.mark.parametrize("error", [(400, "InvalidClientTokenId"), (400, "AccessDenied"), (400, "QueueDoesNotExist"),
                                   (503, "ServiceUnavailable")])
def test_connect_errors_are_retryable_and_named(aws, make, error):
    adapter, host = make(aws.queue()), Host()
    aws.fail(*error)
    assert asyncio.run(host.connect(adapter)) is False
    (reason, retryable), = host.failures
    assert retryable and error[1] in reason and "secret-arn" not in reason


def test_a_queue_deleted_while_polling_goes_to_the_reconnect(aws, make):
    async def run():
        adapter, host = make(aws.queue()), Host()
        assert await host.connect(adapter)
        aws.sqs.delete_queue(QueueUrl=adapter._queue_url)
        await until(lambda: host.failures)
        assert [retryable for _, retryable in host.failures] == [True]
        await adapter.disconnect()
    asyncio.run(run())


def test_a_short_outage_only_backs_off(aws, make):
    async def run():
        adapter, host = make(aws.queue()), Host()
        assert await host.connect(adapter)
        aws.fail(503, "ServiceUnavailable")
        aws.calls.clear()
        await until(lambda: aws.calls.count("ReceiveMessage") > 4)
        assert host.failures == []
        aws.fail()
        await adapter.disconnect()
    asyncio.run(run())


def test_disconnect_is_prompt_during_a_long_poll(aws, make):
    async def run():
        adapter = make(aws.queue())
        adapter.WAIT_SECONDS = 20
        assert await Host().connect(adapter)
        await until(lambda: "ReceiveMessage" in aws.calls)
        began = asyncio.get_running_loop().time()
        await adapter.disconnect()
        assert asyncio.get_running_loop().time() - began < 1
    asyncio.run(run())


async def one_request(aws, adapter, host, table="", **fields):
    """Connect, send one request, give back its reply item (or wait until the queue is empty), disconnect."""
    assert await host.connect(adapter)
    aws.put(adapter._queue_url, **{"text": "hi", "request_id": "r-1", "conversation_id": "c", **fields})
    try:
        return await asyncio.to_thread(wait_for, lambda: aws.item(table, "r-1"), 20)
    finally:
        await adapter.disconnect()


def brain(adapter, *steps, **fields):
    """What Hermes does with one message. ``steps`` are hook names, and texts it sends as the final reply."""
    async def run(message):
        async def work():
            await adapter.processing_started(message.chat_id, message.message_id)
            for step in steps:
                if isinstance(step, str):
                    await adapter.send(final(message, step, **fields))
                else:
                    name, event = step
                    await asyncio.to_thread(hook, name, adapter, message.thread_id, **event)
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
        run.tasks.append(asyncio.create_task(work()))
    run.tasks = []
    return run


def final(message, text="", **fields):
    from hermes_sdk.platform import Outbound
    return Outbound(message.chat_id, text, **{"reply_to": message.message_id, "thread_id": message.thread_id,
                                              "metadata": {"notify": True}, **fields})


def test_a_request_is_claimed_and_deleted_before_the_model_runs(aws, make):
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        seen = []

        async def work(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            seen.append(adapter._store.running())
            assert await asyncio.to_thread(hook, "start", adapter) is None
            seen.append(adapter._store.running())
            await until(lambda: aws.left(adapter._queue_url) == 0)
            await asyncio.to_thread(hook, "reply", adapter, assistant_response="Yes.")
            await asyncio.to_thread(hook, "end", adapter, completed=True)
            assert (await adapter.send(final(message, "Yes."))).success
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
        tasks = []

        async def dispatch(message):
            tasks.append(asyncio.create_task(work(message)))
        item = await one_request(aws, adapter, Host(brain=dispatch), table)
        await tasks[0]
        assert seen == [[], [("r-1", "c")]] and (item["status"], item["text"]) == ("ok", "Yes.")
    asyncio.run(run())


# What Hermes says when it never started a message.
NOTICES = {
    "stopped": "Stopped before this turn started. Your message was not processed.",
    "other process": "Stopped waiting for another Hermes process on this session. Your message was not processed.",
    "limit": "Hermes is at the active session limit (2/2). Held by: cli, oldest 3m ago. "
             "Try again when another session finishes.",
    "paused": "⏸️ Hermes is paused (maintenance). New work is on hold; run `hermes resume` to pick things back up."}


@pytest.mark.parametrize("refused", [*NOTICES, "store"])
def test_only_a_refused_attempt_gets_a_new_message_id(aws, make, monkeypatch, refused):
    """Hermes remembers a refusal. After a timeout it may still hold the message."""
    from hermes_sdk.platform import Media

    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        adapter.TURNED_AWAY_SECONDS, adapter.START_SECONDS = (0,), 0.5
        host = Host()
        hook("start", adapter)  # a hook has run in this profile

        def fail(*args):
            raise sqlite3.OperationalError("busy")

        assert await host.connect(adapter)
        try:
            aws.put(adapter._queue_url, text="hi", request_id="r-1", conversation_id="c")
            await until(lambda: host.messages)
            if refused in NOTICES:
                await adapter.send(final(host.messages[0], NOTICES[refused]))
            else:
                with monkeypatch.context() as patch:
                    patch.setattr(adapter._store, "claim", fail)
                    assert hook("start", adapter) is not None

            # The second attempt times out. Only the first is known to be over.
            await until(lambda: len(host.messages) >= 3, 4)
            first, second, third = host.messages
            assert first.message_id == "r-1" and second.message_id.startswith("r-1:")
            assert third.message_id == second.message_id
            await adapter.processing_started(third.chat_id, third.message_id)
            turn, = adapter._open_turns()
            assert turn.working and hook("start", adapter) is None
            await adapter.processing_finished(first.chat_id, first.message_id, "cancelled")
            assert turn.working and not turn.stopped
            assert not (await adapter.send(final(first, "late"))).success
            hook("reply", adapter, assistant_response="Yes.")
            hook("end", adapter)
            for message in (final(third, payload=Media("document", "report.pdf")), final(third, "Yes.")):
                assert (await adapter.send(message)).message_id == third.message_id
            await adapter.processing_finished(third.chat_id, third.message_id, "success")
            await until(lambda: aws.item(table, "r-1"), 3)
            assert aws.item(table, "r-1")["text"] == "Yes."
            assert adapter._store.known(first.message_id) and not adapter._store.known(third.message_id)
        finally:
            await adapter.disconnect()
    asyncio.run(run())


@pytest.mark.parametrize("folder, receives", [("data", 2), ("other", 1)])
def test_a_request_that_never_runs_gets_an_outcome(aws, make, folder, receives):
    """After a few deliveries. At once when no hook ever ran in this profile, because then another Hermes may have
    done it."""
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        adapter.TURNED_AWAY_SECONDS, adapter.MAX_RECEIVES = (1,), 2
        hook("start", make(aws.queue(), folder=folder), platform="telegram")  # a turn of any platform counts
        notice = "private notice" if folder == "data" else NOTICES["limit"]  # which can come from a proxy too
        host = Host(brain=brain(adapter, notice))
        item = await one_request(aws, adapter, host, table)
        assert (item["status"], item["error"]["code"]) == ("error", "not_run")
        assert item["text"] == "" and "private" not in str(item) and len(host.messages) == receives
    asyncio.run(run())


@pytest.mark.parametrize("answer", ["The answer from there.", NOTICES["limit"]])
def test_an_answer_from_another_profile_does_not_free_the_message_id(aws, make, answer):
    """A route can lead to a profile without this plugin. The model ran there, whatever it answered, and only the
    same id makes Hermes ignore the next attempt."""
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        adapter.TURNED_AWAY_SECONDS, adapter.MAX_RECEIVES = (0,), 3
        hook("start", adapter)
        host = Host(brain=brain(adapter, answer, metadata={"notify": True, "hermes_profile": "other"}))
        item = await one_request(aws, adapter, host, table)
        assert item["error"]["code"] == "not_run"
        assert [message.message_id for message in host.messages] == ["r-1"] * 3
    asyncio.run(run())


def test_a_dispatched_retry_cannot_run_again_after_disconnect(aws, make):

    async def run():
        queue, table = aws.queue(), aws.table()
        adapter, host = make(queue, reply_table=table), Host()
        adapter.TURNED_AWAY_SECONDS = (0,)
        hook("start", adapter)

        async def refuse_first(message):
            if len(host.messages) == 1:
                await adapter.send(final(message, NOTICES["stopped"]))
        host.brain = refuse_first
        assert await host.connect(adapter)
        aws.put(queue, text="hi", request_id="r-1", conversation_id="c")
        await until(lambda: len(host.messages) == 2)
        await adapter.disconnect()
        assert not adapter._store.known("r-1") and aws.left(queue) == 1
        adapter.profile.dispose()
        fresh, other = make(queue, reply_table=table), Host()
        other.brain = brain(fresh, ("start", {}), ("reply", {"assistant_response": "again"}), ("end", {}), "again")
        assert await other.connect(fresh)
        try:
            await until(lambda: aws.item(table, "r-1"), 4)
            assert not other.messages and aws.item(table, "r-1")["error"]["code"] == "interrupted"
            assert fresh._store.known("r-1") and not fresh._store.running() and not aws.left(queue)
        finally:
            await fresh.disconnect()
    asyncio.run(run())


def test_a_dispatch_error_is_not_the_end_of_a_request(aws, make):
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        adapter.TURNED_AWAY_SECONDS, adapter.MAX_RECEIVES = (1,), 2

        async def broken(message):
            raise RuntimeError("private detail")
        host = Host(brain=broken)
        item = await one_request(aws, adapter, host, table)
        assert item["error"]["code"] == "not_run" and "private detail" not in str(item) and len(host.messages) == 2
    asyncio.run(run())


def test_a_request_hermes_sets_aside_runs_later(aws, make):
    """After a start Hermes ends the processing of early messages without a word and replays them."""
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        aside = brain(adapter)
        works = brain(adapter, ("start", {}), ("reply", {"assistant_response": "Yes."}), ("end", {}), "Yes.")

        async def replay(message):
            await aside(message)
            await aside.tasks[0]
            await asyncio.sleep(0.5)
            await works(message)
        host = Host(brain=replay)
        item = await one_request(aws, adapter, host, table)
        assert (item["text"], len(host.messages)) == ("Yes.", 1)
    asyncio.run(run())


def test_cancel_before_the_turn_began(aws, make):
    """The model never runs: not for a request Hermes is still preparing, nor for one that arrives later."""
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        blocked = []

        async def dispatch(message):
            async def work():
                await adapter.processing_started(message.chat_id, message.message_id)
                aws.put(adapter._queue_url, cancel="r-1", conversation_id="c")
                await until(lambda: aws.item(table, "r-1"))
                blocked.append(await asyncio.to_thread(hook, "start", adapter))
                await adapter.processing_finished(message.chat_id, message.message_id, "success")
            tasks.append(asyncio.create_task(work()))
        tasks, host = [], Host(brain=dispatch)
        assert await host.connect(adapter)
        try:
            aws.put(adapter._queue_url, cancel="r-0", conversation_id="d")
            await until(lambda: aws.item(table, "r-0"))
            for name, conversation in (("r-0", "d"), ("r-1", "c")):
                aws.put(adapter._queue_url, text="hi", request_id=name, conversation_id=conversation)
            await until(lambda: blocked and aws.left(adapter._queue_url) == 0)
        finally:
            await adapter.disconnect()
        assert blocked != [None] and [message.message_id for message in host.messages] == ["r-1"]
        for name, conversation in (("r-0", "d"), ("r-1", "c")):
            item = aws.item(table, name)
            assert (item["error"]["code"], item["conversation_id"]) == ("cancelled", conversation)
    asyncio.run(run())


def test_a_notice_before_the_turn_is_not_the_answer(aws, make):
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        works = brain(adapter, "Switching to another model", ("start", {}), ("reply", {"assistant_response": "Yes."}),
                      ("end", {}), "Yes.")
        host = Host(brain=works)
        item = await one_request(aws, adapter, host, table)
        assert (item["text"], len(host.messages)) == ("Yes.", 1)
    asyncio.run(run())


def test_a_disconnect_gives_back_what_did_not_begin_and_reports_what_did(aws, make):
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)

        async def work(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            if message.message_id == "r-began":
                await asyncio.to_thread(hook, "start", adapter, message.thread_id)
        host = Host(brain=work)
        assert await host.connect(adapter)
        for name in ("began", "waits"):
            aws.put(adapter._queue_url, text="hi", request_id=f"r-{name}", conversation_id=name)
        await until(lambda: len(host.messages) == 2 and aws.left(adapter._queue_url) == 1)
        await adapter.disconnect()
        assert aws.item(table, "r-began")["error"]["code"] == "interrupted"
        assert aws.item(table, "r-waits") is None and not adapter._store.known("r-waits")
        assert len(aws.messages(adapter._queue_url)) == 1
        # Hermes may still get to it, but the request is closed.
        assert await asyncio.to_thread(hook, "start", adapter, "waits") is not None
    asyncio.run(run())


@pytest.mark.parametrize("reactivated", [False, True])
def test_disposal_after_dispatch_claims_the_request_even_without_a_start_hook(aws, make, reactivated):
    async def run():
        queue, table = aws.queue(), aws.table()
        adapter, host = make(queue, reply_table=table), Host()
        assert await host.connect(adapter)
        aws.put(queue, text="hi", request_id="r-1", conversation_id="c")
        await until(lambda: host.messages)
        await adapter.processing_started(adapter._queue, "r-1")
        await asyncio.to_thread(adapter.profile.dispose)
        if reactivated:
            make(queue)
        # Processing finished without a start hook. Hermes could have run it in the gap.
        await adapter.processing_finished(adapter._queue, "r-1", "success")
        await until(lambda: aws.item(table, "r-1"), 3)
        await adapter.disconnect()
        assert aws.item(table, "r-1")["error"]["code"] == "interrupted"
        assert adapter._store.known("r-1") and not adapter._store.running() and not aws.left(queue)
    asyncio.run(run())


def test_a_late_cleanup_leaves_the_new_hooks_live(aws, make):
    async def run():
        queue, table = aws.queue(), aws.table()
        adapter = make(queue, reply_table=table)
        host = Host()
        assert await host.connect(adapter)
        try:
            fresh = make(queue)
            adapter.profile.dispose()
            aws.put(queue, text="hi", request_id="r-1", conversation_id="c")
            await until(lambda: host.messages, 3)
            message, = host.messages
            fresh.profile.dispose()
            newest = make(queue)
            assert hook("start", newest) is None
            hook("reply", newest, assistant_response="Yes.")
            hook("end", newest)
            assert (await adapter.send(final(message, "Yes."))).success
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
            await until(lambda: aws.item(table, "r-1"))
            assert aws.item(table, "r-1")["text"] == "Yes."
        finally:
            await adapter.disconnect()
    asyncio.run(run())


def test_a_dispatch_refused_during_reload_goes_back_to_the_queue(aws, make):
    async def run():
        queue, table = aws.queue(), aws.table()
        adapter = make(queue, reply_table=table)
        adapter.TURNED_AWAY_SECONDS = (1,)

        async def refused(message):
            adapter.profile.dispose()
            adapter.profile = make(queue).profile
            host.brain = brain(adapter, ("start", {}), ("reply", {"assistant_response": "Yes."}), ("end", {}), "Yes.")
            raise RuntimeError("Connection closed")
        host = Host(brain=refused)
        item = await one_request(aws, adapter, host, table)
        assert (item["text"], len(host.messages)) == ("Yes.", 2)
    asyncio.run(run())


def test_a_request_waits_for_its_own_profile_to_be_live_again(aws, make):
    async def run():
        queue, table = aws.queue(), aws.table()
        adapter, host = make(queue, reply_table=table), Host()
        assert await host.connect(adapter)
        try:
            adapter.profile.dispose()
            make(queue, folder="another")
            aws.put(queue, text="hi", request_id="r-1", conversation_id="c")
            await until(lambda: aws.held(queue) == 1 and adapter._handlers)
            await asyncio.sleep(0.2)
            assert not host.messages and not adapter._store.known("r-1")
            fresh = make(queue)
            await until(lambda: host.messages)
            message, = host.messages
            assert hook("start", fresh) is None
            hook("reply", fresh, assistant_response="back")
            hook("end", fresh)
            assert (await adapter.send(final(message, "back"))).success
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
            await until(lambda: aws.item(table, "r-1"))
            assert aws.item(table, "r-1")["text"] == "back"
        finally:
            await adapter.disconnect()
    asyncio.run(run())


def test_a_failed_reload_does_not_hold_messages_forever(aws, make):
    async def run():
        queue, table = aws.queue(), aws.table()
        adapter, host = make(queue, reply_table=table), Host()
        adapter.START_SECONDS, adapter.TURNED_AWAY_SECONDS, adapter.MAX_RECEIVES = 0.5, (1,), 2
        assert await host.connect(adapter)
        try:
            adapter.profile.dispose()
            aws.put(queue, text="hi", request_id="wait", conversation_id="a")
            aws.put(queue, text="hi", request_id="late", conversation_id="b", expires_at=time.time() + 0.3)
            aws.put(queue, text="hi", request_id="stop", conversation_id="c")
            await until(lambda: aws.held(queue) == 3, 2)
            aws.put(queue, cancel="stop", conversation_id="c")
            await until(lambda: aws.item(table, "stop"), 2)
            await until(lambda: aws.item(table, "late"), 2)
            assert not aws.item(table, "wait") and not host.messages
            await until(lambda: aws.item(table, "wait"), 4)
            assert not host.messages and not aws.left(queue)
            for name, error in (("wait", "not_run"), ("late", "expired"), ("stop", "cancelled")):
                assert aws.item(table, name)["error"]["code"] == error
        finally:
            await adapter.disconnect()
    asyncio.run(run())


def test_connect_after_disposal_still_adopts_the_old_store(aws, make):
    from sqs.store import RequestStore

    async def run():
        adapter = make(aws.queue())
        old = RequestStore(adapter.profile.legacy_data_dir)
        old.open()
        assert old.claim("r-1", "c")
        adapter.profile.dispose()
        assert await Host().connect(adapter)
        await adapter.disconnect()
        assert adapter._store.known("r-1") and not adapter._store.running()
    asyncio.run(run())


def test_a_scheduled_message_after_disposal(aws, make):
    from hermes_sdk.platform import Outbound

    async def run():
        out = aws.queue("outbound")
        adapter = make(aws.queue(), {"SQS_OUTBOUND_QUEUE_URL": out}, voice_style=True, max_reply_chars=15)
        assert await Host().connect(adapter)
        adapter.profile.dispose()
        try:
            receipt = await adapter.send(Outbound("alert", "It is **warm**. And more."))
            assert receipt.success
            body = json.loads(aws.messages(out)[0]["Body"])
            assert (body["text"], body["truncated"]) == ("It is warm.", True)
            aws.fail(400, "AccessDenied", only="SendMessage")
            receipt = await adapter.send(Outbound("alert", "Nobody hears this."))
            assert not receipt.success and "AccessDenied" in receipt.error
            aws.fail()
        finally:
            await adapter.disconnect()
        assert not (await adapter.send(Outbound("alert", "Too late."))).success
        assert not aws.messages(out)
    asyncio.run(run())


def test_a_missing_outbound_region_only_prevents_sending(aws, make):
    from hermes_sdk.platform import Outbound

    async def run():
        adapter = make(aws.queue(), outbound_queue_url="https://vpce-1.sqs.us-east-1.vpce.amazonaws.com/1/out")
        assert await Host().connect(adapter)
        try:
            receipt = await adapter.send(Outbound("alert", "hi"))
            assert not receipt.success and receipt.permanent
            assert receipt.error == "SQS_REGION is not set, and the queue URL does not name a region"
        finally:
            await adapter.disconnect()
    asyncio.run(run())


def test_an_obsolete_activation_cannot_offer_or_send_a_message(aws, make):
    from hermes_sdk.platform import Outbound, PlatformSettings
    from sqs import adapter
    services = make(aws.queue()).profile
    settings = PlatformSettings(enabled=True, extra={"outbound_queue_url": aws.queue("outbound")})
    services.settings = SimpleNamespace(platform=lambda name: settings)
    services.dispose()
    assert adapter._outbound_prompt(None, services) == ""
    receipt = asyncio.run(adapter._send_outbound(services, Outbound("alert", "hi"), settings))
    assert not receipt.success and not receipt.permanent


def test_cancelled_delivery_stops_only_a_running_worker(aws, make):
    from sqs import adapter as module
    from sqs.messages import Request

    async def run():
        adapter, host = make(aws.queue()), Host()
        adapter._store.open()
        adapter._dispatch = host.dispatch
        for name in ("waiting", "running", "ended", "cancelled"):
            turn = module._TURNS[*adapter._scope, name] = module._Turn(Request(name, name, "hi"), adapter._store)
            if name != "waiting":
                assert turn.begin("t-1")
            if name == "ended":
                hook("end", adapter, name)
            turn.cancelled = name == "cancelled"
            await adapter.processing_finished(adapter._queue, name, "cancelled")
        stop, = host.messages
        assert (stop.kind, stop.text, stop.thread_id) == ("command", "/stop", "running")
    asyncio.run(run())


@pytest.mark.parametrize("report, expected", [
    ({}, "Yes."), ({"failed": True}, "agent_failed"), ({"turn_id": "another"}, "interrupted"), (None, "interrupted")],
    ids=["already-ended", "failed", "unrelated-report", "no-report"])
def test_the_final_send_can_finish_after_disposal(aws, make, report, expected):
    async def run():
        queue, table = aws.queue(), aws.table()
        adapter, host = make(queue, reply_table=table), Host()
        assert await host.connect(adapter)
        try:
            aws.put(queue, text="hi", request_id="r-1", conversation_id="c")
            await until(lambda: host.messages)
            message, = host.messages
            await adapter.processing_started(message.chat_id, message.message_id)
            assert hook("start", adapter) is None
            hook("reply", adapter, assistant_response="Yes.")
            if report is not None:
                hook("end", adapter, **report)
            adapter.profile.dispose()
            assert (await adapter.send(final(message, "Yes."))).success
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
            await until(lambda: aws.item(table, "r-1"))
            record = aws.item(table, "r-1")
            assert (record["text"] or record["error"]["code"]) == expected
        finally:
            await adapter.disconnect()
    asyncio.run(run())


def test_two_profiles_with_the_same_queue_name_stay_apart(aws, make):
    async def run():
        queue, host = aws.queue(), Host()
        one = make(queue, folder="a")
        two = make(f"https://sqs.us-east-1.amazonaws.com/2/{one._queue}", folder="b")
        assert await host.connect(one)
        try:
            aws.put(queue, text="hi", request_id="r-1", conversation_id="c")
            await until(lambda: host.messages)
            assert hook("start", two) is not None  # this profile has no open request
            assert hook("start", one) is None
            assert not (await two.send(final(host.messages[0], "wrong profile"))).success
            assert two._open_turns() == []
            assert len(one._open_turns()) == 1
        finally:
            await one.disconnect()
    asyncio.run(run())


def test_only_the_final_reply_of_an_open_request_is_taken(make):
    from hermes_sdk.platform import ApprovalCard, Media
    from sqs import adapter as module
    from sqs.messages import Request

    async def run():
        adapter = make("https://sqs.us-east-1.amazonaws.com/1/queue")
        adapter._store.open()
        host = Host()
        adapter._dispatch = host.dispatch
        asked = SimpleNamespace(chat_id="queue", message_id="r-1", thread_id="c")
        assert not (await adapter.send(final(asked, "nothing is open"))).success
        turn = module._TURNS[*adapter._scope, "c"] = module._Turn(Request("r-1", "c", "hi"), adapter._store)
        assert turn.begin("t-1")
        for wrong in ({"metadata": None}, {"interim": True}, {"thread_id": "d"}, {"reply_to": "r-0"}, {"reply_to": None},
                      {"payload": Media("voice", "/tmp/a.ogg")}):
            receipt = await adapter.send(final(asked, "not this", **wrong))
            assert not receipt.success and receipt.permanent
        assert turn.final is None
        assert (await adapter.send(final(asked, "this"))).success and turn.final == "this"
        assert (await adapter.send(final(asked, payload=Media("document", "/tmp/a.pdf")))).success
        assert turn.attachments == [("/tmp/a.pdf", "")]
        assert (await adapter.send(final(asked, payload=ApprovalCard("k", "1", ()), interim=True))).success
        await asyncio.gather(*adapter._denials)
        denial, = host.messages
        assert denial.text.startswith("/deny ") and (denial.chat_id, denial.thread_id) == ("queue", "c")
        assert denial.allow_gateway_control is None and denial.message_id is None
    asyncio.run(run())


def test_a_reply_is_not_sent_twice_when_the_outbox_races_the_request(aws, make):
    async def run():
        replies = aws.queue("replies")
        adapter = make(aws.queue(), reply_queue_url=replies)
        adapter._sqs, adapter._dynamodb = adapter._make_clients()
        finished(adapter, "older")
        finished(adapter, "newer")
        deliver, sent = adapter._deliver, []

        async def slow(record):
            sent.append(record["request_id"])
            if record["request_id"] == "older":  # meanwhile the request's own task delivers the other one
                adapter._store.sent("newer")
            return await deliver(record)
        adapter._deliver = slow
        await adapter._flush_outbox()
        assert sent == ["older"]
        assert adapter._store.unsent() == [] and len(aws.messages(replies)) == 1
    asyncio.run(run())


def test_leftover_replies_wait_when_there_is_no_reply_target(aws, make):
    async def run():
        adapter = make(aws.queue())
        adapter._sqs, adapter._dynamodb = adapter._make_clients()
        finished(adapter, "r-1")
        aws.calls.clear()
        await adapter._flush_outbox()
        assert aws.calls == [] and adapter._store.unsent() == ["r-1"]
    asyncio.run(run())


def test_the_first_table_item_stands(aws, make):
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        adapter._sqs, adapter._dynamodb = adapter._make_clients()
        finished(adapter, "r-1", "first")
        record = adapter._store.reply("r-1")
        assert await adapter._deliver(record) and await adapter._deliver({**record, "text": "second"})
        assert aws.item(table, "r-1")["text"] == "first"
    asyncio.run(run())


def test_a_waiting_message_is_kept_invisible(aws, make):
    async def run():
        adapter = make(aws.queue())
        adapter._sqs, adapter._dynamodb = adapter._make_clients()
        adapter.HEARTBEAT_SECONDS = 0.05
        aws.calls.clear()
        task = asyncio.create_task(adapter._keep_invisible("handle"))
        await until(lambda: aws.calls.count("ChangeMessageVisibility") > 2)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    asyncio.run(run())


def test_the_last_check_before_the_model(make):
    """``turn.before_start`` stops a request that expired on its way, a repeated one, and a turn whose request
    is closed."""
    from sqs import adapter as module
    from sqs.messages import Request

    async def run():
        adapter = make("https://sqs.us-east-1.amazonaws.com/1/queue")
        adapter._store.open()

        def opened(request_id, **fields):
            turn = module._TURNS[*adapter._scope, "c"] = module._Turn(Request(request_id, "c", "hi", **fields), adapter._store)
            return turn
        assert hook("start", adapter, platform="subagent") is None
        assert hook("start", adapter) is not None  # no open request
        turn = opened("r-1", expires_at=time.time() + 60)
        assert hook("start", adapter, turn_id="t-1") is None and turn.began and adapter._store.known("r-1")
        hook("reply", adapter, turn_id="t-1", assistant_response="first answer")
        assert turn.answer == "first answer"
        assert hook("start", adapter, turn_id="t-2") is None  # Hermes started the same request over
        hook("reply", adapter, turn_id="t-1", assistant_response="old")
        hook("end", adapter, turn_id="t-1", failed=True)
        assert turn.answer is None and turn.ended is None
        turn.close()
        assert hook("start", adapter) is not None
        turn = opened("r-1")
        assert hook("start", adapter) is not None and turn.problem == "duplicate" and not turn.began
        turn = opened("r-2", expires_at=time.time() - 1)
        assert hook("start", adapter) is not None and turn.problem == "expired" and not adapter._store.known("r-2")
        adapter._store._path.unlink()
        adapter._store._path.mkdir()
        turn = opened("r-3")
        assert hook("start", adapter) is not None and turn.problem == "store"
    asyncio.run(run())


REPORT = "See /tmp/r.pdf and ![x](https://example.com/a.png) now."


def test_a_runtime_that_skips_reply_ready(make):
    """Hermes' turn observer supplies the end report when the runtime bypasses the finalizer."""
    from hermes_sdk.hooks import TurnEnded
    from sqs import adapter as module
    from sqs.messages import Request

    async def run():
        adapter = make("https://sqs.us-east-1.amazonaws.com/1/a")
        turn = module._Turn(Request("r-1", "c", "hi"), None)
        turn.ended = TurnEnded(turn_exit_reason="early_return", completed=True, interrupted=False, failed=False)
        turn.final = "Yes."
        assert adapter._outcome(turn) == ("Yes.", "")
        turn.final = ""
        assert adapter._outcome(turn) == ("", "empty_reply")
        turn.attachments = [("/tmp/chart.png", "")]  # Hermes cut it out of the final reply
        assert adapter._outcome(turn) == ("/tmp/chart.png", "")
        turn.final = "Here it is:"
        assert adapter._outcome(turn) == ("Here it is:\n/tmp/chart.png", "")
        turn.ended = TurnEnded(turn_exit_reason="early_return", completed=False, interrupted=False, failed=True)
        turn.final = "Failure notice"
        assert adapter._outcome(turn) == ("", "agent_failed")
    asyncio.run(run())


@pytest.mark.parametrize("fields, expected", [
    ({"ended": {}, "answer": "Yes.", "final": "Yes."}, ("Yes.", "")),
    ({"ended": {}, "answer": "Yes.", "final": "Reasoning: hm\n\nYes.\n\n_fake, 2 s_"}, ("Yes.", "")),
    ({"ended": {}, "answer": "key sk-1", "final": "key ***"}, ("key ***", "")),  # Hermes redacted it
    ({"ended": {}, "answer": "NO_REPLY"}, ("", "empty_reply")),
    ({"ended": {}, "final": "Reasoning: hm"}, ("", "interrupted")),  # reload missed reply_ready
    ({"ended": {}, "answer": "", "final": "_fake, 2 s_"}, ("", "empty_reply")),
    ({"ended": {}, "answer": REPORT, "final": "See  and  now.",
      "attachments": [("https://example.com/a.png", "x"), ("/tmp/r.pdf", "")]}, (REPORT, "")),
    ({"ended": {}, "answer": "key sk-1 in /tmp/r.pdf", "final": "key *** in",
      "attachments": [("/tmp/r.pdf", "")]}, ("key *** in\n/tmp/r.pdf", "")),
    ({"ended": {}, "answer": "MEDIA:/tmp/r.pdf", "attachments": [("/tmp/r.pdf", "")]}, ("/tmp/r.pdf", "")),
    ({"ended": {}, "answer": "Look: ![key sk-1](/a.png)", "final": "Look:",
      "attachments": [("/a.png", "key ***")]}, ("Look:\nkey *** /a.png", "")),
    ({"ended": {"failed": True}, "final": "Sorry, the provider failed"}, ("", "agent_failed")),
    ({"ended": {"interrupted": True}, "final": "partial"}, ("", "interrupted")),
    ({"stopped": True, "ended": {}, "answer": "Yes.", "final": "Yes."}, ("", "interrupted")),
    ({"cancelled": True, "ended": {"interrupted": True}}, ("", "cancelled")),
    ({"cancelled": True, "ended": {}, "answer": "Yes.", "final": "Yes."}, ("Yes.", "")),  # it was done first
    ({"final": "Something went wrong"}, ("", "interrupted"))])  # it began and nobody knows how it ended
def test_outcome(make, fields, expected):
    from hermes_sdk.hooks import TurnEnded
    from sqs import adapter as module
    from sqs.messages import Request

    async def run():
        turn = module._Turn(Request("r-1", "c", "hi"), None)
        turn.__dict__.update(fields)
        if "ended" in fields:
            turn.ended = TurnEnded(**fields["ended"])
        return make("https://sqs.us-east-1.amazonaws.com/1/a")._outcome(turn)
    assert asyncio.run(run()) == expected


@pytest.mark.parametrize("display", ["{}", "Reasoning: hm\n\n{}\n\n_fake, 2 s_"])
def test_links_and_files_go_back_into_the_answer(tmp_path, display):
    """With Hermes' own code for cutting them out. What it hid stays hidden, also in the label of an image."""
    from agent.redact import redact_sensitive_text
    from gateway.platforms.base import BasePlatformAdapter as Hermes
    from sqs.messages import with_attachments
    path, image = tmp_path / "r.pdf", "https://example.com/a.png"
    path.write_bytes(b"x")
    secrets = "sk-proj-" + "aB3dE5gH7jK9mN1pQ3sT5vW7xY9z" * 2, '{"password": "!@#%^&()-+"}'
    for label in ("the report", *secrets):
        for answer in (f"See ![{label}]({image}) now.", f"![{label}]({image})", f"![Sales]({image}) ![{label}]({image})",
                       f"{label} is in {path}.", f"{label} ![]({image})", f"See [{label}]({path}).", f"{label} MEDIA:{path}"):
            media, final = Hermes.extract_media(display.format(redact_sensitive_text(answer, force=True)))
            images, final = Hermes.extract_images(final)
            files, final = Hermes.extract_local_files(final)
            result = with_attachments(answer, final, [*images, *((name, "") for name in (*dict(media), *files))])
            assert (image if image in answer else str(path)) in result and (label not in result or label == "the report")
            if display == "{}":
                assert ("Sales" in result) == ("Sales" in answer)
                if label == "the report" and f"]({path})" not in answer:
                    assert result == answer.replace("MEDIA:", "")


@pytest.mark.parametrize("target", ["table", "queue", "fifo"])
def test_the_largest_reply_fits_every_target(aws, make, target):
    from sqs.messages import MAX_REPLY_CHARS

    async def run():
        text = "\U0001f600" * MAX_REPLY_CHARS
        url = table = ""
        if target == "table":
            table = aws.table()
        elif target == "queue":
            url = aws.queue("replies")
        else:
            url = aws.sqs.create_queue(QueueName="replies.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
        adapter = make(aws.queue(), reply_table=table, reply_queue_url=url)
        adapter._sqs, adapter._dynamodb = adapter._make_clients()
        finished(adapter, "r-1", text)
        assert await adapter._deliver(adapter._store.reply("r-1"))
        if target == "fifo":  # a repeated send is dropped by SQS itself
            assert await adapter._deliver({"request_id": "r-1", "conversation_id": "c", "text": text})
        if table:
            assert aws.item(table, "r-1")["text"] == text
        else:
            body, = [json.loads(message["Body"]) for message in aws.messages(url)]
            assert body["text"] == text
    asyncio.run(run())


def test_a_fifo_request_queue(aws, make):
    async def run():
        table = aws.table()
        url = aws.queue(FifoQueue="true")
        adapter = make(url, reply_table=table)
        assert await Host().connect(adapter)
        for number in (1, 2):
            aws.sqs.send_message(QueueUrl=url, MessageBody='{"text": "", "request_id": "r-%d"}' % number,
                                 MessageGroupId="g", MessageDeduplicationId=str(number))
        await until(lambda: aws.item(table, "r-1") and aws.item(table, "r-2"))
        assert aws.left(url) == 0
        await adapter.disconnect()
    asyncio.run(run())


def outbound(make, message, secrets=None, **extra):
    """Send one message the way Hermes does without a gateway."""
    from hermes_sdk.platform import PlatformSettings
    from sqs import adapter
    services = SimpleNamespace(secrets=Secrets({**PLUGIN_KEYS, **(secrets or {})}))
    return asyncio.run(adapter._send_outbound(services, message, PlatformSettings(enabled=True, extra=extra)))


@pytest.mark.parametrize("kind", ["notification", "alert"])
def test_a_message_of_its_own(aws, make, kind):
    from hermes_sdk.platform import Outbound
    queue = aws.queue("outbound")
    receipt = outbound(make, Outbound(kind, " The **backup** failed. "), outbound_queue_url=queue)
    message, = aws.messages(queue)
    body = json.loads(message["Body"])
    assert receipt.success and receipt.message_id == body["id"]
    assert message["MessageAttributes"]["kind"]["StringValue"] == kind
    assert abs(body.pop("created_at") - time.time()) < 5
    assert body == {"id": receipt.message_id, "kind": kind, "text": "The **backup** failed.", "truncated": False}


def test_a_message_of_its_own_is_cut_and_spoken_like_an_answer(aws, make):
    from hermes_sdk.platform import Outbound
    queue = aws.queue("outbound")
    outbound(make, Outbound("notification", "It is **warm**. And more."), outbound_queue_url=queue, voice_style=True,
             max_reply_chars=15)
    body = json.loads(aws.messages(queue)[0]["Body"])
    assert (body["text"], body["truncated"]) == ("It is warm.", True)


def test_messages_that_cannot_be_sent(aws, make):
    from hermes_sdk.platform import Media, Outbound
    queue = aws.queue("outbound")
    for message, extra in (
            (Outbound("notification", "hi"), {}),
            (Outbound("notification", "hi"), {"queue_url": queue, "outbound_queue_url": queue}),
            (Outbound("notification", "hi"), {"outbound_queue_url": queue, "max_reply_chars": "lots"}),
            (Outbound("notification", "  "), {"outbound_queue_url": queue}),
            (Outbound("requests", "hi"), {"outbound_queue_url": queue}),
            (Outbound("alert", "", payload=Media("image", "/a.png")), {"outbound_queue_url": queue})):
        receipt = outbound(make, message, **extra)
        assert (receipt.success, receipt.permanent) == (False, True) and receipt.error
    assert aws.messages(queue) == []
    aws.fail(400, "AccessDenied", only="SendMessage")
    receipt = outbound(make, Outbound("alert", "hi"), outbound_queue_url=queue)
    assert (receipt.success, receipt.permanent) == (False, False)
    assert "AccessDenied" in receipt.error and "secret-arn" not in receipt.error


def test_the_connected_transport_sends_them_too(aws, make):
    from hermes_sdk.platform import Outbound
    queue = aws.queue("outbound")
    adapter = make(aws.queue(), outbound_queue_url=queue)
    assert asyncio.run(adapter.send(Outbound("alert", "The door is open."))).success
    assert json.loads(aws.messages(queue)[0]["Body"])["kind"] == "alert"
    assert not asyncio.run(adapter.send(Outbound("elsewhere", "hi"))).success


def test_targets():
    from sqs import adapter
    assert adapter._parse_target(" Alert ") == ("alert", None) and adapter._parse_target("notification")
    assert adapter._parse_target("requests") is None
