"""The adapter against the fake AWS, with a stand-in for the gateway's side of the connection."""

import asyncio
import contextlib
import json
import os
import shutil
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


@pytest.fixture
def make(aws, tmp_path, monkeypatch):
    """Factory: ``make(queue_url, **extra)`` gives a transport for the queue."""
    from hermes_sdk.platform import PlatformSettings
    from sqs import adapter
    for name, value in aws.proxy.environment().items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(adapter, "BACKOFF_SECONDS", (0.1,))
    adapter._hooks_run.clear()

    def build(queue_url, secrets=None, folder="data", **extra):
        services = SimpleNamespace(secrets=Secrets({**PLUGIN_KEYS, **(secrets or {})}),
                                   data_dir=tmp_path / folder, legacy_data_dir=tmp_path / "old")
        one = adapter.SqsTransport(services, PlatformSettings(enabled=True, extra={"queue_url": queue_url, **extra}))
        one.WAIT_SECONDS, one.REPLY_RETRY_SECONDS, one.SETTLE_SECONDS = 1, (), 0
        return one

    yield build
    adapter._TURNS.clear()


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
    context = SimpleNamespace(session=SimpleNamespace(origin=origin), services=transport._services)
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


def brain(adapter, *steps):
    """What Hermes does with one message. ``steps`` are hook names, and texts it sends as the final reply."""
    async def run(message):
        async def work():
            await adapter.processing_started(message.chat_id, message.message_id)
            for step in steps:
                if isinstance(step, str):
                    await adapter.send(final(message, step))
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


def test_a_request_hermes_turns_away_goes_back_to_the_queue(aws, make, monkeypatch):
    """While Hermes shuts down it answers with a notice. The request runs at the next delivery."""
    from sqs import adapter as module

    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        adapter.TURNED_AWAY_SECONDS = (1,)
        module._hooks_run.set()
        away = brain(adapter, "The gateway is restarting")
        works = brain(adapter, ("start", {}), ("reply", {"assistant_response": "Yes."}), ("end", {}), "Yes.")
        host = Host()

        async def first_away(message):
            await (away if len(host.messages) == 1 else works)(message)
        host.brain = first_away
        item = await one_request(aws, adapter, host, table)
        assert (item["text"], len(host.messages)) == ("Yes.", 2)
    asyncio.run(run())


@pytest.mark.parametrize("hooks_run, receives", [(True, 2), (False, 1)])
def test_a_request_that_never_runs_gets_an_outcome(aws, make, hooks_run, receives):
    """After a few deliveries. At once when no hook ever ran here, because then another Hermes may have done it."""
    from sqs import adapter as module

    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)
        adapter.TURNED_AWAY_SECONDS, adapter.MAX_RECEIVES = (1,), 2
        if hooks_run:
            module._hooks_run.set()
        host = Host(brain=brain(adapter, "private notice"))
        item = await one_request(aws, adapter, host, table)
        assert (item["status"], item["error"]["code"]) == ("error", "not_run")
        assert "private" not in str(item) and len(host.messages) == receives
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
        assert turn.attachments == ["/tmp/a.pdf"]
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
        assert hook("start", adapter, turn_id="t-2") is None  # Hermes started the same request over
        hook("reply", adapter, turn_id="t-1", assistant_response="old")
        hook("end", adapter, turn_id="t-1", failed=True)
        assert (turn.answer, turn.ended) == ("", None)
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


@pytest.mark.parametrize("fields, expected", [
    ({"ended": {}, "answer": "Yes.", "final": "Yes."}, ("Yes.", "")),
    ({"ended": {}, "answer": "Yes.", "final": "Reasoning: hm\n\nYes.\n\n_fake, 2 s_"}, ("Yes.", "")),
    ({"ended": {}, "answer": "key sk-1", "final": "key ***"}, ("key ***", "")),  # Hermes redacted it
    ({"ended": {}, "answer": "NO_REPLY"}, ("", "empty_reply")),
    ({"ended": {}, "answer": REPORT, "final": "See  and  now.",
      "attachments": ["https://example.com/a.png", "/tmp/r.pdf"]}, (REPORT, "")),
    ({"ended": {}, "answer": "key sk-1 in /tmp/r.pdf", "final": "key *** in",
      "attachments": ["/tmp/r.pdf"]}, ("key *** in\n/tmp/r.pdf", "")),
    ({"ended": {}, "answer": "MEDIA:/tmp/r.pdf", "attachments": ["/tmp/r.pdf"]}, ("/tmp/r.pdf", "")),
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
