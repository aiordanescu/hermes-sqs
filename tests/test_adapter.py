"""The adapter against the fake AWS, with Hermes' own base classes but no gateway process."""

import asyncio
import contextlib

import pytest

from conftest import needs_hermes, wait_for

pytestmark = needs_hermes


@pytest.fixture
def make(aws, tmp_path, monkeypatch):
    """Factory: ``make(queue_url, **extra)`` gives an adapter that is allowed to use the queue."""
    from gateway.config import PlatformConfig
    from gateway.platform_registry import PlatformEntry, platform_registry
    from sqs import adapter
    monkeypatch.setenv("AWS_ENDPOINT_URL", aws.url)
    monkeypatch.setenv("HERMES_GATEWAY_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(adapter, "BACKOFF_SECONDS", (0.1,))
    if not platform_registry.is_registered("sqs"):
        platform_registry.register(PlatformEntry(
            name="sqs", label="Amazon SQS", adapter_factory=None, check_fn=lambda: True))

    def build(queue_url, **extra):
        config = PlatformConfig(enabled=True, extra={"queue_url": queue_url, **extra})
        one = adapter.SqsAdapter(config, tmp_path / "data")
        one.WAIT_SECONDS = 1
        one.REPLY_RETRY_SECONDS = ()
        return one

    return build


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
    {"reply_queue_url": "http://127.0.0.1/1/b", "reply_table": "t"}, {"reply_queue_url": "http://127.0.0.1/1/a"}])
def test_bad_settings_are_fatal(make, extra):
    adapter = make(**{"queue_url": "http://127.0.0.1/1/a", **extra})
    assert asyncio.run(adapter.connect()) is False
    assert (adapter.fatal_error_code, adapter.fatal_error_retryable) == ("config_error", False)


def test_a_queue_outside_the_allowlist_is_not_read(aws, make):
    queue = aws.queue()
    aws.put(queue, body="hi")
    adapter = make(queue)
    adapter.set_authorization_check(lambda *args, **kwargs: False)
    aws.calls.clear()
    assert asyncio.run(adapter.connect()) is False
    assert (adapter.fatal_error_code, adapter.fatal_error_retryable) == ("not_allowed", False)
    assert aws.calls == []


@pytest.mark.parametrize("error, code", [
    ((400, "InvalidClientTokenId"), "sqs_auth_failed"), ((400, "AccessDenied"), "sqs_auth_failed"),
    ((400, "QueueDoesNotExist"), "sqs_queue_missing"), ((503, "ServiceUnavailable"), "sqs_unreachable")])
def test_connect_errors_are_retryable_and_named(aws, make, error, code):
    adapter = make(aws.queue())
    aws.fail(*error)
    assert asyncio.run(adapter.connect()) is False
    assert (adapter.fatal_error_code, adapter.fatal_error_retryable) == (code, True)
    assert "secret-arn" not in adapter.fatal_error_message


def test_a_queue_deleted_while_polling_goes_to_the_reconnect(aws, make):
    async def run():
        adapter, told = make(aws.queue()), []

        async def handler(failed):
            told.append((failed.fatal_error_code, failed.fatal_error_retryable))
            await failed.disconnect()
        adapter.set_fatal_error_handler(handler)
        assert await adapter.connect()
        aws.sqs.delete_queue(QueueUrl=adapter._queue_url)
        await until(lambda: told)
        assert told == [("sqs_queue_missing", True)]
    asyncio.run(run())


def test_a_short_outage_only_backs_off(aws, make):
    async def run():
        adapter = make(aws.queue())
        assert await adapter.connect()
        aws.fail(503, "ServiceUnavailable")
        aws.calls.clear()
        await until(lambda: aws.calls.count("ReceiveMessage") > 4)
        assert not adapter.has_fatal_error
        aws.fail()
        await adapter.disconnect()
    asyncio.run(run())


def test_disconnect_is_prompt_during_a_long_poll(aws, make):
    async def run():
        adapter = make(aws.queue())
        adapter.WAIT_SECONDS = 20
        assert await adapter.connect()
        await until(lambda: "ReceiveMessage" in aws.calls)
        began = asyncio.get_running_loop().time()
        await adapter.disconnect()
        assert asyncio.get_running_loop().time() - began < 1
    asyncio.run(run())


def test_an_error_after_the_claim_still_gets_an_outcome(aws, make):
    async def run():
        table = aws.table()
        adapter = make(aws.queue(), reply_table=table)

        async def broken(event):
            raise RuntimeError("private detail")
        adapter.handle_message = broken
        assert await adapter.connect()
        aws.put(adapter._queue_url, text="hi", request_id="r-1")
        await until(lambda: aws.item(table, "r-1"))
        item = aws.item(table, "r-1")
        assert (item["status"], item["error"]["code"]) == ("error", "not_run")
        assert "private detail" not in str(item)
        await adapter.disconnect()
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
    """``pre_llm_call`` stops a request that expired on its way, and a turn whose request is closed."""
    import time
    from gateway.session_context import clear_session_vars, set_session_vars
    from sqs import adapter
    from sqs.messages import Request
    turn = adapter._Turn(Request("r-1", "c", "hi", expires_at=time.time() + 60))
    tokens = set_session_vars(platform="sqs", user_id="queue", message_id="r-1")
    try:
        assert adapter._before_model(platform="subagent") is None
        assert adapter._before_model(platform="sqs")["action"] == "block"  # no open request
        adapter._TURNS["queue", "r-1"] = turn
        assert adapter._before_model(platform="sqs") is None and not turn.expired
        turn.request.expires_at = time.time() - 1
        assert adapter._before_model(platform="sqs")["action"] == "block" and turn.expired
        turn.request.expires_at = None
        turn.done.set()
        assert adapter._before_model(platform="sqs")["action"] == "block"
    finally:
        adapter._TURNS.clear()
        clear_session_vars(tokens)


@pytest.mark.parametrize("fields, expected", [
    ({"ended": {}, "answer": "Yes.", "final": "Yes."}, ("Yes.", "")),
    ({"ended": {}, "answer": "Yes.", "final": "Reasoning: hm\n\nYes.\n\n_fake, 2 s_"}, ("Yes.", "")),
    ({"ended": {}, "answer": "key sk-1", "final": "key ***"}, ("key ***", "")),  # Hermes redacted it
    ({"ended": {}, "answer": "NO_REPLY"}, ("", "empty_reply")),
    ({"ended": {"failed": True}, "final": "Sorry, the provider failed"}, ("", "agent_failed")),
    ({"ended": {"interrupted": True}, "final": "partial"}, ("", "interrupted")),
    ({"stopped": True, "ended": {}, "answer": "Yes.", "final": "Yes."}, ("", "interrupted")),
    ({"final": "You are not authorized"}, ("", "not_run")),
    ({"expired": True, "ended": {}, "final": "This request is no longer open."}, ("", "expired"))])
def test_outcome(make, fields, expected):
    from sqs import adapter
    from sqs.messages import Request

    async def run():
        turn = adapter._Turn(Request("r-1", "c", "hi"))
        turn.__dict__.update(fields)
        return make("http://127.0.0.1/1/a")._outcome(turn)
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
            import json
            body, = [json.loads(message["Body"]) for message in aws.messages(url)]
            assert body["text"] == text
    asyncio.run(run())


def test_a_fifo_request_queue(aws, make):
    async def run():
        table = aws.table()
        url = aws.sqs.create_queue(QueueName="requests.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
        adapter = make(url, reply_table=table)
        assert await adapter.connect()
        for number in (1, 2):
            aws.sqs.send_message(QueueUrl=url, MessageBody='{"text": "", "request_id": "r-%d"}' % number,
                                 MessageGroupId="g", MessageDeduplicationId=str(number))
        await until(lambda: aws.item(table, "r-1") and aws.item(table, "r-2"))
        assert aws.left(url) == 0
        await adapter.disconnect()
    asyncio.run(run())
