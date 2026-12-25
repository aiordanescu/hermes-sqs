"""Amazon SQS platform adapter: long-poll one request queue in, one outcome per request out.

config.yaml ``platforms.sqs.extra`` (each key also as an env var, which wins): ``queue_url`` (required),
``reply_queue_url`` or ``reply_table``, ``reply_ttl_seconds``, ``region``, ``max_concurrency``,
``max_reply_chars``, ``voice_style``. Credentials come from the normal AWS chain, or from
SQS_ACCESS_KEY_ID / SQS_SECRET_ACCESS_KEY. SQS_ALLOWED_USERS lists queue names.
Identity: whoever may write to the queue may talk to the agent. ``user_id`` is the queue name; the
``sender`` field is an unverified label and grants nothing.

Life of a request: receive -> wait for its conversation -> check expiry -> claim in SQLite -> delete from
SQS -> run -> record the outcome in SQLite -> deliver it. After the claim it never runs again, so a crash
can lose a turn but not repeat one; the next start reports such a request as ``interrupted``.
"""

import asyncio
import contextlib
import json
import logging
import random
import re
import sqlite3
import sys
import threading
import time
import types
from pathlib import Path
from typing import Any, Callable, Optional
from weakref import WeakValueDictionary

try:
    import boto3
    from boto3.dynamodb.types import TypeSerializer
    from botocore.config import Config
    from botocore.exceptions import (
        ClientError, CredentialRetrievalError, NoCredentialsError, NoRegionError, PartialCredentialsError)
    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False

from gateway.config import Platform, PlatformConfig
from gateway.platforms._shared import extra_or_secret, get_scoped_secret, seed_extra_from_env
from gateway.platforms.base import BasePlatformAdapter, ProcessingOutcome, SendResult
from gateway.platforms.event import MessageEvent, MessageType
from gateway.platforms.helpers import strip_markdown
from gateway.session_context import get_session_env

from .messages import MAX_REPLY_CHARS, Request, cut_at_sentence, parse_request, reply_record
from .store import RequestStore

logger = logging.getLogger(__name__)

BACKOFF_SECONDS = (1, 2, 5, 10, 30, 60)
DEFAULT_REPLY_TTL_SECONDS = 86_400
DEFAULT_MAX_CONCURRENCY = 4
_TRUTHY = ("1", "true", "yes", "on")
_REGION_RE = re.compile(r"https://(?:sqs|sqs-fips)\.([a-z0-9-]+)\.amazonaws\.")
# Lone surrogates cannot be encoded, and SQS refuses the two noncharacters.
_UNSENDABLE_RE = re.compile("[\ud800-\udfff\ufffe\uffff]")
_AUTH_CODES = frozenset({
    "AccessDenied", "AccessDeniedException", "AuthFailure", "ExpiredToken", "ExpiredTokenException",
    "IncompleteSignature", "InvalidAccessKeyId", "InvalidClientTokenId", "InvalidSignatureException",
    "MissingAuthenticationToken", "OptInRequired", "SignatureDoesNotMatch", "UnrecognizedClientException"})
_MISSING_CODES = frozenset({
    "AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist", "InvalidAddress"})

PLATFORM_HINT = (
    "You are answering a request that arrived through an Amazon SQS queue. Only your final answer is returned, "
    "once, as text without attachments. Nobody can answer a question or approve a command during this turn, and "
    "you cannot send anything later, so finish the work now and say plainly what you could not do.")
VOICE_PROMPT = (
    "Your answer will be read aloud. Reply in a few short, plain sentences. Do not use markdown, lists, "
    "tables, links, code or emojis. Write numbers and units the way a person would say them.")


class _Turn:
    """One request while Hermes runs it. The hooks below fill it in from worker threads."""

    def __init__(self, request: Request):
        self.request = request
        self.done = asyncio.Event()
        self.expired = self.stopped = False
        self.ended: Optional[dict[str, Any]] = None  # on_session_end's own verdict
        self.answer = ""  # the model's final text
        self.final: Optional[str] = None  # what Hermes sent as the final reply


# (queue name, request_id) -> _Turn, shared by the adapter and the hooks. It lives outside this module
# because a forced plugin reload imports the module again while the old adapter keeps running.
_TURNS: dict[tuple[str, str], _Turn] = sys.modules.setdefault(
    "hermes_sqs_turns", types.ModuleType("hermes_sqs_turns")).__dict__.setdefault("turns", {})


def _error_code(exc: BaseException) -> str:
    """AWS error code or exception class; the message can hold ARNs and is never logged."""
    if BOTO3_AVAILABLE and isinstance(exc, ClientError):
        return str(exc.response.get("Error", {}).get("Code") or "ClientError")
    return type(exc).__name__


def _needs_fixing(exc: BaseException) -> str:
    """The fatal code for an error that waiting will not cure, or "" for an outage or throttling."""
    code = _error_code(exc)
    if code in _MISSING_CODES:
        return "sqs_queue_missing"
    if code in _AUTH_CODES or isinstance(exc, (NoCredentialsError, PartialCredentialsError, CredentialRetrievalError)):
        return "sqs_auth_failed"
    return ""


def _queue_name(url: str) -> str:
    return url.rstrip("/").rpartition("/")[2]


def _int_setting(extra: dict, key: str, env: str, default: int, low: int, high: int) -> int:
    value = int(extra_or_secret(extra, key, env, default))
    if not low <= value <= high:
        raise ValueError(f"{key} must be between {low} and {high}")
    return value


class SqsAdapter(BasePlatformAdapter):
    """SQS long poll in; SQS message or DynamoDB item out."""

    SUPPORTS_MESSAGE_EDITING = False
    supports_async_delivery = False  # a later message would have no request to answer
    interactive_resume = False
    WAIT_SECONDS = 20  # SQS long-poll maximum
    # Short, because a message can be held by nobody: after a crash, or when a stopped gateway's last long
    # poll still takes one. A message that waits here is kept hidden by a heartbeat.
    VISIBILITY_SECONDS = 30
    HEARTBEAT_SECONDS = 10
    REPLY_RETRY_SECONDS = (0.5, 2)
    TURN_CHECK_SECONDS = 5
    CLOSE_SECONDS = 3.5  # the gateway gives disconnect() 5 seconds

    def __init__(self, config: PlatformConfig, data_dir: Path):
        super().__init__(config=config, platform=Platform("sqs"))
        extra = config.extra or {}
        self._queue_url = str(extra_or_secret(extra, "queue_url", "SQS_QUEUE_URL")).strip()
        self._queue = _queue_name(self._queue_url)
        self._reply_queue_url = str(extra_or_secret(extra, "reply_queue_url", "SQS_REPLY_QUEUE_URL")).strip()
        self._reply_table = str(extra_or_secret(extra, "reply_table", "SQS_REPLY_TABLE")).strip()
        match = _REGION_RE.match(self._queue_url)
        self._region = str(extra_or_secret(extra, "region", "SQS_REGION")).strip() or (match[1] if match else "")
        self._voice = str(extra_or_secret(extra, "voice_style", "SQS_VOICE_STYLE")).strip().lower() in _TRUTHY
        self._keys = {}
        if key_id := str(get_scoped_secret("SQS_ACCESS_KEY_ID", "")).strip():
            self._keys = {"aws_access_key_id": key_id,
                          "aws_secret_access_key": str(get_scoped_secret("SQS_SECRET_ACCESS_KEY", "")).strip()}
        self._config_error = ""
        try:
            self._ttl = _int_setting(extra, "reply_ttl_seconds", "SQS_REPLY_TTL_SECONDS",
                                     DEFAULT_REPLY_TTL_SECONDS, 60, 365 * 86_400)
            self._slots = _int_setting(extra, "max_concurrency", "SQS_MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY, 1, 50)
            self._max_reply = _int_setting(extra, "max_reply_chars", "SQS_MAX_REPLY_CHARS",
                                           MAX_REPLY_CHARS, 1, MAX_REPLY_CHARS)
        except (TypeError, ValueError) as exc:
            self._config_error = f"Bad SQS setting: {exc}"
        if not self._queue:
            self._config_error = "SQS_QUEUE_URL is not set"
        elif self._reply_queue_url and self._reply_table:
            self._config_error = "Set SQS_REPLY_QUEUE_URL or SQS_REPLY_TABLE, not both"
        elif self._reply_queue_url == self._queue_url:
            self._config_error = "The reply queue must not be the request queue"
        self._store = RequestStore(data_dir)
        self._sqs = self._dynamodb = None
        self._poll_task: Optional[asyncio.Task] = None
        self._handlers: set[asyncio.Task] = set()
        self._locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._sending: set[str] = set()
        self._outbox_failures, self._outbox_retry_at = 0, 0.0
        self._closing = threading.Event()

    # -- Connection lifecycle -----------------------------------------------

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if not BOTO3_AVAILABLE:
            return self._refuse("missing_dependency", "boto3 is not installed (pip install boto3)", retryable=False)
        if self._config_error:
            return self._refuse("config_error", self._config_error, retryable=False)
        # Another Hermes would run the turns, and its hooks, which tell an answer from a failure, are not here.
        proxy_url = getattr(self.gateway_runner, "_get_proxy_url", None)
        if proxy_url is not None and proxy_url():
            return self._refuse("config_error", "SQS does not work in gateway proxy mode", retryable=False)
        # Checked here so that a missing allowlist entry leaves the messages in the queue.
        if self._is_sender_authorized(self._queue, "dm", self._queue) is False:
            return self._refuse("not_allowed", f"Queue {self._queue!r} is not in SQS_ALLOWED_USERS", retryable=False)
        if not self._acquire_platform_lock("sqs", self._queue_url, f"SQS queue {self._queue}"):
            return False
        try:
            self._sqs, self._dynamodb = await self._call(self._make_clients)
            await self._call(self._sqs.get_queue_attributes, QueueUrl=self._queue_url, AttributeNames=["QueueArn"])
            await asyncio.to_thread(self._store.open)
            await self._report_interrupted()
        except Exception as exc:
            self._release_platform_lock()
            if isinstance(exc, NoRegionError):
                return self._refuse("config_error", "SQS_REGION is not set", retryable=False)
            code = _needs_fixing(exc) or ("sqs_store_failed" if isinstance(exc, sqlite3.Error) else "sqs_unreachable")
            return self._refuse(code, f"Cannot use SQS queue {self._queue}: {_error_code(exc)}", retryable=True)
        self._closing.clear()
        self._mark_connected()
        self._poll_task = asyncio.create_task(self._poll_loop())
        self._wire_plugin_handlers(None)
        logger.info("[%s] Polling queue %s, replies go to %s", self.name, self._queue,
                    f"queue {_queue_name(self._reply_queue_url)}" if self._reply_queue_url
                    else f"table {self._reply_table}" if self._reply_table else "nobody (one-way)")
        return True

    def _refuse(self, code: str, message: str, *, retryable: bool) -> bool:
        logger.error("[%s] %s", self.name, message)
        self._set_fatal_error(code, message, retryable=retryable)
        return False

    def _make_clients(self) -> tuple[Any, Any]:
        session = boto3.session.Session(region_name=self._region or None, **self._keys)
        config = Config(connect_timeout=5, read_timeout=self.WAIT_SECONDS + 10,
                        retries={"mode": "standard", "max_attempts": 2}, max_pool_connections=self._slots + 10)
        dynamodb = session.client("dynamodb", config=config) if self._reply_table else None
        return session.client("sqs", config=config), dynamodb

    async def disconnect(self) -> None:
        self._mark_disconnected()
        self._closing.set()
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None
        # cancel_background_tasks() ran before this on a shutdown; a turn still open here was not told.
        for key, turn in list(_TURNS.items()):
            if key[0] == self._queue and not turn.done.is_set():
                turn.stopped = True
                turn.done.set()
        if self._handlers:
            _, late = await asyncio.wait(self._handlers, timeout=self.CLOSE_SECONDS)
            for task in late:  # its outcome is in the store or is reported at the next start
                task.cancel()
        self._release_platform_lock()

    async def _call(self, fn: Callable, **kwargs: Any) -> Any:
        """Run a blocking boto3 call in a daemon thread: an executor thread stuck in a 20-second long poll
        would hold up the end of the process."""
        loop = asyncio.get_running_loop()
        future = loop.create_future()

        def settle(result: Any, error: Optional[Exception]) -> None:
            if not future.done():
                future.set_exception(error) if error else future.set_result(result)

        def run() -> None:
            result = error = None
            try:
                result = fn(**kwargs)
            except Exception as exc:
                error = exc
            with contextlib.suppress(RuntimeError):  # the loop is closed
                loop.call_soon_threadsafe(settle, result, error)

        threading.Thread(target=run, name="hermes-sqs", daemon=True).start()
        return await future

    # -- Receiving ----------------------------------------------------------

    def _receive(self, count: int) -> list[dict[str, Any]]:
        messages = self._sqs.receive_message(
            QueueUrl=self._queue_url, MaxNumberOfMessages=count, WaitTimeSeconds=self.WAIT_SECONDS,
            VisibilityTimeout=self.VISIBILITY_SECONDS).get("Messages", [])
        if not self._closing.is_set():
            return messages
        for message in messages:  # nobody waits for this poll any more: hand them back
            with contextlib.suppress(Exception):
                self._sqs.change_message_visibility(
                    QueueUrl=self._queue_url, ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0)
        return []

    def _gateway_busy(self) -> bool:
        """True while Hermes shuts down or still restores its sessions after a start. It would set a message
        aside then and return nothing, which looks like a finished turn. Until then they stay in SQS."""
        runner = self.gateway_runner
        return any(getattr(runner, flag, False) for flag in (
            "_draining", "_external_drain_active", "_startup_restore_in_progress"))

    async def _poll_loop(self) -> None:
        failures = 0
        while True:
            await self._flush_outbox()
            free = self._slots - len(self._handlers)
            if free <= 0 or self._gateway_busy():
                if self._handlers:
                    await asyncio.wait(self._handlers, timeout=1, return_when=asyncio.FIRST_COMPLETED)
                else:
                    await asyncio.sleep(1)
                continue
            try:
                messages = await self._call(self._receive, count=min(free, 10))
            except Exception as exc:
                # Not while requests are open: the reconnect replaces this adapter, and their replies with it.
                if (fatal := _needs_fixing(exc)) and not self._handlers:
                    self._refuse(fatal, f"Cannot use SQS queue {self._queue}: {_error_code(exc)}", retryable=True)
                    await self._notify_fatal_error()
                    return
                delay = BACKOFF_SECONDS[min(failures, len(BACKOFF_SECONDS) - 1)] * random.uniform(0.8, 1.2)
                failures += 1
                logger.warning("[%s] Receive failed (%s), attempt %d; next in %.0fs",
                               self.name, _error_code(exc), failures, delay)
                await asyncio.sleep(delay)
                continue
            if failures:
                logger.info("[%s] Receiving again after %d failed attempts", self.name, failures)
                failures = 0
            for message in messages:
                task = asyncio.create_task(self._handle(message))
                self._handlers.add(task)
                task.add_done_callback(self._handlers.discard)

    async def _handle(self, message: dict[str, Any]) -> None:
        """Take one SQS message to its outcome."""
        receipt = message["ReceiptHandle"]
        request = parse_request(message["Body"], message["MessageId"], self._queue)
        heartbeat = asyncio.create_task(self._keep_invisible(receipt))
        try:
            # One request at a time per conversation. Hermes would merge a second message into the running
            # turn or interrupt it, and then two requests would share one answer.
            lock = self._locks.setdefault(request.conversation_id, asyncio.Lock())
            async with lock:
                if self._closing.is_set() or self._gateway_busy():
                    await self._visibility(receipt, 0)
                    return
                claimed = await asyncio.to_thread(self._store.claim, request.request_id, request.conversation_id)
                heartbeat.cancel()
                await self._delete(receipt, request.request_id)
                if not claimed:
                    logger.warning("[%s] Dropped a duplicate of request %s", self.name, request.request_id)
                    return
                await self._process(request, len(message["Body"]))
        except Exception as exc:  # before the claim SQS redelivers it; after it the next start reports it
            logger.error("[%s] Request %s failed in the adapter (%s)", self.name, request.request_id,
                         type(exc).__name__, exc_info=logger.isEnabledFor(logging.DEBUG))
        finally:
            heartbeat.cancel()

    async def _keep_invisible(self, receipt: str) -> None:
        """Hold a message that waits for its conversation, so SQS does not hand it out again."""
        while True:
            await asyncio.sleep(self.HEARTBEAT_SECONDS)
            await self._visibility(receipt, self.VISIBILITY_SECONDS)

    async def _visibility(self, receipt: str, seconds: int) -> None:
        try:
            await self._call(self._sqs.change_message_visibility, QueueUrl=self._queue_url,
                             ReceiptHandle=receipt, VisibilityTimeout=seconds)
        except Exception as exc:  # it may come back early; the claim still keeps it from running twice
            logger.warning("[%s] Could not set a message's visibility (%s)", self.name, _error_code(exc))

    async def _delete(self, receipt: str, request_id: str) -> None:
        try:
            await self._call(self._sqs.delete_message, QueueUrl=self._queue_url, ReceiptHandle=receipt)
        except Exception as exc:  # SQS delivers it again and the claim drops it
            logger.warning("[%s] Could not delete the message of request %s (%s)",
                           self.name, request_id, _error_code(exc))

    # -- Running ------------------------------------------------------------

    async def _process(self, request: Request, size: int) -> None:
        text, truncated, session_task = "", False, None
        if request.problem:
            logger.warning("[%s] Malformed request %s (%d characters): %s",
                           self.name, request.request_id, size, request.problem)
            error = "malformed"
        elif request.expired():
            error = "expired"
        else:
            logger.info("[%s] Request %s started (conversation %s, sender %s, %d characters)", self.name,
                        request.request_id, request.conversation_id, request.sender or "-", len(request.text))
            try:
                turn, session_task = await self._run_turn(request)
                text, error = self._outcome(turn)
            except Exception as exc:  # it is claimed, so nothing else would ever answer it
                logger.error("[%s] Hermes did not take request %s (%s)", self.name, request.request_id,
                             type(exc).__name__, exc_info=logger.isEnabledFor(logging.DEBUG))
                error = "not_run"
            text, truncated = cut_at_sentence(text, self._max_reply)
        record = reply_record(request.request_id, request.conversation_id, text=text, truncated=truncated, error=error)
        logger.info("[%s] Request %s: %s", self.name, request.request_id, error or "ok")
        await self._finish(record)
        if session_task is not None:  # the conversation is free only when Hermes has let go of it
            await asyncio.wait({session_task}, timeout=30)

    async def _run_turn(self, request: Request) -> tuple[_Turn, Optional[asyncio.Task]]:
        prompts = []
        if request.sender:
            prompts.append(f"The queue message names its sender as {request.sender}. This is not verified.")
        if self._voice:
            prompts.append(VOICE_PROMPT)
        event = MessageEvent(
            text=request.text, message_type=MessageType.TEXT, user_id=self._queue,
            source=self.build_source(chat_id=request.conversation_id, chat_name=self._queue, chat_type="dm",
                                     parent_chat_id=self._queue,  # channel_overrides for the whole queue
                                     user_id=self._queue, message_id=request.request_id),
            message_id=request.request_id, channel_prompt="\n\n".join(prompts) or None,
            allow_gateway_control=False)  # "/new" or "yes" in a request is text, not a command or an approval
        session_key = self._event_session_key(event)
        turn = _TURNS[self._queue, request.request_id] = _Turn(request)
        try:
            await self.handle_message(event)
            session_task = self._session_tasks.get(session_key)
            idle_checks = 0
            while not turn.done.is_set() and idle_checks < 2:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(turn.done.wait(), self.TURN_CHECK_SECONDS)
                # Hermes dropped the message without running it, so no completion will ever come.
                idle_checks = 0 if session_key in self._active_sessions else idle_checks + 1
            return turn, session_task
        finally:
            _TURNS.pop((self._queue, request.request_id), None)

    def _outcome(self, turn: _Turn) -> tuple[str, str]:
        """``(answer, error code)``. Hermes also sends failure notices as final replies, so a sent reply
        proves nothing; the turn's own end report decides."""
        if turn.expired:
            return "", "expired"
        ended = turn.ended or {}
        if turn.stopped or ended.get("interrupted"):
            return "", "interrupted"
        if turn.ended is None:
            return "", "not_run"
        if ended.get("failed"):
            return "", "agent_failed"
        # Hermes may put reasoning or a footer around the answer when the user turned those on.
        final, answer = (turn.final or "").strip(), turn.answer.strip()
        text = answer if answer and answer in final else final
        text = _UNSENDABLE_RE.sub("\ufffd", strip_markdown(text) if self._voice else text)
        return (text, "") if text else ("", "empty_reply")

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None,
                   metadata: Optional[dict[str, Any]] = None) -> SendResult:
        """Keep the final answer of an open request; refuse everything else. Interim text must be refused,
        not swallowed: Hermes skips the final reply when it believes the same text was already delivered."""
        turn = _TURNS.get((self._queue, str(reply_to or "")))
        flags = metadata or {}
        if (turn is None or turn.request.conversation_id != chat_id or not flags.get("notify")
                or flags.get("_interim_send")):
            logger.debug("[%s] Not delivering a non-final message (%d characters)", self.name, len(content or ""))
            return SendResult(success=False, error="SQS delivers only the final answer to an open request")
        if turn.final is None:
            turn.final = content or ""
        return SendResult(success=True, message_id=turn.request.request_id)

    # Hermes cuts image links and paths of existing files out of the text to send them as attachments. There
    # are none here, so they stay in the answer.
    @staticmethod
    def extract_images(content: str) -> tuple[list[tuple[str, str]], str]:
        return [], content

    @staticmethod
    def extract_local_files(content: str) -> tuple[list[str], str]:
        return [], content

    async def _send_exec_approval_prompt(self, prompt: Any) -> SendResult:
        """Nobody can approve: a "declined" result refuses the command now instead of after the timeout."""
        return SendResult(success=False, error="SQS cannot ask for approval",
                          raw_response={"success": False, "code": "egress_declined"})

    async def on_processing_complete(self, event: MessageEvent, outcome: ProcessingOutcome) -> None:
        turn = _TURNS.get((self._queue, str(event.message_id or "")))
        if turn is not None:
            turn.stopped = turn.stopped or outcome is ProcessingOutcome.CANCELLED
            turn.done.set()

    def reply_is_private(self, event: MessageEvent) -> bool:
        """Keeps Hermes from resuming a turn or resending its answer after a restart, when the request may
        have expired and its outcome was already reported."""
        return True

    async def send_typing(self, chat_id: str, metadata: Any = None) -> None:
        return None

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        return {"name": chat_id, "type": "dm"}

    # -- Replying -----------------------------------------------------------

    async def _finish(self, record: dict[str, Any]) -> None:
        """Record the outcome, then deliver it. What fails here stays in the store for _flush_outbox."""
        request_id = record["request_id"]
        replies = bool(self._reply_queue_url or self._reply_table)
        self._sending.add(request_id)
        try:
            try:
                await asyncio.to_thread(self._store.finish, request_id, record if replies else None)
            except sqlite3.Error as exc:
                logger.error("[%s] Could not store the outcome of request %s (%s)",
                             self.name, request_id, type(exc).__name__)
            if replies:
                for delay in (*self.REPLY_RETRY_SECONDS, None):
                    if await self._deliver(record) or delay is None:
                        break
                    await asyncio.sleep(delay)
        finally:
            self._sending.discard(request_id)

    async def _deliver(self, record: dict[str, Any]) -> bool:
        request_id = record["request_id"]
        try:
            await self._write_reply(record)
        except Exception as exc:
            logger.warning("[%s] Could not deliver the reply to request %s (%s); it is kept and retried",
                           self.name, request_id, _error_code(exc))
            return False
        try:
            await asyncio.to_thread(self._store.sent, request_id)
        except sqlite3.Error as exc:
            logger.warning("[%s] Reply to request %s may be sent twice (%s)", self.name, request_id, type(exc).__name__)
        return True

    async def _write_reply(self, record: dict[str, Any]) -> None:
        request_id = record["request_id"]
        if self._reply_table:
            item = {**record, "ttl": record["completed_at"] + self._ttl}
            try:
                await self._call(self._dynamodb.put_item, TableName=self._reply_table,
                                 Item={key: TypeSerializer().serialize(value) for key, value in item.items()},
                                 ConditionExpression="attribute_not_exists(request_id)")
            except ClientError as exc:
                if _error_code(exc) != "ConditionalCheckFailedException":
                    raise
                # The first outcome stands: a retry of a write that did succeed, or a reused request_id.
                logger.info("[%s] Request %s already has a reply item", self.name, request_id)
            return
        fifo = {"MessageGroupId": record["conversation_id"], "MessageDeduplicationId": request_id}
        await self._call(
            self._sqs.send_message, QueueUrl=self._reply_queue_url, MessageBody=json.dumps(record, ensure_ascii=False),
            MessageAttributes={"request_id": {"DataType": "String", "StringValue": request_id}},
            **(fifo if self._reply_queue_url.endswith(".fifo") else {}))

    async def _flush_outbox(self) -> None:
        """Deliver replies left over from an outage or an earlier process. Never raises."""
        if time.monotonic() < self._outbox_retry_at or not (self._reply_queue_url or self._reply_table):
            return
        try:
            for request_id in await asyncio.to_thread(self._store.unsent):
                if request_id in self._sending:
                    continue
                self._sending.add(request_id)
                try:  # read it only now: _finish may have delivered it since the list was made
                    record = await asyncio.to_thread(self._store.reply, request_id)
                    delivered = record is None or await self._deliver(record)
                finally:
                    self._sending.discard(request_id)
                if not delivered:
                    self._outbox_failures += 1
                    self._outbox_retry_at = time.monotonic() + min(300, 5 * 2 ** min(self._outbox_failures, 6))
                    return
            self._outbox_failures = 0
        except sqlite3.Error as exc:
            logger.warning("[%s] Could not read undelivered replies (%s)", self.name, type(exc).__name__)

    async def _report_interrupted(self) -> None:
        """Requests an earlier process started and never finished get an ``interrupted`` outcome."""
        replies = bool(self._reply_queue_url or self._reply_table)
        for request_id, conversation_id in await asyncio.to_thread(self._store.running):
            logger.warning("[%s] Request %s was interrupted by a restart", self.name, request_id)
            record = reply_record(request_id, conversation_id, error="interrupted")
            await asyncio.to_thread(self._store.finish, request_id, record if replies else None)


# -- Hooks --------------------------------------------------------------------


def _hook_turn() -> Optional[_Turn]:
    """The request the calling hook's agent is working on."""
    return _TURNS.get((get_session_env("HERMES_SESSION_USER_ID", ""), get_session_env("HERMES_SESSION_MESSAGE_ID", "")))


def _before_model(platform: str = "", **_: Any) -> Optional[dict[str, str]]:
    """``pre_llm_call``: the last moment before work begins. Also stops any SQS turn without an open
    request, such as one Hermes tries to continue after its outcome was reported."""
    if platform != "sqs":  # a subagent's platform is "subagent"
        return None
    turn = _hook_turn()
    if turn is not None and not turn.done.is_set():
        if not turn.request.expired():
            return None
        turn.expired = True
    return {"action": "block", "message": "This request is no longer open."}


def _after_model(platform: str = "", assistant_response: Any = "", **_: Any) -> None:
    if platform == "sqs" and (turn := _hook_turn()) is not None:
        turn.answer = assistant_response if isinstance(assistant_response, str) else ""


def _turn_ended(platform: str = "", failed: bool = False, interrupted: bool = False, **_: Any) -> None:
    if platform == "sqs" and (turn := _hook_turn()) is not None:
        turn.ended = {"failed": failed, "interrupted": interrupted}


# -- Plugin registration ------------------------------------------------------


def _configured(config: Any) -> bool:
    return bool(extra_or_secret(getattr(config, "extra", {}) or {}, "queue_url", "SQS_QUEUE_URL"))


def _env_enablement() -> Optional[dict[str, Any]]:
    return seed_extra_from_env((("SQS_QUEUE_URL", "queue_url", None),)) or None


def register(ctx) -> None:
    """Plugin entry point, called by the Hermes plugin system at startup."""
    ctx.register_hook("pre_llm_call", _before_model)
    ctx.register_hook("post_llm_call", _after_model)
    ctx.register_hook("on_session_end", _turn_ended)
    ctx.register_platform(
        name="sqs", label="Amazon SQS",
        adapter_factory=lambda config: SqsAdapter(config, ctx.state.data_dir),
        dashboard_description="Send requests to Hermes through an Amazon SQS queue.",
        check_fn=lambda: BOTO3_AVAILABLE, validate_config=_configured, is_connected=_configured,
        required_env=["SQS_QUEUE_URL"], install_hint="pip install boto3",
        env_enablement_fn=_env_enablement,
        allowed_users_env="SQS_ALLOWED_USERS", allow_all_env="SQS_ALLOW_ALL_USERS",
        display_tier="minimal", emoji="📨", platform_hint=PLATFORM_HINT)
