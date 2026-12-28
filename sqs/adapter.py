"""Amazon SQS platform: long-poll one request queue in, one outcome per request out, and messages of the agent's own.

config.yaml ``platforms.sqs.extra`` (each key also as an env var, which wins): ``queue_url`` (required),
``reply_queue_url`` or ``reply_table``, ``reply_ttl_seconds``, ``region``, ``max_concurrency``,
``max_reply_chars``, ``voice_style``, ``outbound_queue_url``. Credentials come only from SQS_ACCESS_KEY_ID and
SQS_SECRET_ACCESS_KEY of the Hermes profile, both required. SQS_ALLOWED_USERS lists queue names.
Identity: whoever may write to the queue may talk to the agent. ``user_id`` and ``chat_id`` are the queue
name and ``thread_id`` is the conversation; the ``sender`` field is an unverified label and grants nothing.

Life of a request: receive -> wait for its conversation -> check expiry -> hand it to Hermes -> claim it in
SQLite right before the first model call -> delete from SQS -> run -> record the outcome in SQLite -> deliver
it. After the claim it never runs again, so a crash can lose a turn but not repeat one; the next start reports
such a request as ``interrupted``. A request that Hermes turned away before the claim goes back to SQS.
A cancel message claims a request that has not begun, so it never will, and sends ``/stop`` to one that has.

The other way round: what Hermes sends to ``sqs:notification`` or ``sqs:alert``, from a chat, a scheduled job or
``hermes send``, goes to the outbound queue. It needs no request and no running gateway.
"""

import asyncio
import contextlib
import json
import logging
import os
import random
import re
import sqlite3
import sys
import threading
import time
import uuid
from types import ModuleType
from typing import Any, Callable, Optional
from weakref import WeakValueDictionary

try:
    import boto3
    from boto3.dynamodb.types import TypeSerializer
    from botocore.config import Config
    from botocore.exceptions import ClientError
    from botocore.loaders import Loader
    from botocore.session import Session as BotocoreSession

    class _OwnSession(BotocoreSession):
        def _register_client_plugins(self, client: Any) -> None:
            """Don't load the modules that BOTOCORE_EXPERIMENTAL__PLUGINS names. They could change the client at will."""

        def get_auth_token(self, **kwargs: Any) -> None:
            """Keep AWS_BEARER_TOKEN_* out of the signers, even when botocore asks for a token by service."""
            return None
    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False

from hermes_sdk import HookContext, Plugin, Services, SetupContext, turn as turn_hooks
from hermes_sdk.hooks import BlockTurn, TurnEnded, TurnInput, TurnReply
from hermes_sdk.platform import (
    ApprovalCard, Authorized, ChatInfo, Dispatch, Inbound, Media, Outbound, Platform, PlatformDashboard,
    PlatformSettings, PlatformTraits, Receipt, ReportFailure, SendPolicy)
from hermes_sdk.surface import PromptSession

from .messages import (
    KINDS, MAX_REPLY_CHARS, Request, cut_at_sentence, outbound_record, parse_request, reply_record, strip_markdown,
    with_attachments)
from .store import RequestStore

logger = logging.getLogger(__name__)

BACKOFF_SECONDS = (1, 2, 5, 10, 30, 60)
DEFAULT_REPLY_TTL_SECONDS = 86_400
DEFAULT_MAX_CONCURRENCY = 4
_TRUTHY = ("1", "true", "yes", "on")
# By the shape of a region's name, so that new regions, dual-stack addresses and AWS's other partitions work too.
_REGION_RE = re.compile(r"https://sqs(?:-fips)?\.([a-z]+(?:-[a-z]+)+-[0-9]+)\.")
_MISSING_REGION = "SQS_REGION is not set, and the queue URL does not name a region"
# Lone surrogates cannot be encoded, and SQS refuses the two noncharacters.
_UNSENDABLE_RE = re.compile("[\ud800-\udfff\ufffe\uffff]")
_AUTH_CODES = frozenset({
    "AccessDenied", "AccessDeniedException", "AuthFailure", "ExpiredToken", "ExpiredTokenException",
    "IncompleteSignature", "InvalidAccessKeyId", "InvalidClientTokenId", "InvalidSignatureException",
    "MissingAuthenticationToken", "OptInRequired", "SignatureDoesNotMatch", "UnrecognizedClientException"})
_MISSING_CODES = frozenset({
    "AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist", "InvalidAddress"})

# Hermes' final replies to a message it never started. After any other reply without a hook call the request may have
# run where our hooks don't, for example in another profile.
NEVER_STARTED = re.compile(
    r"Stopped (before this turn started|waiting for another Hermes process on this session)\. "
    r"Your message was not processed\."
    r"|Hermes is at the active session limit \(\d+/\d+\)\. .*Try again when another session finishes\."
    r"|\S+ Hermes is paused.*\. New work is on hold; run `hermes resume` to pick things back up\.", re.DOTALL)

PLATFORM_HINT = (
    "You are answering a request that arrived through an Amazon SQS queue. Only your final answer is returned, "
    "once, as text without attachments. Nobody can answer a question or approve a command during this turn, and "
    "background work cannot report back here, so wait for it, finish now and say plainly what you could not do.")
OUTBOUND_PROMPT = (
    "You can send the user a message of your own through Amazon SQS. The target `sqs:notification` is for what can "
    "wait: they hear that there is something and fetch it when they like. The target `sqs:alert` is only for what "
    "can't wait, because it may interrupt them. Use one like any other target: run "
    "`{hermes} send --to sqs:notification \"text\"`, or make it the delivery target of a scheduled job. Send plain text, "
    "without attachments, that makes sense on its own later. Send one only when the user or a job asks for it.")
DENY_REASON = "This request came through a queue, so nobody can approve commands."
VOICE_PROMPT = (
    "Your answer will be read aloud. Reply in a few short, plain sentences. Do not use markdown, lists, "
    "tables, links, code or emojis. Write numbers and units the way a person would say them.\n"
    "The person is standing there waiting, and after about six seconds the wait gets awkward, so be quick. If you "
    "know the answer, give it right away. Otherwise take as few steps as you can: make every lookup you need in one "
    "step, side by side. When you don't know an address, a path or a command, don't guess: look in your own config, "
    "notes and skills first, all at once. Never search a whole disk or home folder. Answer as soon as you have "
    "enough, without checking it twice. When they ask for real work, do it properly, however long it takes.")


class _Turn:
    """One request while Hermes has it. Hooks fill it in from worker threads, the transport from the loop."""

    def __init__(self, request: Request, store: RequestStore, message_id: Optional[str] = None):
        self.request = request
        self.message_id = message_id or request.request_id
        self._store = store
        self._loop = asyncio.get_running_loop()
        self._changed = asyncio.Event()
        self._lock = threading.Lock()  # begin() against close()
        self.closed = False
        self.activation: Optional[object] = None  # whose hooks were live at dispatch
        self.working = False  # between processing_started and processing_finished
        self.began = False  # claimed, the model may have been called
        self.stopped = False
        self.cancelled = False  # by a message on the queue
        self.turned_away = False  # a final reply without a claim: a notice, or an answer from where our hooks don't run
        self.never_started = False  # Hermes said so
        self.problem = ""  # why begin() refused: expired, duplicate, store
        self.turn_id: Optional[str] = None
        self.ended: Optional[TurnEnded] = None  # Hermes' own verdict
        self.answer: Optional[str] = None  # the model's final text from reply_ready
        self.final: Optional[str] = None  # what Hermes sent as the final reply
        self.attachments: list[tuple[str, str]] = []  # links and paths Hermes cut out of the final reply

    def signal(self) -> None:
        with contextlib.suppress(RuntimeError):  # the loop is closed
            self._loop.call_soon_threadsafe(self._changed.set)

    async def until(self, check: Callable[[], Any], timeout: Optional[float] = None) -> bool:
        """Wait for ``check()``; False when the time ran out first."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(timeout):
                while not check():
                    self._changed.clear()
                    await self._changed.wait()
        return bool(check())

    def begin(self, turn_id: Optional[str]) -> bool:
        """The last moment before work begins: claim the request, durably. Worker thread."""
        with self._lock:
            if self.closed:
                return False
            if not self.began:
                if self.request.expired():
                    self.problem = "expired"
                else:
                    try:
                        if not self._store.claim(self.request.request_id, self.request.conversation_id):
                            self.problem = "duplicate"
                    except sqlite3.Error as exc:
                        logger.error("Could not claim request %s (%s)", self.request.request_id, type(exc).__name__)
                        self.problem = "store"
            if not self.problem:
                self.began = self.working = True
            self.turn_id, self.ended, self.answer = turn_id, None, None
        self.signal()
        return self.began

    def close(self) -> None:
        """Nothing begins after this."""
        with self._lock:
            self.closed = True


# Hermes can import the hooks again while it keeps or drains the previous adapter. Both need the same turns.
# Bump the version if the shared state or _Turn changes incompatibly.
_SHARED_NAME = "_hermes_sqs_shared_v1"
_shared = vars(sys.modules.setdefault(_SHARED_NAME, ModuleType(_SHARED_NAME)))
# (profile's data folder, queue name, conversation) -> its one open request.
_TURNS: dict[tuple[str, str, str], _Turn] = _shared.setdefault("turns", {})
# (profile's data folder, queue name, request id) -> next Hermes message id, or None if it must not run here.
_RETRIES: dict[tuple[str, str, str], Optional[str]] = _shared.setdefault("retries", {})
_LIVE: dict[str, object] = _shared.setdefault("live", {})
_live_lock = _shared.setdefault("lock", threading.Lock())
# The data folders of the profiles whose turns call our hooks, on any platform. In a profile in proxy mode another
# Hermes does the work, and no hook runs here.
_HOOKS_RUN: set[str] = _shared.setdefault("hooks_run", set())


def _error_code(exc: BaseException) -> str:
    """AWS error code or exception class; the message can hold ARNs and is never logged."""
    if BOTO3_AVAILABLE and isinstance(exc, ClientError):
        return str(exc.response.get("Error", {}).get("Code") or "ClientError")
    return type(exc).__name__


def _needs_fixing(exc: BaseException) -> bool:
    """An error that waiting will not cure, unlike an outage or throttling."""
    return _error_code(exc) in _MISSING_CODES | _AUTH_CODES


def _queue_name(url: str) -> str:
    return url.rstrip("/").rpartition("/")[2]


def _setting(services: Services, settings: PlatformSettings, key: str, default: Any = "") -> Any:
    """``SQS_<KEY>`` from the environment, else ``platforms.sqs.extra.<key>``."""
    value = services.secrets.get(f"SQS_{key.upper()}")
    if value is None or not value.strip():
        value = settings.extra.get(key)
    return default if value is None or value == "" else value


def _number(value: Any, key: str, low: int, high: int) -> int:
    number = int(value)
    if not low <= number <= high:
        raise ValueError(f"{key} must be between {low} and {high}")
    return number


def _keys(services: Services) -> dict[str, str]:
    """The profile's own AWS key, whole or not at all. Without one boto3 would sign in with whatever the host has,
    which can be another profile's AWS account."""
    keys = {name: (services.secrets.get(name) or "").strip() for name in ("SQS_ACCESS_KEY_ID", "SQS_SECRET_ACCESS_KEY")}
    if missing := [name for name, value in keys.items() if not value]:
        raise ValueError(f"Not set in this Hermes profile: {', '.join(missing)}. The host's AWS credentials are not used")
    return {"aws_access_key_id": keys["SQS_ACCESS_KEY_ID"], "aws_secret_access_key": keys["SQS_SECRET_ACCESS_KEY"]}


def _clients(region: str, keys: dict[str, str], *names: str, fips: bool, attempts: int, **config: Any) -> list[Any]:
    """AWS clients that go where the plugin's settings say, with its key, whatever the host is set up for.

    A key alone is not enough. boto3 still reads ~/.aws and the AWS_* variables, and they can send the messages to another
    address (AWS_ENDPOINT_URL), pick another region or name a profile that does not exist here. So the session variables
    keep only their defaults. The exception is AWS_CA_BUNDLE: like a proxy, it is how a machine gets out."""
    lookups = {name: (None, None, *rest) for name, (_, _, *rest) in BotocoreSession.SESSION_VARIABLES.items()
               if name != "ca_bundle"}
    lookups |= {name: (None, None, os.devnull, None) for name in ("config_file", "credentials_file")}
    core = _OwnSession(session_vars=lookups)
    # Without this, ~/.aws/models can replace what botocore knows about a service, its addresses included.
    core.register_component("data_loader", Loader([Loader.BUILTIN_DATA_PATH], include_default_search_paths=False))
    session = boto3.session.Session(botocore_session=core, region_name=region, **keys)
    options = Config(
        ignore_configured_endpoint_urls=True, use_fips_endpoint=fips, connect_timeout=5,
        retries={"mode": "standard", "max_attempts": attempts}, **config)
    return [session.client(name, config=options) for name in names]


def _outbound_url(services: Services, settings: PlatformSettings) -> str:
    return str(_setting(services, settings, "outbound_queue_url")).strip()


class _QueueSettings:
    """What the adapter and standalone sends both need. Hermes disposes services on a plugin reload."""

    def __init__(self, services: Services, settings: PlatformSettings):
        def text(key: str) -> str:
            return str(_setting(services, settings, key)).strip()

        self.request_url = text("queue_url")
        self.reply_url = text("reply_queue_url")
        self.outbound_url = _outbound_url(services, settings)
        self.voice = text("voice_style").lower() in _TRUTHY
        # One FIPS address is enough to use them for everything, also for the table, which has no URL.
        self.fips = any(url.startswith("https://sqs-fips.")
                        for url in (self.request_url, self.reply_url, self.outbound_url))
        region = text("region")

        def region_for(url: str) -> str:
            match = _REGION_RE.match(url)
            return region or (match[1] if match else "")

        self.request_region = region_for(self.request_url)
        self.outbound_region = region_for(self.outbound_url)
        self.keys: Optional[dict[str, str]] = None
        self.error = ""
        try:
            limit = _setting(services, settings, "max_reply_chars", MAX_REPLY_CHARS)
            self.max_reply = _number(limit, "max_reply_chars", 1, MAX_REPLY_CHARS)
        except (TypeError, ValueError) as exc:
            self.error = f"Bad SQS setting: {exc}"
        try:
            self.keys = _keys(services)
        except ValueError as exc:
            self.error = self.error or str(exc)


# -- Messages of the agent's own ----------------------------------------------


def _parse_target(ref: str) -> Optional[tuple[str, Optional[str]]]:
    kind = ref.strip().lower()
    return (kind, None) if kind in KINDS else None


async def _send_outbound(services: Services, message: Outbound, settings: PlatformSettings) -> Receipt:
    """Send without a gateway, for example for ``hermes send``."""
    try:
        queues = _QueueSettings(services, settings)
    except RuntimeError:
        return Receipt(success=False, error="SQS profile is no longer available")
    return await _publish_outbound(message, queues)


async def _publish_outbound(message: Outbound, queues: _QueueSettings) -> Receipt:
    """Put one message on the outbound queue."""
    def refuse(why: str) -> Receipt:
        return Receipt(success=False, permanent=True, error=why)

    url = queues.outbound_url
    if message.chat_id not in KINDS:
        return refuse("SQS has two targets for a new message: sqs:notification and sqs:alert")
    if not url:
        return refuse("SQS_OUTBOUND_QUEUE_URL is not set")
    if url == queues.request_url:  # the agent would answer itself
        return refuse("The outbound queue must not be the request queue")
    if message.payload is not None:
        return refuse("SQS messages have no attachments")
    text = strip_markdown(message.text) if queues.voice else message.text.strip()
    text = _UNSENDABLE_RE.sub("\ufffd", text)
    if not text:
        return refuse("The message is empty")
    if queues.error or not queues.outbound_region:
        return refuse(queues.error or _MISSING_REGION)
    record = outbound_record(message.chat_id, *cut_at_sentence(text, queues.max_reply))
    fifo = {"MessageGroupId": record["kind"], "MessageDeduplicationId": record["id"]}

    def put() -> None:
        sqs, = _clients(queues.outbound_region, queues.keys, "sqs", fips=queues.fips, attempts=3, read_timeout=10)
        sqs.send_message(
            QueueUrl=url, MessageBody=json.dumps(record, ensure_ascii=False),
            MessageAttributes={"kind": {"DataType": "String", "StringValue": record["kind"]}},
            **(fifo if url.endswith(".fifo") else {}))

    try:
        await asyncio.to_thread(put)
    except Exception as exc:
        logger.warning("[sqs] Could not send %s %s (%s)", record["kind"], record["id"], _error_code(exc))
        return Receipt(success=False, error=f"Cannot send to SQS queue {_queue_name(url)}: {_error_code(exc)}")
    logger.info("[sqs] Sent %s %s (%d characters)", record["kind"], record["id"], len(record["text"]))
    return Receipt(success=True, message_id=record["id"])


class SqsTransport:
    """SQS long poll in; SQS message or DynamoDB item out."""

    WAIT_SECONDS = 20  # SQS long-poll maximum
    # Short, because a message can be held by nobody: after a crash, or when a stopped gateway's last long
    # poll still takes one. A message that waits here is kept hidden by a heartbeat.
    VISIBILITY_SECONDS = 30
    HEARTBEAT_SECONDS = 10
    REPLY_RETRY_SECONDS = (0.5, 2)
    # How long Hermes may leave a request alone before it goes back to SQS. After a start Hermes sets messages
    # aside until it has restored its sessions, and runs them then.
    START_SECONDS = 120
    FINISH_SECONDS = 60  # from Hermes' end report to the end of its processing
    SETTLE_SECONDS = 0.5  # Hermes frees a conversation just after it reports the end
    TURNED_AWAY_SECONDS = (5, 10, 20, 40, 60)
    MAX_RECEIVES = 8  # after that a request Hermes keeps turning away is answered with not_run
    CLOSE_SECONDS = 3.5  # the gateway gives disconnect() 5 seconds

    def __init__(self, services: Services, settings: PlatformSettings):
        folder = services.data_dir
        self._legacy_data_dir = services.legacy_data_dir
        self._queues = queues = _QueueSettings(services, settings)
        self._queue_url = queues.request_url
        self._queue = _queue_name(self._queue_url)
        self._scope = (str(folder), self._queue)
        self._reply_queue_url = queues.reply_url
        self._reply_table = str(_setting(services, settings, "reply_table")).strip()
        self._voice = queues.voice
        self._config_error = queues.error

        def number(key: str, default: int, low: int, high: int) -> int:
            return _number(_setting(services, settings, key, default), key, low, high)

        try:
            self._ttl = number("reply_ttl_seconds", DEFAULT_REPLY_TTL_SECONDS, 60, 365 * 86_400)
            self._slots = number("max_concurrency", DEFAULT_MAX_CONCURRENCY, 1, 50)
        except (TypeError, ValueError) as exc:
            self._config_error = f"Bad SQS setting: {exc}"
        if not self._queue:
            self._config_error = "SQS_QUEUE_URL is not set"
        elif self._reply_queue_url and self._reply_table:
            self._config_error = "Set SQS_REPLY_QUEUE_URL or SQS_REPLY_TABLE, not both"
        elif self._reply_queue_url == self._queue_url:
            self._config_error = "The reply queue must not be the request queue"
        elif queues.outbound_url and queues.outbound_url in (self._queue_url, self._reply_queue_url):
            self._config_error = "The outbound queue must be a queue of its own"
        elif not self._config_error and not queues.request_region:
            self._config_error = _MISSING_REGION
        # In proxy mode another Hermes runs the turns, without our hooks to tell an answer from a failure.
        if not self._config_error and (services.secrets.get("GATEWAY_PROXY_URL") or "").strip():
            self._config_error = "SQS does not work in gateway proxy mode"
        self._store = RequestStore(folder)
        self._sqs = self._dynamodb = None
        self._dispatch: Optional[Dispatch] = None
        self._report_failure: Optional[ReportFailure] = None
        self._poll_task: Optional[asyncio.Task] = None
        self._handlers: set[asyncio.Task] = set()
        self._denials: set[asyncio.Task] = set()
        self._locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._sending: set[str] = set()
        self._outbox_failures, self._outbox_retry_at = 0, 0.0
        self._paused_until = 0.0
        self._closing = threading.Event()

    # -- Connection lifecycle -----------------------------------------------

    async def connect(self, dispatch: Dispatch, *, report_failure: ReportFailure, is_reconnect: bool,
                      authorized: Authorized) -> bool:
        self._dispatch, self._report_failure = dispatch, report_failure
        if self._config_error:
            return await self._refuse(self._config_error, retryable=False)
        # Checked here so that a missing allowlist entry leaves the messages in the queue.
        if not await authorized(self._queue, "dm", self._queue):
            return await self._refuse(f"Queue {self._queue!r} is not in SQS_ALLOWED_USERS", retryable=False)
        try:
            self._sqs, self._dynamodb = await self._call(self._make_clients)
            await self._call(self._sqs.get_queue_attributes, QueueUrl=self._queue_url, AttributeNames=["QueueArn"])
            await asyncio.to_thread(self._store.open, self._legacy_data_dir)
            await self._report_interrupted()
        except Exception as exc:
            what = "Cannot open the request store" if isinstance(exc, (sqlite3.Error, OSError)) else (
                f"Cannot use SQS queue {self._queue}")
            return await self._refuse(f"{what}: {_error_code(exc)}", retryable=True)
        self._closing.clear()
        self._poll_task = asyncio.create_task(self._poll_loop())
        logger.info("[sqs] Polling queue %s, replies go to %s", self._queue,
                    f"queue {_queue_name(self._reply_queue_url)}" if self._reply_queue_url
                    else f"table {self._reply_table}" if self._reply_table else "nobody (one-way)")
        return True

    async def _refuse(self, message: str, *, retryable: bool) -> bool:
        logger.error("[sqs] %s", message)
        await self._report_failure(message, retryable=retryable)
        return False

    def _make_clients(self) -> tuple[Any, Any]:
        names = ("sqs", "dynamodb") if self._reply_table else ("sqs",)
        sqs, *dynamodb = _clients(
            self._queues.request_region, self._queues.keys, *names, fips=self._queues.fips, attempts=2,
            read_timeout=self.WAIT_SECONDS + 10, max_pool_connections=self._slots + 10)
        return sqs, dynamodb[0] if dynamodb else None

    async def disconnect(self) -> None:
        self._closing.set()
        if self._poll_task is not None and self._poll_task is not asyncio.current_task():
            self._poll_task.cancel()
        self._poll_task = None
        for turn in self._open_turns():
            turn.stopped = True
            turn.signal()
        if self._handlers:
            _, late = await asyncio.wait(self._handlers, timeout=self.CLOSE_SECONDS)
            for task in late:  # its outcome is in the store or is reported at the next start
                task.cancel()

    def _open_turns(self) -> list[_Turn]:
        return [turn for key, turn in list(_TURNS.items()) if key[:2] == self._scope]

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
            VisibilityTimeout=self.VISIBILITY_SECONDS, AttributeNames=["ApproximateReceiveCount"]).get("Messages", [])
        if not self._closing.is_set():
            return messages
        for message in messages:  # nobody waits for this poll any more: hand them back
            with contextlib.suppress(Exception):
                self._sqs.change_message_visibility(
                    QueueUrl=self._queue_url, ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0)
        return []

    async def _poll_loop(self) -> None:
        failures = 0
        while True:
            await self._flush_outbox()
            free = self._slots - len(self._handlers)
            if free <= 0 or time.monotonic() < self._paused_until:
                if free <= 0:
                    await asyncio.wait(self._handlers, timeout=1, return_when=asyncio.FIRST_COMPLETED)
                else:
                    await asyncio.sleep(1)
                continue
            try:
                messages = await self._call(self._receive, count=min(free, 10))
            except Exception as exc:
                # Not while requests are open: the reconnect replaces this transport, and their replies with it.
                if _needs_fixing(exc) and not self._handlers:
                    await self._refuse(f"Cannot use SQS queue {self._queue}: {_error_code(exc)}", retryable=True)
                    return
                delay = BACKOFF_SECONDS[min(failures, len(BACKOFF_SECONDS) - 1)] * random.uniform(0.8, 1.2)
                failures += 1
                logger.warning("[sqs] Receive failed (%s), attempt %d; next in %.0fs",
                               _error_code(exc), failures, delay)
                await asyncio.sleep(delay)
                continue
            if failures:
                logger.info("[sqs] Receiving again after %d failed attempts", failures)
                failures = 0
            for message in messages:
                task = asyncio.create_task(self._handle(message))
                self._handlers.add(task)
                task.add_done_callback(self._handlers.discard)

    async def _handle(self, message: dict[str, Any]) -> None:
        """Take one SQS message to its outcome, or give it back."""
        receipt = message["ReceiptHandle"]
        request = parse_request(message["Body"], message["MessageId"], self._queue)
        receives = int(message.get("Attributes", {}).get("ApproximateReceiveCount", 1))
        heartbeat = asyncio.create_task(self._keep_invisible(receipt))
        try:
            if request.cancel and not request.problem:  # it can't wait for the conversation it wants to stop
                await self._cancel(receipt, request)
                return
            # One request at a time per conversation. Hermes would merge a second message into the running
            # turn or interrupt it, and then two requests would share one answer.
            lock = self._locks.setdefault(request.conversation_id, asyncio.Lock())
            async with lock:
                folder = self._scope[0]
                if folder not in _LIVE and not request.problem and not request.expired():
                    await self._wait_for_hooks()
                known = await asyncio.to_thread(self._store.known, request.request_id)
                message_id = _RETRIES.get((*self._scope, request.request_id), request.request_id)
                if self._closing.is_set():
                    await self._visibility(receipt, 0)
                elif known:
                    await self._drop_duplicate(receipt, request)
                elif message_id is None:
                    await self._answer_unrun(receipt, request, "interrupted")
                elif request.problem or request.expired():
                    if request.problem:
                        logger.warning("[sqs] Malformed request %s (%d characters): %s",
                                       request.request_id, len(message["Body"]), request.problem)
                    await self._answer_unrun(receipt, request, "malformed" if request.problem else "expired")
                elif (activation := _LIVE.get(folder)) is None:
                    heartbeat.cancel()
                    await self._retry(receipt, request, receives)
                else:
                    turn = _Turn(request, self._store, message_id)
                    turn.activation = activation
                    await self._run(receipt, turn, receives, heartbeat)
        except Exception as exc:  # before the claim SQS redelivers it; after it the next start reports it
            logger.error("[sqs] Request %s failed in the adapter (%s)", request.request_id,
                         type(exc).__name__, exc_info=logger.isEnabledFor(logging.DEBUG))
        finally:
            heartbeat.cancel()

    async def _cancel(self, receipt: str, request: Request) -> None:
        """Stop another request. Its outcome is ``cancelled``, unless it was over before."""
        target = Request(request.cancel, request.conversation_id)
        turn = next((one for one in self._open_turns() if one.request.request_id == target.request_id), None)
        if turn is not None:
            target = turn.request
        if await asyncio.to_thread(self._store.claim, target.request_id, target.conversation_id):
            # It has not begun, and now it never will: whoever holds or receives it finds the claim.
            await self._finish(self._record(target, error="cancelled"))
        elif turn is not None and turn.working:
            logger.info("[sqs] Stopping request %s", target.request_id)
            turn.cancelled = True
            await self._command(target.conversation_id, "/stop")
        else:
            logger.info("[sqs] Nothing to cancel: request %s is over", target.request_id)
        await self._delete(receipt, request.request_id)

    async def _drop_duplicate(self, receipt: str, request: Request) -> None:
        _RETRIES.pop((*self._scope, request.request_id), None)
        logger.warning("[sqs] Dropped a duplicate of request %s", request.request_id)
        await self._delete(receipt, request.request_id)

    async def _answer_unrun(self, receipt: str, request: Request, error: str) -> None:
        """Claim and answer a request without a start hook, so it gets only one outcome."""
        if not await asyncio.to_thread(self._store.claim, request.request_id, request.conversation_id):
            await self._drop_duplicate(receipt, request)
            return
        await self._delete(receipt, request.request_id)
        await self._finish(self._record(request, error=error))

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
            logger.warning("[sqs] Could not set a message's visibility (%s)", _error_code(exc))

    async def _delete(self, receipt: str, request_id: str) -> None:
        try:
            await self._call(self._sqs.delete_message, QueueUrl=self._queue_url, ReceiptHandle=receipt)
        except Exception as exc:  # SQS delivers it again and the claim drops it
            logger.warning("[sqs] Could not delete the message of request %s (%s)",
                           request_id, _error_code(exc))

    # -- Running ------------------------------------------------------------

    async def _wait_for_hooks(self) -> None:
        """A failed reload can leave us connected without hooks. Recheck the request after the wait."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(self.START_SECONDS):
                while self._scope[0] not in _LIVE and not self._closing.is_set():
                    await asyncio.sleep(0.1)

    async def _run(self, receipt: str, turn: _Turn, receives: int, heartbeat: asyncio.Task) -> None:
        request = turn.request
        key = (*self._scope, request.conversation_id)
        _TURNS[key] = turn
        try:
            if not await self._start(turn):
                # A turn Hermes was told to block, or a notice it sent, is still on its way out.
                await turn.until(lambda: turn.began or turn.stopped or not turn.working, self.FINISH_SECONDS)
                turn.close()  # either it has begun by now or it never will
            heartbeat.cancel()
            if turn.began:
                await self._delete(receipt, request.request_id)
                await self._finished(turn)
        finally:
            turn.close()
            _TURNS.pop(key, None)
            # Hermes may still hold a dispatched message. Only a fresh process can safely take it again.
            if not turn.began and turn.activation is not None and (turn.stopped or self._closing.is_set()):
                _RETRIES[*self._scope, request.request_id] = None
        if turn.began:
            text, error = self._outcome(turn)
            text, truncated = cut_at_sentence(text, self._queues.max_reply)
            await self._finish(self._record(request, text=text, truncated=truncated, error=error))
        elif turn.problem == "duplicate":
            await self._drop_duplicate(receipt, request)
        elif not turn.problem and turn.activation is not None and turn.activation is not _LIVE.get(key[0]):
            # Between activations Hermes could have run the request without calling our start hook.
            await self._answer_unrun(receipt, request, "interrupted")
        elif turn.problem == "expired" or request.expired():
            await self._answer_unrun(receipt, request, "expired")
        elif turn.stopped or self._closing.is_set():
            await self._visibility(receipt, 0)
            return
        # An answer without a single hook call is what a proxied turn looks like. Then it did run, elsewhere.
        elif turn.turned_away and key[0] not in _HOOKS_RUN:
            await self._answer_unrun(receipt, request, "not_run")
        else:
            # Hermes ignores a message id it has seen. That is good if the request may have run or may still start.
            # Only when it certainly didn't, the next attempt gets a new one.
            if turn.never_started or turn.problem == "store":
                _RETRIES[*self._scope, request.request_id] = f"{request.request_id}:{uuid.uuid4().hex}"
            await self._retry(receipt, request, receives)
        await asyncio.sleep(self.SETTLE_SECONDS)

    async def _retry(self, receipt: str, request: Request, receives: int) -> None:
        if receives >= self.MAX_RECEIVES:
            await self._answer_unrun(receipt, request, "not_run")
        else:
            delay = self.TURNED_AWAY_SECONDS[min(receives, len(self.TURNED_AWAY_SECONDS)) - 1]
            logger.warning("[sqs] Hermes did not take request %s; it goes back to the queue for %d s",
                           request.request_id, delay)
            self._paused_until = time.monotonic() + delay
            await self._visibility(receipt, delay)

    async def _start(self, turn: _Turn) -> bool:
        """Hand the request to Hermes. True once its turn began."""
        request = turn.request
        prompts = []
        if request.sender:
            prompts.append(f"The queue message names its sender as {request.sender}. This is not verified.")
        if self._voice:
            prompts.append(VOICE_PROMPT)
        logger.info("[sqs] Request %s received (conversation %s, sender %s, %d characters)", request.request_id,
                    request.conversation_id, request.sender or "-", len(request.text))
        try:
            await self._dispatch(Inbound(
                chat_id=self._queue, chat_name=self._queue, chat_type="dm", user_id=self._queue,
                thread_id=request.conversation_id, message_id=turn.message_id, text=request.text,
                channel_prompt="\n\n".join(prompts) or None,
                allow_gateway_control=False))  # "/new" or "yes" in a request is text, not a command or an approval
        except Exception as exc:
            logger.error("[sqs] Hermes did not take request %s (%s)", request.request_id, type(exc).__name__,
                         exc_info=logger.isEnabledFor(logging.DEBUG))
            if not turn.working and not turn.turned_away:
                turn.activation = None
            return turn.began

        def decided() -> bool:
            return bool(turn.began or turn.problem or turn.stopped or turn.turned_away)

        while not decided():
            working = turn.working  # Hermes may compress a long conversation first: no limit on that
            if not await turn.until(lambda: decided() or turn.working != working,
                                    None if working else self.START_SECONDS):
                break
        return turn.began

    async def _finished(self, turn: _Turn) -> None:
        """Wait until Hermes is done with a turn that began."""
        def over() -> bool:
            return turn.stopped or not turn.working

        while not over():
            if turn.ended is None:
                await turn.until(lambda: over() or turn.ended is not None)
            elif not await turn.until(lambda: over() or turn.ended is None, self.FINISH_SECONDS):
                return

    def _outcome(self, turn: _Turn) -> tuple[str, str]:
        """``(answer, error code)``. Hermes also sends failure notices as final replies, so a sent reply
        proves nothing; the turn's own end report decides."""
        if turn.stopped or turn.ended is None or turn.ended.interrupted:
            return "", "cancelled" if turn.cancelled else "interrupted"
        if turn.ended.failed:
            return "", "agent_failed"
        final, answer = (turn.final or "").strip(), (turn.answer or "").strip()
        # Without reply_ready the final reply could be just reasoning or a footer. With early_return it is the answer:
        # runtimes such as the Codex app server never call reply_ready.
        if turn.answer is None and turn.ended.turn_exit_reason != "early_return":
            return "", "interrupted" if final or turn.attachments else "empty_reply"
        if turn.answer is not None and not answer:
            return "", "empty_reply"
        if turn.attachments:
            text = with_attachments(answer, final, turn.attachments)
        else:  # Hermes may put reasoning or a footer around the answer when the user turned those on
            text = answer if answer and answer in final else final
        text = _UNSENDABLE_RE.sub("\ufffd", strip_markdown(text) if self._voice else text)
        return (text, "") if text else ("", "empty_reply")

    def _record(self, request: Request, *, text: str = "", truncated: bool = False, error: str = "") -> dict[str, Any]:
        logger.info("[sqs] Request %s: %s", request.request_id, error or "ok")
        return reply_record(request.request_id, request.conversation_id, text=text, truncated=truncated, error=error)

    async def send(self, message: Outbound) -> Receipt:
        """Keep the final answer of an open request; refuse everything else. Interim text must be refused,
        not swallowed: Hermes skips the final reply when it believes the same text was already delivered."""
        if message.chat_id != self._queue and message.chat_id in KINDS:  # from a scheduled job
            if self._closing.is_set():
                return Receipt(success=False, error="SQS is disconnecting")
            return await _publish_outbound(message, self._queues)
        turn = _TURNS.get((*self._scope, message.thread_id or "")) if message.chat_id == self._queue else None
        if turn is not None and isinstance(message.payload, ApprovalCard):
            task = asyncio.create_task(self._deny(turn.request.conversation_id))
            self._denials.add(task)
            task.add_done_callback(self._denials.discard)
            return Receipt(success=True)
        if turn is not None and turn.began and isinstance(message.payload, Media) and message.payload.kind != "voice":
            # Hermes cuts image links and paths of existing files out of the text to send them as attachments.
            # There are none here, so they go back into the answer.
            turn.attachments.append((message.payload.source, message.text or ""))
            return Receipt(success=True, message_id=turn.message_id)
        if (turn is not None and message.payload is None and not message.interim
                and message.reply_to == turn.message_id and (message.metadata or {}).get("notify")):
            if turn.began:
                if turn.final is None:
                    turn.final = message.text or ""
                return Receipt(success=True, message_id=turn.message_id)
            turn.turned_away = True
            # With the name of a profile on it, it may be a model's answer from there that only reads like a notice.
            turn.never_started = not (message.metadata or {}).get("hermes_profile") and bool(
                NEVER_STARTED.fullmatch((message.text or "").strip()))
            turn.signal()
        logger.debug("[sqs] Not delivering a non-final message (%d characters)", len(message.text or ""))
        return Receipt(success=False, permanent=True, error="SQS delivers only the final answer to an open request")

    async def _deny(self, conversation: str) -> None:
        """Nobody can approve a command, so refuse it now instead of after the approval timeout."""
        try:
            await self._command(conversation, f"/deny {DENY_REASON}")
        except Exception as exc:
            logger.warning("[sqs] Could not refuse a command approval (%s); it waits for its timeout",
                           type(exc).__name__)

    async def _command(self, conversation: str, text: str) -> None:
        """One of the plugin's own Hermes commands. What a message says is never one."""
        await self._dispatch(Inbound(
            chat_id=self._queue, chat_name=self._queue, chat_type="dm", user_id=self._queue,
            thread_id=conversation, text=text, kind="command"))

    async def processing_started(self, chat_id: str, message_id: Optional[str]) -> None:
        for turn in self._open_turns():
            if turn.message_id == message_id:
                turn.working = True
                turn.signal()

    async def processing_finished(self, chat_id: str, message_id: Optional[str], outcome: str) -> None:
        for turn in self._open_turns():
            if turn.message_id == message_id:
                turn.working = False
                turn.stopped = turn.stopped or outcome == "cancelled"
                if not turn.began and turn.activation is not _LIVE.get(self._scope[0]):
                    turn.turned_away = True
                turn.signal()
                if outcome == "cancelled" and turn.began and not turn.cancelled and turn.ended is None:
                    # Hermes cancelled delivery. Stop the worker too, or it can take the next request as a follow-up.
                    try:
                        await self._command(turn.request.conversation_id, "/stop")
                    except Exception as exc:
                        logger.warning("[sqs] Could not stop request %s (%s)", turn.request.request_id,
                                       type(exc).__name__)

    async def get_chat_info(self, chat_id: str) -> ChatInfo:
        return ChatInfo(name=chat_id, kind="dm")

    # -- Replying -----------------------------------------------------------

    async def _finish(self, record: dict[str, Any]) -> None:
        """Record the outcome, then deliver it. What fails here stays in the store for _flush_outbox."""
        request_id = record["request_id"]
        _RETRIES.pop((*self._scope, request_id), None)
        replies = bool(self._reply_queue_url or self._reply_table)
        self._sending.add(request_id)
        try:
            try:
                await asyncio.to_thread(self._store.finish, request_id, record if replies else None)
            except sqlite3.Error as exc:
                logger.error("[sqs] Could not store the outcome of request %s (%s)",
                             request_id, type(exc).__name__)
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
            logger.warning("[sqs] Could not deliver the reply to request %s (%s); it is kept and retried",
                           request_id, _error_code(exc))
            return False
        try:
            await asyncio.to_thread(self._store.sent, request_id)
        except sqlite3.Error as exc:
            logger.warning("[sqs] Reply to request %s may be sent twice (%s)", request_id, type(exc).__name__)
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
                logger.info("[sqs] Request %s already has a reply item", request_id)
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
            logger.warning("[sqs] Could not read undelivered replies (%s)", type(exc).__name__)

    async def _report_interrupted(self) -> None:
        """Requests an earlier process started and never finished get an ``interrupted`` outcome."""
        replies = bool(self._reply_queue_url or self._reply_table)
        for request_id, conversation_id in await asyncio.to_thread(self._store.running):
            logger.warning("[sqs] Request %s was interrupted by a restart", request_id)
            record = reply_record(request_id, conversation_id, error="interrupted")
            await asyncio.to_thread(self._store.finish, request_id, record if replies else None)


# -- Plugin -------------------------------------------------------------------

plugin = Plugin()


@plugin.setup
def _setup(ctx: SetupContext) -> None:
    folder = str(ctx.services.data_dir)
    token = object()

    def cleanup() -> None:
        with _live_lock:
            if _LIVE.get(folder) is token:
                del _LIVE[folder]

    with _live_lock:
        _LIVE[folder] = token
    ctx.on_cleanup(cleanup)


def _hook_turn(ctx: HookContext) -> Optional[_Turn]:
    """The request the calling hook's agent is working on."""
    try:
        origin, folder = ctx.session.origin, str(ctx.services.data_dir)
    except RuntimeError:  # no session bound, or this hook's activation has been disposed
        return None
    return _TURNS.get((folder, origin.chat_id, origin.thread_id)) if origin is not None else None


@plugin.on(turn_hooks.before_start)
def _before_model(ctx: HookContext, event: TurnInput) -> Optional[BlockTurn]:
    """The last moment before work begins. Also stops any SQS turn without an open request, such as one
    Hermes tries to continue after its outcome was reported."""
    with contextlib.suppress(RuntimeError):  # this hook's activation has been disposed
        _HOOKS_RUN.add(str(ctx.services.data_dir))
    if event.platform != "sqs":  # a subagent's platform is "subagent"
        return None
    turn = _hook_turn(ctx)
    if turn is not None and turn.begin(event.turn_id):
        return None
    return BlockTurn("This request is no longer open.")


@plugin.on(turn_hooks.reply_ready)
def _after_model(ctx: HookContext, event: TurnReply) -> None:
    if event.platform == "sqs" and (turn := _hook_turn(ctx)) is not None and turn.turn_id == event.turn_id:
        turn.answer = event.assistant_response


@plugin.on(turn_hooks.end)
def _turn_ended(ctx: HookContext, event: TurnEnded) -> None:
    # An interrupted exit may come without a turn id.
    if (event.platform == "sqs" and (turn := _hook_turn(ctx)) is not None and turn.began
            and event.turn_id in (None, turn.turn_id)):
        turn.ended = event
        turn.signal()


def _outbound_prompt(_session: PromptSession, services: Services) -> str:
    try:
        settings = services.settings.platform("sqs")
        return OUTBOUND_PROMPT.format(hermes=services.cli_prefix) if _outbound_url(services, settings) else ""
    except (RuntimeError, ValueError):
        return ""


plugin.system_prompt_section("sqs-outbound", _outbound_prompt)


def _available() -> bool:
    return BOTO3_AVAILABLE


def _queue_url(services: Services, settings: PlatformSettings) -> Optional[str]:
    return str(_setting(services, settings, "queue_url")).strip() or None


def _configured(services: Services, settings: PlatformSettings) -> bool:
    return _queue_url(services, settings) is not None


def _seed(services: Services) -> dict[str, object]:
    url = (services.secrets.get("SQS_QUEUE_URL") or "").strip()
    return {"queue_url": url} if url else {}


plugin.platform(Platform(
    name="sqs", label="Amazon SQS", available=_available, create=SqsTransport, configured=_configured, seed=_seed,
    credential=_queue_url,  # two profiles never read the same queue
    standalone_send=_send_outbound, parse_target=_parse_target,
    send_policy=SendPolicy(all_sends=True, max_length=MAX_REPLY_CHARS),
    cards=True,  # only to answer approval prompts at once; see SqsTransport.send
    allowed_users_env="SQS_ALLOWED_USERS", allow_all_env="SQS_ALLOW_ALL_USERS",
    required_env=("SQS_QUEUE_URL", "SQS_ACCESS_KEY_ID", "SQS_SECRET_ACCESS_KEY"), install_hint="pip install boto3",
    dashboard=PlatformDashboard(description="Send requests to Hermes through an Amazon SQS queue."),
    traits=PlatformTraits(supports_message_editing=False, splits_long_messages=True, display_tier="minimal",
                          platform_hint=PLATFORM_HINT, emoji="\U0001f4e8")))
