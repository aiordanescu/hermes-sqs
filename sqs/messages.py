"""The message contract: request bodies in, reply records and the agent's own messages out. No Hermes or AWS imports."""

import json
import re
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

MAX_TEXT_CHARS = 32_000
# Keeps a reply under both the 256 KiB SQS and the 400 KB DynamoDB item limits at 4 bytes a character.
MAX_REPLY_CHARS = 60_000

FIELDS = frozenset({"text", "request_id", "conversation_id", "sender", "expires_at", "cancel"})
_ID_RE = re.compile(r"[A-Za-z0-9._@=+-]{1,128}")
_SENDER_RE = re.compile(r"[A-Za-z0-9._@=+:/-]{1,128}")
_SENTENCE_END_RE = re.compile(r"""[.!?…]["'”’)\]]*(?=\s|$)|[。！？]|\n""")

# What the agent sends on its own. The kind is only a label; what each one does is up to whoever reads the queue.
KINDS = ("notification", "alert")

# Fixed texts: a reply never carries exception text, which could hold paths, ARNs or message content.
ERRORS = {
    "malformed": "The request was not valid.",
    "expired": "The request expired before work on it began.",
    "agent_failed": "The agent could not complete the request.",
    "empty_reply": "The agent finished without an answer.",
    "interrupted": "The agent was stopped before it finished. Some of the work may have been done.",
    "cancelled": "The request was cancelled. Some of the work may have been done.",
    "not_run": "The gateway did not run the request.",
}


@dataclass
class Request:
    request_id: str
    conversation_id: str
    text: str = ""
    sender: str = ""
    expires_at: Optional[float] = None
    cancel: str = ""  # the request_id to stop; such a message has no text and gets no outcome of its own
    problem: str = ""  # why the message is malformed; never quotes the message

    def expired(self) -> bool:
        return self.expires_at is not None and time.time() >= self.expires_at


def _expiry(value: Any) -> float:
    """Epoch seconds, or ISO 8601 with a UTC offset. ValueError otherwise."""
    if isinstance(value, str):
        moment = datetime.fromisoformat(value)
        if moment.tzinfo is None:
            raise ValueError("no UTC offset")
        return moment.timestamp()
    # Milliseconds would read as a date thousands of years away, so the request would never expire.
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value < 1e11:
        raise ValueError("not epoch seconds")
    return float(value)


def parse_request(body: str, message_id: str, default_conversation: str) -> Request:
    """Read one SQS body. A bad message comes back with ``problem`` set, under its own request_id when
    that is usable and under the SQS MessageId when it is not."""
    request = Request(message_id, default_conversation)

    def bad(problem: str) -> Request:
        request.problem = problem
        return request

    if not body.lstrip().startswith("{"):
        request.text = body.strip()
    else:
        try:
            data = json.loads(body)
        except (ValueError, RecursionError):
            return bad("body starts with { but is not valid JSON")
        for name in ("request_id", "conversation_id"):
            value = data.get(name)
            if value is None:
                continue
            if not isinstance(value, str) or not _ID_RE.fullmatch(value):
                return bad(f"{name} is not 1-128 characters of A-Z a-z 0-9 . _ @ = + -")
            setattr(request, name, value)
        # A misspelled expires_at must not turn into a request that never expires.
        if set(data) - FIELDS:
            return bad("unknown field")
        if data.get("expires_at") is not None:
            try:
                request.expires_at = _expiry(data["expires_at"])
            except (ValueError, OverflowError):
                return bad("expires_at is not epoch seconds or ISO 8601 with a UTC offset")
        sender = data.get("sender")
        if sender is not None:
            if not isinstance(sender, str) or not _SENDER_RE.fullmatch(sender):
                return bad("sender is not 1-128 characters of A-Z a-z 0-9 . _ @ = + : / -")
            request.sender = sender
        cancel = data.get("cancel")
        if cancel is not None:
            if not isinstance(cancel, str) or not _ID_RE.fullmatch(cancel):
                return bad("cancel is not a request_id")
            if data.get("text") is not None:
                return bad("a message can have text or cancel, not both")
            request.cancel = cancel
            return request
        if not isinstance(data.get("text"), str):
            return bad("text is missing or not a string")
        request.text = data["text"].strip()
    if not request.text:
        return bad("text is empty")
    if len(request.text) > MAX_TEXT_CHARS:
        return bad(f"text is longer than {MAX_TEXT_CHARS} characters")
    return request


def reply_record(request_id: str, conversation_id: str, *, text: str = "", truncated: bool = False,
                 error: str = "") -> dict[str, Any]:
    """The one outcome of a request. ``error`` is a key of ERRORS; ``expired`` has its own status."""
    return {
        "request_id": request_id,
        "conversation_id": conversation_id,
        "status": "ok" if not error else "expired" if error == "expired" else "error",
        "text": text,
        "truncated": truncated,
        "error": {"code": error, "message": ERRORS[error]} if error else None,
        "completed_at": int(time.time()),
    }


def outbound_record(kind: str, text: str, truncated: bool = False) -> dict[str, Any]:
    """A message nobody asked for on the queue: a ``notification`` can wait, an ``alert`` can't."""
    return {"id": uuid.uuid4().hex, "kind": kind, "text": text, "truncated": truncated, "created_at": int(time.time())}


def cut_at_sentence(text: str, limit: int) -> tuple[str, bool]:
    """``(text, was it cut)``: at most ``limit`` characters, ending at a sentence, else a word."""
    if len(text) <= limit:
        return text, False
    ends = [m.end() for m in _SENTENCE_END_RE.finditer(text[:limit + 1]) if m.end() <= limit]
    cut = text[:ends[-1]].rstrip() if ends else ""
    if not cut:
        cut = text[:limit + 1].rpartition(" ")[0].rstrip() or text[:limit]
    return cut, True


_STRIP_RULES = tuple((re.compile(pattern, flags), replacement) for pattern, replacement, flags in (
    (r"^[ \t]*```[^\n]*\n?", "", re.M),
    (r"`([^`\n]+)`", r"\1", 0),
    (r"!?\[([^\]\n]*)\]\([^)\s]+(?:\s+\"[^\"]*\")?\)", r"\1", 0),  # the label stays, the address goes
    (r"^[ \t]*#{1,6}[ \t]+", "", re.M),
    (r"(\*\*\*|\*\*|\*)(?=\S)(.+?)(?<=\S)\1", r"\2", re.S),
    (r"(?<!\w)(___|__|_)(?=\S)(.+?)(?<=\S)\1(?!\w)", r"\2", re.S),
    (r"\n{3,}", "\n\n", 0)))


def strip_markdown(text: str) -> str:
    """Plain text for a voice: no emphasis, headings, code marks or link addresses."""
    for pattern, replacement in _STRIP_RULES:
        text = pattern.sub(replacement, text)
    return text.strip()


def with_attachments(answer: str, final: str, attachments: list[tuple[str, str]]) -> str:
    """The answer with the links and paths, ``(source, caption)``, that Hermes cut out of ``final`` to send as
    attachments. That is the model's own ``answer``, unless Hermes changed more than that, such as a secret; then they
    follow ``final``. The label of an image isn't in ``final``, only in its caption."""
    def squash(text: str) -> str:
        return "".join(text.split())

    left, labels = answer, []
    for source, _ in attachments:
        name = re.escape(source)
        labels += re.findall(rf"!\[([^\]]*)\]\({name}\)", answer)
        left = re.sub(rf"!?\[[^\]\n]*\]\({name}\)|<img\b[^>]*{name}[^>]*>|(?:MEDIA:\s*)?[`\"']?{name}[`\"']?", "", left)
    same = bool(answer) and squash(left) == squash(final)
    if same and all(any(squash(label) in squash(caption) for _, caption in attachments) for label in labels):
        return re.sub(r"MEDIA:\s*(?=\S)", "", answer)
    # Without the model's own answer, the captions are all that is left of the labels.
    missing = [f"{caption} {source}".strip() if same else source for source, caption in attachments if source not in final]
    return "\n".join([final, *dict.fromkeys(missing)]).strip()
