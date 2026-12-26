"""Alexa skill Lambda: puts what was said on the request queue and speaks the answer from the reply table.

Alexa waits about 8 seconds. An answer that takes longer stays in the table, and "what did you find", a new
question or opening the skill again reads it out. The list of open questions is kept in the same table under
``pending:<user>``, the current conversation under ``talk:<user>``; a request_id can't hold a colon, so they never clash.
Messages the agent sent on its own wait under ``inbox:all``, where notify.py puts them. Opening the skill reads them out.

Environment: SKILL_ID (several with commas), QUEUE_URL, REPLY_TABLE, ASSISTANT_NAME, CONVERSATION (optional).
What people say is never logged.
Session handling follows hermes-for-alexa (MIT, see LICENSE).
"""

import hashlib
import html
import json
import logging
import os
import re
import time
import uuid

import boto3
from botocore.config import Config

logger = logging.getLogger("hermes_alexa")
logger.setLevel(logging.INFO)

WAIT_SECONDS = 6.5  # Alexa gives up after 8, and a cold start and the way back need some of that
SPARE_SECONDS = 1.5  # kept back from the Lambda's own time limit
POLL_SECONDS = 0.2
EXPIRE_SECONDS = 300  # a request nobody picked up by then is never run
REMEMBER_SECONDS = 3600  # how long an unread answer can be asked for
MAX_PENDING = 5
INBOX = "inbox:all"
MAX_INBOX_SPEECH = 5000  # what is longer comes in parts
MAX_TOLD = 2000  # how much of a message goes along with the next question
FRESH_SECONDS = 600  # a question after this much silence starts a new conversation, so the old one is no baggage
MAX_SPEECH = 7500  # Alexa's limit is 8000 with the tags

# Alexa passes free speech on only after a fixed first word, and leaves that word out. One intent per first
# word lets the Lambda put it back. deploy.py builds the interaction model from this table.
_LEADS = (
    "what", "what's", "who", "who's", "when", "when's", "where", "where's", "which", "why", "how", "how's", "is",
    "are", "was", "were", "am", "do", "does", "did", "don't", "can", "could", "would", "will", "should", "has",
    "have", "had", "if", "tell", "tell me", "give", "give me", "show", "show me", "find", "find out", "look",
    "look up", "search", "check", "read", "explain", "compare", "summarize", "translate", "calculate", "convert",
    "turn", "set", "play", "pause", "put", "make", "create", "add", "remove", "delete", "change", "update", "move",
    "send", "write", "email", "text", "message", "call", "remind", "remind me", "schedule", "book", "order", "buy",
    "start", "restart", "run", "open", "close", "cancel", "stop", "drop", "kill", "lock", "unlock", "wake", "clean",
    "save", "remember", "forget", "note", "let", "let's", "let me", "get", "get me", "go", "keep", "try", "use",
    "help", "help me", "please", "i", "i'm", "i'd", "i've", "i'll", "it", "it's", "he", "she", "they", "we", "you",
    "that", "that's", "this", "there", "there's", "the", "a", "an", "my", "your", "any", "some", "all", "no", "yes",
    "okay", "and", "also", "but", "or", "so", "because", "not", "actually", "maybe", "then", "about", "for", "in",
    "on", "at", "to", "from", "with", "thanks")
LEAD_INTENTS = {"Say_" + "_".join(w.replace("'", "").capitalize() for w in lead.split()): lead for lead in _LEADS}
PLAIN_INTENT = "Ask_Anything"  # "ask ...": the first word is no part of the question
FREE_INTENT = "Say_Anything"  # whole sentences that start with none of the words above, such as "good morning"
CONTINUE_INTENT = "Continue_Intent"
CONTINUE_SAMPLES = (
    "what did you find", "what did you find out", "what's the answer", "did you find anything", "are you done",
    "are you finished", "did you finish", "any news", "any update", "any updates", "any luck", "give me the answer",
    "read me the answer", "what's the result", "tell me the answer", "continue", "go on", "keep going", "go ahead",
    "i'm listening", "i'm ready", "read my messages", "read my message", "read the message", "any messages",
    "any messages for me", "what's the message", "what's my message", "read my notifications", "any notifications",
    "do i have any messages", "do i have any new messages", "do i have any notifications", "do i have messages",
    "next message")
# Alexa has "cancel", "never mind" and "forget it" herself (AMAZON.CancelIntent). These are ours.
CANCEL_INTENT = "Cancel_Question"
CANCEL_SAMPLES = (
    "drop it", "drop that", "scratch that", "kill it", "stand down", "abort", "abort mission", "abort that",
    "cancel the question", "cancel that question", "forget that question", "forget about it", "stop working on it",
    "stop working on that", "stop thinking")
_STOP_INTENTS = {"AMAZON.StopIntent", "AMAZON.NavigateHomeIntent"}

ANYTHING_ELSE = "Anything else?"
ASK = "What would you like to know?"
HELP = ("Ask me anything, for example: what's on my calendar tomorrow. If I need more time, ask me "
        "what did you find, or say drop it. Say stop when you are done.")
NOT_UNDERSTOOD = "Sorry, I didn't get that. Try saying it another way."
WORKING = "Still thinking."
NO_ANSWER_YET = "I still have no answer to that. The assistant may be offline."
DROPPED = "Okay, dropped it."
NOTHING_OPEN = "I have nothing waiting for you. " + ASK
UNREACHABLE = "I can't get through right now. Please try again in a moment."
FAILED = {
    "expired": "I couldn't start on that in time, so I left it. Please ask again.",
    "cancelled": "I dropped that one. Some of it may be done.",
    "interrupted": "I was stopped before I finished that. Some of it may be done.",
    "empty_reply": "I finished that, but I have nothing to say about it.",
    "not_run": "I couldn't start on that. Please ask again.",
}
FAILED_OTHERWISE = "Something went wrong with that one."

_URL_RE = re.compile(r"(?:https?://|www\.)\S*[^\s.,;:!?)\]'\"]")
_XML_BAD_RE = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")

_config = Config(connect_timeout=1, read_timeout=2, retries={"mode": "standard", "max_attempts": 2})
sqs = boto3.client("sqs", config=_config)  # made here, so a cold start pays for it before the clock runs
dynamodb = boto3.resource("dynamodb", config=_config)


# -- Queue and table ----------------------------------------------------------


def _conversation(user: str) -> str:
    """The id of the conversation this question belongs to: the last one, or a new one after a while of silence."""
    table, key, now = dynamodb.Table(os.environ["REPLY_TABLE"]), "talk:" + user, int(time.time())
    item = table.get_item(Key={"request_id": key}, ConsistentRead=True).get("Item", {})
    current = item["conversation"] if now - int(item.get("used", 0)) < FRESH_SECONDS else f"{user}-{now:x}"
    table.put_item(Item={"request_id": key, "conversation": current, "used": now, "ttl": now + FRESH_SECONDS})
    return current


def _send(user: str, text: str, told: str = "") -> dict:
    """Queue one question. A retry that sends it twice is harmless: the plugin runs a request_id once.
    ``told`` is what the skill just read out from the inbox: another conversation wrote it, so this one needs it."""
    now = int(time.time())
    question = {"id": uuid.uuid4().hex, "asked": now, "text": text[:200], "conversation": _conversation(user)}
    if told:
        text += f"\n\n(Right before this, they heard this message, sent by you earlier: {told})"
    sqs.send_message(QueueUrl=os.environ["QUEUE_URL"], MessageBody=json.dumps({
        "text": text, "request_id": question["id"], "conversation_id": question["conversation"], "sender": "alexa",
        "expires_at": now + EXPIRE_SECONDS}))
    return question


def _cancel(questions: list) -> None:
    """Ask the plugin to stop these. One that is over by now is left alone."""
    for question in questions:
        sqs.send_message(QueueUrl=os.environ["QUEUE_URL"], MessageBody=json.dumps({
            "cancel": question["id"], "conversation_id": question["conversation"], "sender": "alexa"}))


def _replies(questions: list) -> dict:
    """``{id: reply}`` for the questions that have one."""
    if not questions:
        return {}
    name = os.environ["REPLY_TABLE"]
    found = dynamodb.batch_get_item(RequestItems={
        name: {"Keys": [{"request_id": q["id"]} for q in questions], "ConsistentRead": True}})
    return {item["request_id"]: item for item in found["Responses"].get(name, [])}


def _wait(questions: list, wanted: list, deadline: float) -> dict:
    """Replies to ``questions``, as soon as one of ``wanted`` is there or the time is up."""
    while True:
        replies = _replies(questions)
        if any(q["id"] in replies for q in wanted) or time.monotonic() + POLL_SECONDS >= deadline:
            return replies
        time.sleep(POLL_SECONDS)


def _load_pending(user: str) -> list:
    item = dynamodb.Table(os.environ["REPLY_TABLE"]).get_item(
        Key={"request_id": "pending:" + user}, ConsistentRead=True).get("Item", {})
    return [q for q in item.get("questions", []) if time.time() - int(q["asked"]) < REMEMBER_SECONDS]


def _save_pending(user: str, questions: list) -> None:
    table, key = dynamodb.Table(os.environ["REPLY_TABLE"]), "pending:" + user
    if questions:
        table.put_item(Item={"request_id": key, "questions": questions[-MAX_PENDING:],
                             "ttl": int(time.time()) + REMEMBER_SECONDS})
    else:
        table.delete_item(Key={"request_id": key})


def _take_messages() -> str:
    """The waiting messages as speech, or "". They count as heard from here on; Alexa never says whether they were."""
    table = dynamodb.Table(os.environ["REPLY_TABLE"])
    waiting = table.get_item(Key={"request_id": INBOX}, ConsistentRead=True).get("Item", {}).get("messages", [])
    parts, size, taken, seen = [], 0, 0, set()
    for message in waiting:
        if message["id"] not in seen:  # SQS can deliver one twice
            if parts and size + len(message["text"]) > MAX_INBOX_SPEECH:
                break
            seen.add(message["id"])
            parts.append(message["text"])
            size += len(message["text"])
        taken += 1
    if not parts:
        return ""
    try:  # new ones only ever go to the end of the list
        table.update_item(
            Key={"request_id": INBOX}, UpdateExpression="REMOVE " + ", ".join(f"messages[{i}]" for i in range(taken)),
            ConditionExpression="messages[0].id = :first", ExpressionAttributeValues={":first": waiting[0]["id"]})
    except dynamodb.meta.client.exceptions.ConditionalCheckFailedException:
        return ""  # another Echo is reading them out right now
    intro = "You have a message." if len(parts) == 1 else f"You have {len(parts)} messages."
    more = "\nThere are more. Say: go on." if taken < len(waiting) else ""
    return "\n".join([intro, *parts]) + more


# -- Speech -------------------------------------------------------------------


def _ssml(text: str) -> str:
    out, size = [], 0
    for char in _XML_BAD_RE.sub("", _URL_RE.sub("a link", text)):
        char = html.escape(char, quote=False)
        size += len(char)
        if size > MAX_SPEECH:
            break
        out.append(char)
    return f"<speak>{''.join(out)}</speak>"


def _say(text: str, *, reprompt: str = "", card: str = "") -> dict:
    """Speak. With a ``reprompt`` the microphone opens for the next question; without one the skill ends."""
    response = {"outputSpeech": {"type": "SSML", "ssml": _ssml(text)}, "shouldEndSession": not reprompt}
    if reprompt:
        response["reprompt"] = {"outputSpeech": {"type": "SSML", "ssml": _ssml(reprompt)}}
    if card:  # the Alexa app and Echos with a screen show it, links included
        response["card"] = {"type": "Simple", "title": os.environ.get("ASSISTANT_NAME", "Assistant"),
                            "content": card[:7000]}
    return {"version": "1.0", "response": response}


def _answer_text(reply: dict) -> str:
    if reply.get("status") == "ok":
        return str(reply.get("text", ""))
    return FAILED.get((reply.get("error") or {}).get("code", ""), FAILED_OTHERWISE)


def _speak_ready(user: str, before: list, questions: list, replies: dict, *, one_shot: bool = False,
                 messages: str = "") -> dict:
    """Speak every answer that is in, then ``messages``, and remember the questions that have no answer yet."""
    ready = [q for q in questions if q["id"] in replies]
    waiting = [q for q in questions if q["id"] not in replies]
    if waiting != before:
        _save_pending(user, waiting)
    parts = []
    for question in ready:
        answer = _answer_text(replies[question["id"]])
        # Say which question it belongs to when it is not plainly the last one.
        parts.append(answer if len(questions) == 1 or question is questions[-1]
                     else f"You asked: {question['text']}. {answer}")
    answers = "\n".join([*parts, messages] if messages else parts)
    attributes = {"told": messages[:MAX_TOLD]} if messages else {}
    if waiting:
        late = time.time() - int(waiting[-1]["asked"]) > EXPIRE_SECONDS
        status = NO_ANSWER_YET if late else WORKING
        return {**_say(f"{answers}\n{status}" if answers else status, reprompt=ANYTHING_ELSE, card=answers),
                "sessionAttributes": attributes}
    response = _say(answers, card=answers,
                    reprompt="" if one_shot and not answers.rstrip().endswith("?") else ANYTHING_ELSE)
    # "No" then answers the question; otherwise it means there is nothing else.
    response["sessionAttributes"] = {"asked": answers.rstrip().endswith("?"), **attributes}
    return response


# -- Requests -----------------------------------------------------------------


def _spoken_text(intent: dict) -> str:
    """The words as they were said, or "" when the intent carries none."""
    name = intent.get("name")
    slots = intent.get("slots") or {}
    slot = slots.get("sentence" if name == FREE_INTENT else "query") or {}
    value = (slot.get("value") or "").strip()
    if name in (PLAIN_INTENT, FREE_INTENT):
        return value
    return f"{LEAD_INTENTS[name]} {value}".strip() if name in LEAD_INTENTS and value else ""


def _handle(event: dict, deadline: float) -> tuple[dict, str]:
    """``(response, what to log)``."""
    request, session = event["request"], event.get("session") or {}
    system = (event.get("context") or {}).get("System") or {}
    ids = {(part.get("application") or {}).get("applicationId") for part in (session, system)} - {None}
    ours = {one.strip() for one in os.environ.get("SKILL_ID", "").split(",")} - {""}
    if len(ids) != 1 or not ids <= ours:
        return {"version": "1.0", "response": {}}, "rejected, not this skill"

    kind, intent = request["type"], request.get("intent") or {}
    name, text = intent.get("name", ""), _spoken_text(intent)
    if kind == "SessionEndedRequest":
        error = (request.get("error") or {}).get("type", "")
        return {"version": "1.0", "response": {}}, f"session ended {request.get('reason', '')} {error}".strip()
    if kind == "AlexaSkillEvent.ProactiveSubscriptionChanged":  # the only sign that notify.py reaches anybody
        on = (request.get("body") or {}).get("subscriptions")
        return {"version": "1.0", "response": {}}, f"notifications turned {'on' if on else 'off'} in the Alexa app"
    user_id = (system.get("user") or session.get("user") or {})["userId"]
    # Amazon gives the same person another id in every skill, so several names need a fixed conversation to share one.
    user = os.environ.get("CONVERSATION") or "alexa-" + hashlib.sha256(user_id.encode()).hexdigest()[:16]

    if name in _STOP_INTENTS:
        return _say("Goodbye."), "stop"
    if name == "AMAZON.HelpIntent":
        return _say(HELP, reprompt=ASK), "help"
    if name in ("AMAZON.YesIntent", "AMAZON.NoIntent"):
        if not (session.get("attributes") or {}).get("asked"):
            return (_say(ASK, reprompt=ASK), "yes") if name == "AMAZON.YesIntent" else (_say("Goodbye."), "no")
        text = "yes" if name == "AMAZON.YesIntent" else "no"

    if kind == "LaunchRequest":
        pending = _load_pending(user)
        replies, messages = _replies(pending), _take_messages()
        if replies or messages:
            return (_speak_ready(user, pending, pending, replies, messages=messages),
                    f"launch, {len(replies)} answered{', messages' if messages else ''}")
        hello = f"I'm still working on your last question. {ASK}" if pending else f"Hi. {ASK}"
        return _say(hello, reprompt=ASK), "launch"

    if name == CONTINUE_INTENT or text.lower().rstrip("?. ") in CONTINUE_SAMPLES:
        pending, messages = _load_pending(user), _take_messages()
        if not pending and not messages:
            return _say(NOTHING_OPEN, reprompt=ASK), "continue, nothing open"
        replies = _replies(pending) if messages else _wait(pending, pending, deadline)
        return (_speak_ready(user, pending, pending, replies, messages=messages),
                f"continue, {len(replies)}/{len(pending)} answered{', messages' if messages else ''}")

    if name in (CANCEL_INTENT, "AMAZON.CancelIntent") or text.lower().rstrip(". ") in CANCEL_SAMPLES:
        pending = _load_pending(user)
        if not pending:
            return _say("Goodbye."), "cancel, nothing open"
        _cancel(pending)
        _save_pending(user, [])
        return _say(f"{DROPPED} What else?", reprompt=ASK), f"cancel, {len(pending)} dropped"

    if not text:
        return _say(NOT_UNDERSTOOD, reprompt=ASK), f"not understood ({name or kind})"
    question = _send(user, text, str((session.get("attributes") or {}).get("told", "")))
    pending = _load_pending(user)
    questions = [*pending, question]
    replies = _wait(questions, [question], deadline)
    return (_speak_ready(user, pending, questions, replies, one_shot=bool(session.get("new"))),
            "answered" if question["id"] in replies else "still working")


def lambda_handler(event, context):
    start = time.monotonic()
    left = context.get_remaining_time_in_millis() / 1000 - SPARE_SECONDS
    try:
        response, status = _handle(event, start + min(WAIT_SECONDS, left))
    except Exception as exc:  # the message could hold what was said; the type is enough to go on
        logger.error("failed: %s", type(exc).__name__)
        response, status = _say(UNREACHABLE), "failed"
    app = ((event.get("context") or {}).get("System") or {}).get("application") or {}
    logger.info("%s in %d ms (skill %s)", status, (time.monotonic() - start) * 1000,
                str(app.get("applicationId", ""))[-4:])  # tells several names apart
    return response
