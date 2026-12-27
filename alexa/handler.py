"""Alexa skill Lambda: puts what was said on the request queue and speaks the answer from the reply table.

Alexa waits about 8 seconds. An answer that takes longer stays in the table, and "what did you find", a new
question or opening the skill again reads it out. The list of open questions is kept in the same table under
``pending:<user>``, the current conversation under ``talk:<user>``; a request_id can't hold a colon, so they never clash.
Messages the agent sent on its own wait under ``inbox:all``, where notify.py puts them. Opening the skill reads them out.

Environment: SKILL_ID (several with commas), QUEUE_URL, REPLY_TABLE, ASSISTANT_NAME, CONVERSATION, IDLE_MINUTES and
CUE_OBJECT (optional).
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

from alexa.apl import apl_directive

logger = logging.getLogger("hermes_alexa")
logger.setLevel(logging.INFO)

WAIT_SECONDS = 6.5  # Alexa gives up after 8, and a cold start and the way back need some of that
SPARE_SECONDS = 1.5  # kept back from the Lambda's own time limit
POLL_SECONDS = 0.2
EXPIRE_SECONDS = 300  # a request nobody picked up by then is never run
REMEMBER_SECONDS = 3600  # how long an unread answer can be asked for
MAX_PENDING = 5
APL = "Alexa.Presentation.APL"
IDLE_MINUTES = max(1, min(60, int(os.environ.get("IDLE_MINUTES", "10"))))
SCREEN_DELAY_MS = 1500
EMPTY = {"version": "1.0", "response": {}}
INBOX = "inbox:all"
MAX_INBOX_SPEECH = 5000  # what is longer comes in parts
MAX_TOLD = 2000  # how much of a message goes along with the next question
FRESH_SECONDS = 600  # a question after this much silence starts a new conversation, so the old one is no baggage
MAX_SPEECH = 7500  # Alexa's limit is 8000 with the tags
MAX_MISSES = 2  # unclear replies in a row that get another try
# The listening cue: an MP3 in a private bucket ("bucket/key.mp3"), or else one from Amazon's sound library.
CUE_OBJECT = os.environ.get("CUE_OBJECT", "")
CUE_SECONDS = 300  # how long a link to the MP3 works
DEFAULT_CUE = "soundbank://soundlibrary/computers/beeps_tones/beeps_tones_06"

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
# While Alexa listens for a free-form reply, these arrive as its text instead of as Amazon's own intents.
SPOKEN_CONTROLS = {said: f"AMAZON.{intent}Intent" for intent, all_said in {
    "Stop": ("stop", "stop it", "exit", "quit", "goodbye", "bye", "shut up", "go home", "that's all", "i'm done"),
    "Cancel": ("cancel", "cancel it", "never mind", "nevermind", "forget it"),
    "Help": ("help", "help me"),
    "Yes": ("yes", "yeah", "yep"),
    "No": ("no", "nope", "no thanks", "no thank you")}.items() for said in all_said}

ANYTHING_ELSE = "Anything else?"
ASK = "What would you like to know?"
HELP = ("Ask me anything, for example: what's on my calendar tomorrow. If I need more time, ask me "
        "what did you find, or say drop it. Say stop when you are done.")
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
# Links to a bucket outside us-east-1 only work with its regional address.
s3 = boto3.client("s3", config=Config(signature_version="s3v4", s3={"addressing_style": "virtual"})) if CUE_OBJECT else None


# -- Queue and table ----------------------------------------------------------


def _conversation(user: str, followup: str) -> str:
    """The id of the conversation this question belongs to: the last one, or a new one after a while of silence."""
    table, key, now = dynamodb.Table(os.environ["REPLY_TABLE"]), "talk:" + user, int(time.time())
    item = table.get_item(Key={"request_id": key}, ConsistentRead=True).get("Item", {})
    current = item["conversation"] if now - int(item.get("used", 0)) < FRESH_SECONDS else followup or f"{user}-{now:x}"
    table.put_item(Item={"request_id": key, "conversation": current, "used": now, "ttl": now + FRESH_SECONDS})
    return current


def _send(user: str, text: str, told: str = "", followup: str = "") -> dict:
    """Queue one question. A retry that sends it twice is harmless: the plugin runs a request_id once.
    ``told`` is what the skill just read out from the inbox: another conversation wrote it, so this one needs it."""
    now = int(time.time())
    question = {"id": uuid.uuid4().hex, "asked": now, "text": text[:1000], "conversation": _conversation(user, followup)}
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


class Pending:
    """One revision covers both the pending list and the document that can claim its answer.

    The same compare-and-swap protects a spoken follow-up racing a touch or a delayed poll.
    Keep the revision even on an empty list so an older writer can't revive a closed screen.
    """

    def __init__(self, user):
        self.table = dynamodb.Table(os.environ["REPLY_TABLE"])
        self.key = "pending:" + user
        self.load()

    def load(self):
        item = self.table.get_item(Key={"request_id": self.key}, ConsistentRead=True).get("Item", {})
        self.screen = item.get("screen", {})
        now = time.time()
        active = self.screen.get("target") if now < self.screen.get("until", 0) else None
        self.questions = [q for q in item.get("questions", [])
                          if q["id"] == active or now - int(q["asked"]) < REMEMBER_SECONDS]
        self.revision = item.get("revision")

    def save(self, questions, screen=None):
        revision = uuid.uuid4().hex
        item = {"request_id": self.key, "questions": questions[-MAX_PENDING:], "revision": revision,
                "ttl": int(time.time()) + REMEMBER_SECONDS}
        if screen:
            item["screen"] = screen
        check = ({"ConditionExpression": "revision = :rev", "ExpressionAttributeValues": {":rev": self.revision}}
                 if self.revision else {"ConditionExpression": "attribute_not_exists(revision)"})
        self.table.put_item(Item=item, **check)
        self.questions, self.revision, self.screen = item["questions"], revision, screen or {}

    def add(self, question):
        # A concurrent poll may have finished while SQS accepted the new question.
        for attempt in range(3):
            try:
                self.save([*self.questions, question])
                return
            except dynamodb.meta.client.exceptions.ConditionalCheckFailedException:
                self.load()
        raise RuntimeError("busy")


def _claim(request_id):
    """Alexa may retry a request. Never enqueue, cancel or repeat twice for the same id."""
    key = "talk:request:" + hashlib.sha256(request_id.encode()).hexdigest()
    dynamodb.Table(os.environ["REPLY_TABLE"]).put_item(
        Item={"request_id": key, "ttl": int(time.time()) + REMEMBER_SECONDS},
        ConditionExpression="attribute_not_exists(request_id)")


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
        size += 2 if ord(char[0]) > 65535 else len(char)
        if size > MAX_SPEECH:
            break
        out.append(char)
    return f"<speak>{''.join(out)}</speak>"


def _open_mic(response: dict) -> None:
    """Take the next words as a free-form reply. Without this, Alexa only looks for sentences that fit an intent's samples."""
    response["shouldEndSession"] = False
    response["directives"] = [{"type": "Dialog.ElicitSlot", "slotToElicit": "query", "updatedIntent": {
        "name": PLAIN_INTENT, "confirmationStatus": "NONE",
        "slots": {"query": {"name": "query", "confirmationStatus": "NONE"}}}}]


def _say(text: str, *, reprompt: str = "", card: str = "", listen: bool = False) -> dict:
    """Listen once when requested. A reprompt also gives the user a second chance to respond."""
    response = {"outputSpeech": {"type": "SSML", "ssml": _ssml(text)}, "shouldEndSession": True}
    if listen or reprompt:
        _open_mic(response)
    if reprompt:
        response["reprompt"] = {"outputSpeech": {"type": "SSML", "ssml": _ssml(reprompt)}}
    if card:  # the Alexa app and Echos with a screen show it, links included
        title = os.environ.get("ASSISTANT_NAME", "Assistant")[:128]
        content = _XML_BAD_RE.sub("", card).encode("utf-16-le")[:15000].decode("utf-16-le", "ignore")
        response["card"] = {"type": "Simple", "title": title, "content": content}
    return {"version": "1.0", "response": response}


def _cue() -> str:
    """Where Alexa gets the sound. The bucket stays private: the link is signed here, without a call to S3."""
    if s3:
        try:
            bucket, key = CUE_OBJECT.split("/", 1)
            return s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=CUE_SECONDS)
        except Exception as exc:  # noqa: BLE001 - a wrong setting must not cost the conversation
            logger.warning("cue unavailable: %s", type(exc).__name__)
    return DEFAULT_CUE


def _listen() -> dict:
    """Only the cue, then the microphone. Alexa can reject prompts that are nothing but a break."""
    response = {"outputSpeech": {"type": "SSML", "ssml": f'<speak><audio src="{html.escape(_cue())}"/></speak>'}}
    _open_mic(response)
    return {"version": "1.0", "response": response}


def _answer_text(reply: dict) -> str:
    if reply.get("status") == "ok":
        return _XML_BAD_RE.sub("", str(reply.get("text") or "")) or FAILED["empty_reply"]
    return FAILED.get((reply.get("error") or {}).get("code", ""), FAILED_OTHERWISE)


def _expired(reply):
    return reply.get("status") == "expired" or (reply.get("error") or {}).get("code") == "expired"


def _screen_answer(text, reply):
    """One listening window after a successful answer, without a spoken reminder on silence."""
    completed = reply.get("status") == "ok" and bool(_XML_BAD_RE.sub("", str(reply.get("text") or "")).strip())
    return _say(text, card=text, listen=completed)


def _speak_ready(state, owner, turns, questions, replies, *, one_shot=False,
                 messages: str = "") -> dict:
    """Speak every answer that is in, then ``messages``, and remember the questions that have no answer yet."""
    ready = [q for q in questions if q["id"] in replies and not (owner and _expired(replies[q["id"]]))]
    waiting = [q for q in questions if q["id"] not in replies]
    parts = []
    for question in ready:
        answer = _answer_text(replies[question["id"]])
        turns.append({"question": question["text"], "answer": answer[:MAX_SPEECH]})
        # Say which question it belongs to when it is not plainly the last one.
        parts.append(answer if len(questions) == 1 or question is questions[-1]
                     else f"You asked: {question['text']}. {answer}")
    answers = "\n".join([*parts, messages] if messages else parts)
    if messages:
        turns.append({"question": "", "answer": messages[:MAX_SPEECH]})
    attributes = {"told": messages[:MAX_TOLD]} if messages else {}
    if waiting and (not owner or waiting[-1] == questions[-1]):
        # The five-minute limit is for starting a job, not for retrieving its answer.
        target = waiting[-1]
        late = time.time() - int(target["asked"]) > EXPIRE_SECONDS
        status = NO_ANSWER_YET if late else WORKING
        voice = _say(f"{answers}\n{status}" if answers else status, reprompt=ANYTHING_ELSE, card=answers)
        voice["sessionAttributes"] = attributes
        if not owner:
            return _show(state, owner, turns, voice, waiting)
        turns.append({"question": target["text"], "answer": ""})
        result = _say(answers, card=answers) if answers else {"version": "1.0", "response": {}}
        result["sessionAttributes"] = attributes
        return _show(state, owner, turns, result, waiting, target, fallback=voice)
    if owner and not answers:
        return _show(state, owner, turns, EMPTY, waiting)
    if owner and ready and not messages:
        response = _screen_answer(answers, replies[ready[-1]["id"]])
    else:
        response = _say(answers, card=answers, listen=not one_shot or answers.rstrip().endswith("?"))
    # "No" then answers the question; otherwise it means there is nothing else.
    response["sessionAttributes"] = {"asked": answers.rstrip().endswith("?"), **attributes}
    return _show(state, owner, turns, response, waiting)


# -- APL ----------------------------------------------------------------------


def _owner(event, skill, user_id):
    """Bind the presentation to this session even when voice conversations are shared."""
    device = event["context"]["System"].get("device") or {}
    session_id = (event.get("session") or {}).get("sessionId")
    if not device.get("deviceId") or not session_id:
        return ""
    return hashlib.sha256(json.dumps([skill, user_id, device["deviceId"], session_id]).encode()).hexdigest()


def _supported(event):
    device = event["context"]["System"]["device"]
    apl = (device.get("supportedInterfaces") or {}).get(APL) or {}
    version = str((apl.get("runtime") or {}).get("maxVersion", ""))
    view = event["context"].get("Viewport") or {}
    width = view.get("currentPixelWidth") or view.get("pixelWidth", 0)
    height = view.get("currentPixelHeight") or view.get("pixelHeight", 0)
    return (event["request"].get("requestId") and re.fullmatch(r"\d{1,4}\.\d{1,3}", version)
            and tuple(map(int, version.split("."))) >= (1, 8) and view.get("shape") == "RECTANGLE"
            and view.get("mode", "HUB") == "HUB" and isinstance(width, (float, int))
            and isinstance(height, (float, int)) and width > height > 0)


def _commands(token, *commands):
    return {"type": APL + ".ExecuteCommands", "token": token, "commands": list(commands)}


def _render(result, screen):
    # Use the larger ASCII-escaped wire representation, including the card, attributes and SSML.
    # Discard old turns first. Long speech and links on the app card survive display truncation.
    # Keep references relative to the original document even if older rows must be dropped.
    turns = [dict(turn, ref=f"r{i}") for i, turn in enumerate(screen["turns"])]
    while True:
        thinking = bool(screen.get("target"))
        directive = apl_directive(token=screen["token"], turns=turns, thinking=thinking,
                                  poll_ms=SCREEN_DELAY_MS if thinking else 0, idle_minutes=IDLE_MINUTES,
                                  title=os.environ.get("ASSISTANT_NAME", "Assistant")[:128])
        response = dict(result["response"], directives=[directive, *result["response"].get("directives", [])])
        if thinking or response.get("shouldEndSession", True):
            # Omitted: leave the screen active without opening the microphone.
            response["directives"] = [directive]
            response.pop("shouldEndSession", None)
            response.pop("reprompt", None)
        rendered = dict(result, response=response)
        if len(json.dumps(rendered).encode()) <= 118_000:
            screen["first"] = len(screen["turns"]) - len(turns)
            return rendered
        if len(turns) > 1:
            turns.pop(0)
        elif turns and len(turns[0]["answer"]) > 100:
            answer = turns[0]["answer"]
            turns[0] = dict(turns[0], answer=answer[:len(answer) // 2] + "…")
        elif "card" in result["response"]:
            result["response"].pop("card")
        else:
            raise ValueError("APL response too large")


def _show(state, owner, turns, result, waiting, target=None, *, fallback=None, followup=""):
    if owner:
        screen = {"token": uuid.uuid4().hex, "owner": owner, "turns": turns[-4:],
                  "until": int(time.time()) + IDLE_MINUTES * 60}
        if target:
            screen.update(target=target["id"], step=0)
        if followup:
            screen["followup"] = followup
        try:
            rendered = _render(result, screen)
        except Exception as exc:  # noqa: BLE001 - rendering must never break the audio fallback
            logger.warning("screen unavailable: %s", type(exc).__name__)
        else:
            state.save(waiting, screen)
            return rendered
    if state.screen or waiting != state.questions:
        state.save(waiting)
    return fallback or result


def _screen_event(event, owner, state):
    request, screen = event["request"], state.screen
    args = request.get("arguments")
    token = request.get("token")
    if (not owner or owner != screen.get("owner") or not token or token != screen["token"]
            or (event["context"].get(APL) or {}).get("token") != token or request.get("presentationUri")
            or event["session"].get("new") or time.time() >= screen["until"] or not isinstance(args, list)):
        return EMPTY, "stale screen"
    turns = screen["turns"]
    target = next((q for q in state.questions if q["id"] == screen.get("target")), None)
    if args == ["close"] or (args == ["stop"] and target):
        def dismiss():
            if args == ["close"]:
                state.save(state.questions)
                return {"version": "1.0", "response": {"shouldEndSession": True,
                        "directives": [_commands(token, {"type": "Finish"})]}}
            # Replace the polling document and remove just this question in the same write.
            remaining = [q for q in state.questions if q != target]
            quiet = dict(EMPTY, sessionAttributes=event["session"].get("attributes") or {})
            return _show(state, owner, turns[:-1], quiet, remaining, followup=target["conversation"])

        try:
            result = dismiss()
        except dynamodb.meta.client.exceptions.ConditionalCheckFailedException:
            # A concurrent empty poll may have advanced the step on this same document.
            state.load()
            if state.screen.get("token") != token or time.time() >= screen["until"]:
                return EMPTY, "superseded"
            result = dismiss()
        if args == ["stop"]:
            _cancel([target])
            return result, "cancelled"
        return result, "closed"
    # Only accept references to answers in this presentation. Never speak event-supplied text.
    answer = next((t["answer"] for i, t in enumerate(turns)
                   if i >= screen.get("first", len(turns)) and args == ["repeat", f"r{i}"]), "")
    if answer or (not target and args == ["ask"]):
        _claim(request["requestId"])
        # Recheck after deduplication without taking the pending poll's revision or remounting.
        state.load()
        if state.screen.get("token") != token or time.time() >= screen["until"]:
            return EMPTY, "superseded"
        result = _say(answer) if answer else _listen()
        if answer:
            result["response"].pop("shouldEndSession")
        attributes = event["session"].get("attributes") or {}
        result["sessionAttributes"] = {k: v for k, v in attributes.items() if k != "missed"}
        return result, "screen action"
    if (not target or args != (["poll", int(screen["step"])] if screen["step"] else ["poll"])
            or (len(args) == 2 and type(args[1]) is not int)):
        return EMPTY, "ignored screen event"
    # One read per foreground event. Reject a result that crossed the original display deadline.
    reply = _replies([target]).get(target["id"])
    remaining_ms = int((int(screen["until"]) - time.time()) * 1000)
    if remaining_ms <= 0:
        return EMPTY, "expired screen event"
    if reply:
        if reply.get("conversation_id") != target["conversation"]:
            return EMPTY, "unrelated answer"
        remaining = [q for q in state.questions if q != target]
        if _expired(reply):
            state.save(remaining)
            return {"version": "1.0", "response": {"shouldEndSession": True,
                    "directives": [_commands(token, {"type": "Finish"})]}}, "question expired"
        answer = _answer_text(reply)
        turns = [*turns[:-1], {"question": target["text"], "answer": answer[:MAX_SPEECH]}]
        result = _screen_answer(answer, reply)
        result["sessionAttributes"] = {"asked": answer.rstrip().endswith("?")}
        return _show(state, owner, turns, result, remaining, followup=target["conversation"]), "screen answered"
    step = int(screen["step"]) + 1
    # Back off on longer jobs. Even out-of-order or accelerated callbacks can't run forever.
    delay = min(8000, SCREEN_DELAY_MS + (step // 5) * 1500, remaining_ms - 500)
    if delay < SCREEN_DELAY_MS or step * SCREEN_DELAY_MS >= IDLE_MINUTES * 60000:
        return EMPTY, "screen ending"
    # Reuse the mounted document. Each command can advance the state exactly once.
    state.save(state.questions, dict(screen, step=step))
    check = {"type": "Sequential", "sequencer": "replyPoll", "delay": delay, "commands": [
        {"type": "SendEvent", "when": "${displayState == 'foreground'}", "arguments": ["poll", step]}]}
    return {"version": "1.0", "response": {"directives": [_commands(token, check)]}}, "checking"


# -- Requests -----------------------------------------------------------------


def _missed(attributes: dict) -> dict:
    """Nothing usable was heard: cue and listen again, but not forever. Then the microphone closes without a word."""
    missed = int(attributes.get("missed", 0)) + 1
    kept = {k: v for k, v in attributes.items() if k != "missed"}  # "yes" must still answer the last question
    if missed > MAX_MISSES:
        return {"version": "1.0", "response": {"shouldEndSession": True}, "sessionAttributes": kept}
    return dict(_listen(), sessionAttributes=dict(kept, missed=missed))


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
    if kind == "AlexaSkillEvent.ProactiveSubscriptionChanged":  # the only sign that notify.py reaches anybody
        on = (request.get("body") or {}).get("subscriptions")
        return {"version": "1.0", "response": {}}, f"notifications turned {'on' if on else 'off'} in the Alexa app"
    users = {(part.get("user") or {}).get("userId") for part in (system, session)} - {None}
    user_id = next(iter(users)) if len(users) == 1 else None
    user = os.environ.get("CONVERSATION") or "alexa-" + hashlib.sha256((user_id or "").encode()).hexdigest()[:16]
    owner = _owner(event, next(iter(ids)), user_id) if user_id and system else ""
    if kind == "SessionEndedRequest":
        if owner:
            state = Pending(user)
            if state.screen.get("owner") == owner:
                state.save(state.questions)
        error = (request.get("error") or {}).get("type", "")
        return EMPTY, f"session ended {request.get('reason', '')} {error}".strip()
    if not user_id or kind not in ("LaunchRequest", "IntentRequest", APL + ".UserEvent"):
        return EMPTY, "ignored"
    if owner and not _supported(event):
        owner = ""
    if kind == APL + ".UserEvent":
        if not owner:
            return EMPTY, "unsupported screen"
        return _screen_event(event, owner, Pending(user))

    if (system.get("device") or {}).get("deviceId") and request.get("requestId"):
        _claim(request["requestId"])
    state = Pending(user)
    pending = state.questions
    turns, followup = [], ""
    if owner and owner == state.screen.get("owner") and time.time() < state.screen["until"]:
        turns = [t for t in state.screen["turns"] if t["answer"]]
        # A long answer can outlive the normal conversation key.
        followup = state.screen.get("followup", "")
    active_token = state.screen.get("token") if owner and state.screen.get("owner") == owner else None
    if state.screen:  # supersede any outstanding automatic check before waiting for voice
        state.save(pending)
    attributes = session.get("attributes") or {}
    if name in (PLAIN_INTENT, FREE_INTENT) and not session.get("new"):
        name = SPOKEN_CONTROLS.get(text.lower().rstrip("?!. "), name)
    if name in _STOP_INTENTS:
        result = _say("Goodbye.")
        if active_token and (event["context"].get(APL) or {}).get("token") == active_token:
            result["response"]["directives"] = [_commands(active_token, {"type": "Finish"})]
        return result, "stop"
    if name == "AMAZON.HelpIntent":
        return _show(state, owner, turns, _say(HELP, reprompt=ASK), pending), "help"
    if name in ("AMAZON.YesIntent", "AMAZON.NoIntent"):
        if not attributes.get("asked"):
            if name == "AMAZON.NoIntent":
                return _say("Goodbye."), "no"
            return _show(state, owner, turns, _listen(), pending), "yes"
        text = "yes" if name == "AMAZON.YesIntent" else "no"

    if owner:
        deadline = min(deadline, time.monotonic() + 1)
    if kind == "LaunchRequest":
        replies, messages = _replies(pending), _take_messages()
        if replies or messages or (owner and pending):
            return (_speak_ready(state, owner, turns, pending, replies, messages=messages),
                    f"launch, {len(replies)} answered{', messages' if messages else ''}")
        result = _say("I'm still working on your last question.", listen=True) if pending else _listen()
        return _show(state, owner, turns, result, pending), "launch"

    if name == CONTINUE_INTENT or text.lower().rstrip("?. ") in CONTINUE_SAMPLES:
        messages = _take_messages()
        if not pending and not messages:
            return _show(state, owner, turns, _say(NOTHING_OPEN, reprompt=ASK), pending), "continue, nothing open"
        replies = _replies(pending) if messages else _wait(pending, pending, deadline)
        return (_speak_ready(state, owner, turns, pending, replies, messages=messages),
                f"continue, {len(replies)}/{len(pending)} answered{', messages' if messages else ''}")

    if name in (CANCEL_INTENT, "AMAZON.CancelIntent") or text.lower().rstrip(". ") in CANCEL_SAMPLES:
        if not pending:
            return _say("Goodbye."), "cancel, nothing open"
        _cancel(pending)
        state.save([])
        result = _say(DROPPED) if owner else _say(f"{DROPPED} What else?", reprompt=ASK)
        return _show(state, owner, turns, result, []), "cancel"

    if not text:
        return _show(state, owner, turns, _missed(attributes), pending), "not understood"
    question = _send(user, text, str(attributes.get("told", "")), followup)
    state.add(question)
    replies = _wait(state.questions, [question], deadline)
    return (_speak_ready(state, owner, turns, state.questions, replies, one_shot=bool(session.get("new"))),
            "answered" if question["id"] in replies else "still working")


def lambda_handler(event, context):
    start = time.monotonic()
    left = context.get_remaining_time_in_millis() / 1000 - SPARE_SECONDS
    try:
        response, status = _handle(event, start + min(WAIT_SECONDS, left))
    except dynamodb.meta.client.exceptions.ConditionalCheckFailedException:
        response, status = EMPTY, "superseded"
    except Exception as exc:  # the message could hold what was said; the type is enough to go on
        logger.error("failed: %s", type(exc).__name__)
        response = EMPTY if event.get("request", {}).get("type") == APL + ".UserEvent" else _say(UNREACHABLE)
        status = "failed"
    logger.info("%s in %d ms", status, (time.monotonic() - start) * 1000)
    if len(json.dumps(response).encode()) > 118_000:
        response["response"].pop("card", None)
    return response
