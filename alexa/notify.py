"""Second Lambda of the Alexa skill: takes what the agent sent on its own from the outbound queue, keeps it for the
skill to read out, and sends it as an Alexa notification: "You have 1 new unread message from Hermes. The backup is done."

Alexa speaks a notification only when somebody asks for it, and only in a fixed sentence without a place for a message. The
sender's name is the one free text in it, so the message goes there, after the name. All of it also waits in the table under
``inbox:all``. An ``alert`` is treated like a ``notification`` for now.

Environment: REPLY_TABLE, ASSISTANT_NAME, CLIENT_PARAMETER: the name of an SSM SecureString that holds
``{"clientId": ..., "clientSecret": ...}`` of the skill. Without that parameter messages only wait in the table.
Messages are never logged.
"""

import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import boto3

logger = logging.getLogger("hermes_alexa")
logger.setLevel(logging.INFO)

INBOX = "inbox:all"
KEEP_SECONDS = 7 * 86_400
MAX_TEXT = 6000  # Alexa speaks at most 8000 characters at once
MAX_SPOKEN = 256  # for the sender's name; Amazon documents no limit, this is what others found to work
REST = "Open the skill for the rest"
TOKEN_URL = "https://api.amazon.com/auth/o2/token"
# An unpublished skill has its own endpoint. North America; Europe is api.eu.amazonalexa.com, Far East api.fe.
EVENTS_URL = "https://api.amazonalexa.com/v1/proactiveEvents/stages/development"

dynamodb = boto3.resource("dynamodb")
ssm = boto3.client("ssm")
_token = {"value": "", "until": 0.0}


def _keep(message: dict) -> list:
    """Add one message to the inbox; returns all that wait there now."""
    text = str(message["text"]).strip()
    if not text:
        raise ValueError("empty")
    entry = {"id": str(message["id"]), "kind": str(message.get("kind", "notification")), "text": text[:MAX_TEXT],
             "created_at": int(message.get("created_at") or time.time())}
    return dynamodb.Table(os.environ["REPLY_TABLE"]).update_item(
        Key={"request_id": INBOX}, ReturnValues="ALL_NEW",
        UpdateExpression="SET messages = list_append(if_not_exists(messages, :none), :new), #ttl = :ttl",
        ExpressionAttributeNames={"#ttl": "ttl"},
        ExpressionAttributeValues={":none": [], ":new": [entry], ":ttl": int(time.time()) + KEEP_SECONDS},
    )["Attributes"]["messages"]


def _post(url: str, body: bytes, headers: dict) -> bytes:
    with urllib.request.urlopen(urllib.request.Request(url, body, headers), timeout=5) as response:
        return response.read()


def _access_token() -> str:
    if time.time() >= _token["until"]:
        client = json.loads(ssm.get_parameter(Name=os.environ["CLIENT_PARAMETER"], WithDecryption=True)[
            "Parameter"]["Value"])
        answer = json.loads(_post(TOKEN_URL, urllib.parse.urlencode({
            "grant_type": "client_credentials", "client_id": client["clientId"],
            "client_secret": client["clientSecret"], "scope": "alexa::proactive_events"}).encode(),
            {"Content-Type": "application/x-www-form-urlencoded"}))
        _token.update(value=answer["access_token"], until=time.time() + int(answer["expires_in"]) - 60)
    return _token["value"]


def _spoken(text: str) -> str:
    """The sender's name plus the message, in one line and short enough. Alexa adds the full stop."""
    whole = f"{os.environ.get('ASSISTANT_NAME', 'Assistant')}. {' '.join(text.split())}"
    if len(whole) > MAX_SPOKEN:
        whole = whole[:MAX_SPOKEN - len(REST) - 5].rsplit(" ", 1)[0].rstrip(" .,;:") + f"... {REST}"
    return whole.rstrip(" .")


def _announce(message: dict) -> None:
    now = datetime.now(timezone.utc)
    event = {
        "timestamp": now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "referenceId": f"message-{message['id']}",  # a second delivery replaces the first
        "expiryTime": (now + timedelta(hours=23)).strftime("%Y-%m-%dT%H:%M:%SZ"),  # 24 hours is the most Alexa takes
        "event": {"name": "AMAZON.MessageAlert.Activated", "payload": {
            "state": {"status": "UNREAD", "freshness": "NEW"},
            "messageGroup": {"creator": {"name": _spoken(message["text"])}, "count": 1}}},
        "relevantAudience": {"type": "Multicast", "payload": {}}}  # everybody who turned notifications on for the skill
    _post(EVENTS_URL, json.dumps(event).encode(),
          {"Content-Type": "application/json", "Authorization": f"Bearer {_access_token()}"})


def lambda_handler(event, _context):
    failed = []
    for record in event["Records"]:
        try:
            message = json.loads(record["body"])
            waiting = len(_keep(message))
        except (ValueError, KeyError, TypeError) as exc:
            logger.warning("dropped a message that is not ours: %s", type(exc).__name__)
            continue
        except Exception as exc:
            logger.error("could not keep a message: %s", type(exc).__name__)
            failed.append({"itemIdentifier": record["messageId"]})  # SQS delivers it again
            continue
        try:
            _announce({"id": message["id"], "text": str(message["text"])})
            logger.info("accepted by Amazon, %d waiting", waiting)  # also when nobody turned notifications on
        except ssm.exceptions.ParameterNotFound:
            logger.info("not announced, %d waiting: no skill credentials", waiting)
        except Exception as exc:  # the message is safe in the table; the skill reads it out anyway
            logger.error("not announced, %d waiting: %s %s", waiting, type(exc).__name__, getattr(exc, "code", ""))
    return {"batchItemFailures": failed}
