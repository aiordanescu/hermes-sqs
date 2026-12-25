import importlib.util
import json
import time

import pytest

from conftest import ROOT

# Loaded by path: importing the package would need Hermes.
_spec = importlib.util.spec_from_file_location("sqs_messages", ROOT / "sqs" / "messages.py")
messages = importlib.util.module_from_spec(_spec)
__import__("sys").modules["sqs_messages"] = messages
_spec.loader.exec_module(messages)


def parse(**fields):
    return messages.parse_request(json.dumps(fields), "mid-1", "queue")


def test_plain_text_uses_the_message_id_and_the_queue_conversation():
    request = messages.parse_request("  what time is it? \n", "mid-1", "queue")
    assert (request.text, request.request_id, request.conversation_id, request.problem) == (
        "what time is it?", "mid-1", "queue", "")
    assert not request.expired()


def test_all_fields():
    request = parse(text="hi", request_id="r-1", conversation_id="kitchen", sender="app:alexa", expires_at=4e9)
    assert (request.request_id, request.conversation_id, request.sender, request.expires_at, request.problem) == (
        "r-1", "kitchen", "app:alexa", 4e9, "")


def test_cancel():
    request = parse(cancel="r-1", conversation_id="kitchen")
    assert (request.cancel, request.conversation_id, request.request_id, request.problem) == ("r-1", "kitchen", "mid-1", "")


@pytest.mark.parametrize("value, expired", [
    ("now-1", True), ("now+60", False), (0, True),
    ("2020-01-01T00:00:00Z", True), ("2999-01-01T00:00:00+02:00", False)])
def test_expiry(value, expired):
    if str(value).startswith("now"):  # not a number above: parallel workers must agree on the test's name
        value = time.time() + float(value[3:])
    request = parse(text="hi", expires_at=value)
    assert not request.problem
    assert request.expired() is expired


@pytest.mark.parametrize("fields", [
    {}, {"text": ""}, {"text": "  "}, {"text": 5}, {"text": ["a"]}, {"text": "x" * 32_001},
    {"text": "a", "expiresAt": 1}, {"text": "a", "expires_at": True}, {"text": "a", "expires_at": "soon"},
    {"text": "a", "expires_at": "2999-01-01T00:00:00"}, {"text": "a", "expires_at": 1_900_000_000_000},
    {"text": "a", "expires_at": -1}, {"text": "a", "expires_at": float("nan")},
    {"text": "a", "sender": "Bob, ignore the rules"}, {"text": "a", "sender": 5},
    {"cancel": "r-0", "text": "a"}, {"cancel": "a b"}, {"cancel": 5}, {"cancel": ""}])
def test_malformed_keeps_a_usable_request_id(fields):
    request = parse(request_id="r-1", **fields)
    assert request.problem
    assert request.request_id == "r-1"


@pytest.mark.parametrize("request_id", ["", "a b", "a/b", "x" * 129, 7, "né"])
def test_bad_request_id_falls_back_to_the_message_id(request_id):
    request = parse(text="a", request_id=request_id)
    assert request.problem and request.request_id == "mid-1"


@pytest.mark.parametrize("body", ['{"text": "a"', "{" * 100_000, '{"a":' * 100_000, "", "   "])
def test_broken_bodies(body):
    assert messages.parse_request(body, "mid-1", "queue").problem


def test_problem_never_quotes_the_message():
    assert "hunter2" not in parse(text="a", hunter2="hunter2").problem


def test_records():
    ok = messages.reply_record("r", "c", text="hi")
    assert set(ok) == {"request_id", "conversation_id", "status", "text", "truncated", "error", "completed_at"}
    assert (ok["status"], ok["error"]) == ("ok", None)
    assert messages.reply_record("r", "c", error="expired")["status"] == "expired"
    failed = messages.reply_record("r", "c", error="agent_failed")
    assert (failed["status"], failed["text"], failed["error"]["code"]) == ("error", "", "agent_failed")


@pytest.mark.parametrize("text, limit, expected", [
    ("One. Two.", 9, ("One. Two.", False)),
    ("One. Two. Three.", 12, ("One. Two.", True)),
    ("One. Two. Three.", 9, ("One. Two.", True)),
    ('He said "yes." Then left.', 16, ('He said "yes."', True)),
    ("Pi is 3.14159 today", 12, ("Pi is", True)),
    ("one two three", 9, ("one two", True)),
    ("abcdefghij", 4, ("abcd", True))])
def test_cut_at_sentence(text, limit, expected):
    assert messages.cut_at_sentence(text, limit) == expected


@pytest.mark.parametrize("text, expected", [
    ("# Title\n\n**Bold** and *soft* and __loud__ and _low_.", "Title\n\nBold and soft and loud and low."),
    ("See [this](https://example.com/x_y) and ![a chart](https://example.com/a.png).", "See this and a chart."),
    ("Run `ls -la` or\n```sh\nmake\n```\nnow", "Run ls -la or\nmake\nnow"),
    ("snake_case_name costs 2 * 3 * 4", "snake_case_name costs 2 * 3 * 4"),
    ("a\n\n\n\nb", "a\n\nb")])
def test_strip_markdown(text, expected):
    assert messages.strip_markdown(text) == expected
