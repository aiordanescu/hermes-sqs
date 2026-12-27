"""Exercise the deployed index.py with real renderer, fake Alexa events and local AWS."""

import json
import time
import types
import uuid
from xml.etree import ElementTree

import pytest

from test_alexa import SKILL, Context, load, speech

pytest_plugins = ("test_alexa",)

APL = "Alexa.Presentation.APL"


@pytest.fixture
def show(skill, monkeypatch):
    monkeypatch.setenv("CONVERSATION", "shared")
    template = load("build").template()
    source = json.loads(template.split("ZipFile: ", 1)[1].splitlines()[0])
    index = types.ModuleType("index")
    exec(compile(source, "index.py", "exec"), vars(index))
    index.WAIT_SECONDS = 0.04
    index.POLL_SECONDS = 0.05
    skill.handler = index

    def send(kind="IntentRequest", *, query="the weather", name="Say_Whats", token="", args=None,
             user="one", session="open", device="hub", version="1.8", current=None, new=False,
             viewport=None, request_id=None, app=SKILL, attributes=None):
        identity = {"application": {"applicationId": app}, "user": {"userId": user}}
        interface = {APL: {"runtime": {"maxVersion": version}}} if version else {}
        context = {"System": {**identity, "device": {"deviceId": device, "supportedInterfaces": interface}},
                   "Viewport": {"shape": "RECTANGLE", "pixelWidth": 1024, "pixelHeight": 600}
                   if viewport is None else viewport}
        request = {"type": kind, "requestId": request_id or str(uuid.uuid4())}
        if args is not None:
            request.update(type=APL + ".UserEvent", arguments=args, token=token)
        elif kind == "IntentRequest":
            request["intent"] = {"name": name, "slots": {"query": {"value": query}}}
        if token:
            context[APL] = {"token": current if current is not None else token}
        event = {"context": context, "session": {**identity, "sessionId": session, "new": new}, "request": request}
        if attributes is not None:
            event["session"]["attributes"] = attributes
        result = index.lambda_handler(event, Context())
        assert len(json.dumps(result).encode()) <= 120_000
        return result

    def answer(question, text, *, conversation=None, error=None):
        skill.aws.dynamodb.Table(skill.table).put_item(Item={
            "request_id": question["request_id"], "conversation_id": conversation or question["conversation_id"],
            "text": text, "status": "error" if error else "ok", "error": {"code": error}})

    skill.send, skill.reply = send, answer
    return skill


def directive(result):
    only, = result["response"]["directives"]
    return only


def turns(result):
    return directive(result)["datasources"]["conversation"]["turns"]


def test_manifest_adds_only_landscape_hubs():
    custom = load("build").manifest("Helper", "helper", "arn:test", notify=True)["manifest"]["apis"]["custom"]
    assert custom["endpoint"]["uri"] == "arn:test"
    interface, = custom["interfaces"]
    assert interface["type"] == "ALEXA_PRESENTATION_APL"
    assert len(interface["supportedViewports"]) == 4
    assert all(v["shape"] == "RECTANGLE" and v["mode"] == "HUB" for v in interface["supportedViewports"])


@pytest.mark.parametrize("options", [{"version": None}, {"version": "1.7"}, {"version": "broken"}, {"viewport": {}},
                                     {"viewport": {"shape": "ROUND", "pixelWidth": 480, "pixelHeight": 480}},
                                     {"viewport": {"shape": "RECTANGLE", "pixelWidth": 600, "pixelHeight": 1024}}])
def test_audio_fallback(show, options):
    result = show.send(**options)
    assert speech(result) == show.handler.WORKING and "reprompt" in result["response"]
    assert "directives" not in result["response"]
    assert len(show.queued()) == 1


def test_launch_and_completed_checks_are_quiet(show):
    r = show.send("LaunchRequest", version="2024.3", new=True)
    assert "Hi." in speech(r) and turns(r) == []
    doc = directive(r)["document"]
    assert doc["settings"]["idleTimeout"] == 600000 and not doc["onMount"]
    show.aws.calls.clear()
    assert show.send(token=directive(r)["token"], args=["poll"])["response"] == {}
    assert show.aws.calls == ["GetItem"]


def test_ready_on_second_check_once_then_repeat_and_ask(show):
    start = show.send(request_id="once")
    assert show.send(request_id="once")["response"] == {}
    q, = show.queued()
    token = directive(start)["token"]
    assert turns(start)[0]["question"] == "what's the weather" and not turns(start)[0]["answer"]
    assert "shouldEndSession" not in start["response"] and "reprompt" not in start["response"]
    first = show.send(token=token, args=["poll"])
    assert set(first["response"]) == {"directives"}
    cmd = directive(first)
    assert cmd["type"] == APL + ".ExecuteCommands" and cmd["token"] == token
    check, = cmd["commands"]
    assert check["delay"] > 0 and check["sequencer"] == "replyPoll"
    assert "foreground" in check["commands"][0]["when"]
    args = check["commands"][0]["arguments"]
    show.reply(q, "Sun & rain?")
    assert show.send(token=token, args=["poll"])["response"] == {}
    answer = show.send(token=token, args=args)
    assert speech(answer) == "Sun &amp; rain?" and answer["sessionAttributes"]["asked"]
    assert turns(answer)[-1]["answer"] == "Sun &amp; rain?"
    assert answer["response"]["shouldEndSession"] is False and "reprompt" not in answer["response"]
    assert not directive(answer)["document"]["onMount"]
    assert directive(answer)["document"]["settings"]["idleTimeout"] == 600000
    assert show.send(token=token, args=args)["response"] == {} and show.pending() == []
    again = show.send(token=directive(answer)["token"], args=["repeat"])
    assert speech(again) == speech(answer)
    ask = show.send(token=directive(again)["token"], args=["ask"])
    assert speech(ask) == show.handler.ASK and "reprompt" in ask["response"]
    assert show.queued() == []
    second = show.send(query="the forecast")
    assert turns(second)[0]["answer"] == "Sun &amp; rain?" and turns(second)[-1]["question"].endswith("forecast")


@pytest.mark.parametrize("other", [{"session": "old"}, {"new": True}, {"user": "two"}, {"app": "other"},
                                    {"device": "another"}, {"current": ""}, {"current": "old"}, {"version": None}])
def test_wrong_presentation_cannot_take_an_answer(show, other):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.reply(q, "Private")
    assert show.send(token=token, args=["poll"], **other)["response"] == {}
    assert show.pending()
    assert speech(show.send(token=token, args=["poll"])) == "Private"


@pytest.mark.parametrize("action", ["stop", "close", "cancel", "voice stop", "session end"])
def test_stopping_during_pending(show, action):
    token = directive(show.send())["token"]
    q, = show.queued()
    if action == "session end":
        show.send("SessionEndedRequest", viewport={})
    elif action in ("cancel", "voice stop"):
        result = show.send(name="AMAZON.CancelIntent" if action == "cancel" else "AMAZON.StopIntent", token=token)
        assert result["response"].get("shouldEndSession", True) is True and "reprompt" not in result["response"]
    else:
        done = show.send(token=token, args=[action])
        assert directive(done)["commands"] == [{"type": "Finish"}]
        assert done["response"]["shouldEndSession"]
    show.reply(q, "Late")
    assert show.send(token=token, args=["poll"])["response"] == {}
    if action in ("cancel", "stop"):
        assert show.queued()[0]["cancel"] == q["request_id"] and not show.pending()
    else:
        assert not show.queued() and speech(show.send(name="Continue_Intent")) == "Late"


def test_close_while_waiting_wins(show, monkeypatch):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.reply(q, "Late")
    lookup = show.handler._replies

    def race(*args):
        show.send(token=token, args=["close"])
        return lookup(*args)

    monkeypatch.setattr(show.handler, "_replies", race)
    assert show.send(token=token, args=["poll"])["response"] == {}
    assert show.pending()


@pytest.fixture
def clock(show, monkeypatch):
    # Move only the generated handler's clock, leaving the AWS emulator and its client alone.
    now = [int(time.time())]
    monkeypatch.setattr(show.handler, "time", types.SimpleNamespace(
        time=lambda: now[0], monotonic=time.monotonic, sleep=time.sleep))

    def advance(seconds):
        now[0] += seconds

    return advance


def assert_silent_wait(result):
    assert set(result["response"]) == {"directives"}
    assert turns(result)[-1]["answer"] == ""
    assert directive(result)["document"]["onMount"][0]["sequencer"] == "replyPoll"


@pytest.mark.parametrize("minutes, seconds", [(1, 57), (10, 121), (10, 315), (10, 598), (20, 740)])
def test_late_answer_once_then_listen_in_the_same_conversation(show, clock, minutes, seconds):
    show.handler.IDLE_MINUTES = minutes
    result = show.send(new=True)
    assert_silent_wait(result)
    assert directive(result)["document"]["settings"]["idleTimeout"] == minutes * 60000
    token = directive(result)["token"]
    q, = show.queued()
    assert q["expires_at"] == show.handler.time.time() + 300
    clock(seconds)
    show.reply(q, "Sunny.")
    ready = show.send(token=token, args=["poll"])
    assert speech(ready) == "Sunny." and not show.pending()
    assert ready["response"]["shouldEndSession"] is False and "reprompt" not in ready["response"]
    assert turns(ready)[-1]["answer"] == "Sunny."
    assert not directive(ready)["document"]["onMount"]
    assert show.send(token=token, args=["poll"])["response"] == {}
    follow = show.send(query="the forecast", token=directive(ready)["token"], attributes=ready["sessionAttributes"])
    assert_silent_wait(follow)
    next_q, = show.queued()
    assert q["conversation_id"] == next_q["conversation_id"]
    assert [t["answer"] for t in turns(follow)] == ["Sunny.", ""]


def test_foreground_checks_back_off_without_refreshing_render_or_deadline(show, clock):
    start = show.send()
    token = directive(start)["token"]
    cmd = directive(start)["document"]["onMount"][0]
    q, = show.queued()
    until = show.handler.time.time() + 600
    delays = []
    for step in range(1, 120):
        delays.append(cmd["delay"])
        assert 1500 <= cmd["delay"] <= 8000 and cmd["sequencer"] == "replyPoll"
        event, = cmd["commands"]
        assert event["when"] == "${displayState == 'foreground'}"
        clock(cmd["delay"] / 1000)
        show.aws.calls.clear()
        result = show.send(token=token, args=event["arguments"])
        assert show.aws.calls.count("BatchGetItem") == 1
        assert not show.queued()
        if not result["response"]:
            break
        assert set(result["response"]) == {"directives"}
        update = directive(result)
        assert update["type"] == APL + ".ExecuteCommands" and update["token"] == token
        cmd, = update["commands"]
        assert cmd["commands"][0]["arguments"] == ["poll", step]
        assert show.handler.Pending("shared").screen["until"] == until
    assert 36 < step < 120 and max(delays) > min(delays)
    assert 0 < until - show.handler.time.time() <= 2
    show.reply(q, "Later.")
    clock(2)
    assert show.send(token=token, args=event["arguments"])["response"] == {}
    assert show.pending() and speech(show.send(name="Continue_Intent")) == "Later."


@pytest.mark.parametrize("minutes", [1, 10, 60])
def test_screen_expiry_does_not_claim_or_announce_a_reply(show, clock, minutes):
    show.handler.IDLE_MINUTES = minutes
    token = directive(show.send())["token"]
    q, = show.queued()
    clock(minutes * 60)
    show.reply(q, "Late.")
    show.aws.calls.clear()
    assert show.send(token=token, args=["poll"])["response"] == {}
    assert show.aws.calls == ["GetItem"]


def test_expiry_during_lookup_blocks_speech(show, clock, monkeypatch):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.reply(q, "Late.")
    lookup = show.handler._replies

    def race(*args):
        clock(600)
        return lookup(*args)

    monkeypatch.setattr(show.handler, "_replies", race)
    assert show.send(token=token, args=["poll"])["response"] == {}
    assert show.pending()


@pytest.mark.parametrize("launch", [True, False])
def test_pending_reopen_is_silent_even_after_queue_expiry(show, clock, launch):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.send(token=token, args=["close"])
    clock(350)
    resumed = show.send("LaunchRequest" if launch else "IntentRequest", name="Continue_Intent", new=True)
    assert_silent_wait(resumed)
    assert not show.queued() and show.pending()
    show.reply(q, "Ready.")
    assert speech(show.send(token=directive(resumed)["token"], args=["poll"])) == "Ready."


def test_active_target_survives_unread_retention_during_a_reopened_wait(show, clock):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.send(token=token, args=["close"])
    clock(3500)
    resumed = show.send("LaunchRequest", new=True)
    assert_silent_wait(resumed)
    clock(150)
    show.reply(q, "Done.")
    assert speech(show.send(token=directive(resumed)["token"], args=["poll"])) == "Done."


def test_ready_answer_and_message_during_wait_do_not_prompt(show):
    show.send(query="the time")
    first, = show.queued()
    show.send(query="the weather")
    latest, = show.queued()
    show.reply(first, "Noon.")
    show.aws.dynamodb.Table(show.table).put_item(Item={
        "request_id": show.handler.INBOX, "messages": [{"id": "a", "text": "Delivery complete."}]})
    result = show.send(name="Continue_Intent")
    assert speech(result) == "You asked: what's the time. Noon.\nYou have a message.\nDelivery complete."
    assert "reprompt" not in result["response"] and "shouldEndSession" not in result["response"]
    assert [t["answer"] for t in turns(result)] == ["Noon.", "You have a message.<br>Delivery complete.", ""]
    token = directive(result)["token"]
    show.reply(latest, "Sunny.")
    done = show.send(token=token, args=["poll"])
    assert speech(done) == "Sunny." and done["response"]["shouldEndSession"] is False
    assert not show.pending() and not show.queued()


def test_ready_latest_does_not_announce_older_pending_question(show):
    show.send(query="the time")
    first, = show.queued()
    show.send(query="the weather")
    latest, = show.queued()
    show.reply(latest, "Sunny.")
    result = show.send(name="Continue_Intent")
    assert speech(result) == "Sunny." and result["response"]["shouldEndSession"] is False
    assert "reprompt" not in result["response"] and not directive(result)["document"]["onMount"]
    show.reply(first, "Noon.")
    assert speech(show.send(name="Continue_Intent")) == "Noon."


def test_expired_job_closes_silently_and_cannot_poll_again(show):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.reply(q, "", error="expired")
    result = show.send(token=token, args=["poll"])
    assert set(result["response"]) == {"shouldEndSession", "directives"}
    assert result["response"]["shouldEndSession"] and directive(result)["commands"] == [{"type": "Finish"}]
    assert not show.pending() and show.send(token=token, args=["poll"])["response"] == {}


def test_other_terminal_error_has_no_listening_window(show):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.reply(q, "", error="interrupted")
    result = show.send(token=token, args=["poll"])
    assert speech(result) == show.handler.FAILED["interrupted"]
    assert "shouldEndSession" not in result["response"] and "reprompt" not in result["response"]
    assert not directive(result)["document"]["onMount"] and not show.pending()


def test_unrelated_reply_never_spoken_by_timer(show):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.reply(q, "Other", conversation="unrelated")
    assert show.send(token=token, args=["poll"])["response"] == {} and show.pending()


def test_long_untrusted_text_and_quick_answer(show, caplog):
    show.handler.WAIT_SECONDS = 1
    text = "Private <break/> ${evil} & \x01 " + "🐾" * 10000
    show.gateway(text)
    result = show.send(query="<bad> & ${query}", new=True)
    response = result["response"]
    ssml = response["outputSpeech"]["ssml"]
    assert ElementTree.fromstring(ssml).tag == "speak" and "<break" not in ssml
    assert len(ssml.encode("utf-16-le")) <= 16000
    card = response.get("card", {})
    assert len((card.get("title", "") + card.get("content", "")).encode("utf-16-le")) <= 16000
    assert "Private" in turns(result)[-1]["answer"] and "&lt;bad&gt;" in turns(result)[-1]["question"]
    assert "Private" not in caplog.text and "evil" not in json.dumps(directive(result)["document"])
    assert response["shouldEndSession"] is False and "reprompt" not in response and not show.pending()


def test_unavailable_renderer_retains_voice_and_pending(show, monkeypatch):
    def broken(**kwargs):
        raise ValueError("private")

    monkeypatch.setattr(show.handler, "apl_directive", broken)
    result = show.send()
    assert speech(result) == show.handler.WORKING and "reprompt" in result["response"] and show.pending()


@pytest.mark.parametrize("new", [True, False])
def test_fast_statement_listens_once_then_silence(show, new):
    show.handler.WAIT_SECONDS = 1
    show.gateway("Sunny.")
    result = show.send(new=new)
    assert speech(result) == "Sunny."
    assert result["response"]["shouldEndSession"] is False and "reprompt" not in result["response"]
    assert not directive(result)["document"]["onMount"]
    token = directive(result)["token"]
    assert show.send("SessionEndedRequest", token=token)["response"] == {}
    assert show.send(token=token, args=["repeat"])["response"] == {}
    assert show.queued() == []


@pytest.mark.parametrize("answer, intent, expected", [
    ("Sunny.", "Say_Whats", "what's the forecast"),
    ("Shall I continue?", "AMAZON.YesIntent", "yes"),
])
def test_delayed_followup_uses_same_conversation_without_another_tap(show, answer, intent, expected):
    start = show.send(new=True)
    q, = show.queued()
    show.reply(q, answer)
    token = directive(start)["token"]
    result = show.send(token=token, args=["poll"])
    assert speech(result) == answer
    assert result["response"]["shouldEndSession"] is False and "reprompt" not in result["response"]
    assert directive(result)["type"] == APL + ".RenderDocument" and not directive(result)["document"]["onMount"]
    assert show.send(token=token, args=["poll"])["response"] == {}
    follow = show.send(name=intent, query="the forecast", token=directive(result)["token"],
                       attributes=result["sessionAttributes"])
    next_q, = show.queued()
    assert next_q["text"] == expected and q["conversation_id"] == next_q["conversation_id"]
    assert [turn["answer"] for turn in turns(follow)] == [answer, ""]
    assert "shouldEndSession" not in follow["response"] and "reprompt" not in follow["response"]
    show.reply(next_q, "Dry.")
    final = show.send(token=directive(follow)["token"], args=["poll"])
    assert speech(final) == "Dry." and final["response"]["shouldEndSession"] is False
    assert "reprompt" not in final["response"] and not show.pending()
    assert all(cmd["type"] == "ScrollToComponent" for cmd in directive(final)["document"]["onMount"])


def test_fast_failure_does_not_listen(show):
    show.handler.WAIT_SECONDS = 1
    show.gateway(error="cancelled")
    result = show.send()
    assert speech(result) == show.handler.FAILED["cancelled"]
    assert "shouldEndSession" not in result["response"] and "reprompt" not in result["response"]


def test_expired_on_relaunch_does_not_add_a_status_turn(show):
    show.send()
    q, = show.queued()
    show.reply(q, "", error="expired")
    result = show.send("LaunchRequest", new=True)
    assert set(result["response"]) == {"directives"}
    assert not turns(result) and not directive(result)["document"]["onMount"] and not show.pending()


def test_voice_only_keeps_both_wait_prompts(show, clock):
    start = show.send(version=None)
    assert speech(start) == show.handler.WORKING and "reprompt" in start["response"]
    clock(301)
    later = show.send(version=None, name="Continue_Intent")
    assert speech(later) == show.handler.NO_ANSWER_YET and "reprompt" in later["response"]
    assert "directives" not in later["response"]


@pytest.mark.parametrize("width", [960, 1024, 1280, 1920])
def test_action_rows_share_a_centerline_without_clipping(show, width):
    """Measure the viewport units emitted by the generated Lambda, including the peak animated height."""
    scale = width / 1024

    def pixels(value):
        assert value.endswith("vw")
        return float(value[:-2]) * width / 100

    def layout(history, thinking=False):
        doc = show.handler.apl_directive(token="layout", turns=history, thinking=thinking, poll_ms=1500)["document"]
        root, = doc["mainTemplate"]["items"]
        body, row = root["items"][-2:]
        assert body["grow"] == 1 and row["alignItems"] == "center"
        if history:
            assert body["type"] == "ScrollView" and body["height"] == 0
        if len(history) > 1:
            assert doc["onMount"][-1] == {"type": "ScrollToComponent", "componentId": "turn1", "align": "first"}
        height = pixels(row["height"])
        center = pixels(root["paddingBottom"]) + height / 2
        assert center == pytest.approx(53 * scale, abs=0.02)
        return row["items"], height, center

    reply = {"question": "When?", "answer": "Today."}
    for history, labels in [([], ["Ask a question"]), ([reply], ["Repeat", "Ask another"])]:
        buttons, height, _ = layout(history)
        assert [b["accessibilityLabel"] for b in buttons] == labels
        assert height == pytest.approx(66 * scale, abs=0.02)
        assert all(pixels(b["height"]) == height for b in buttons)

    for previous in ([], [reply]):
        (wave, label, stop), height, center = layout([*previous, {"question": "What time?"}], thinking=True)
        assert height == pytest.approx(94 * scale, abs=0.02)
        assert label["text"] == "Thinking…" and stop["accessibilityLabel"] == "Stop"
        assert pixels(stop["height"]) == pytest.approx(72 * scale, abs=0.02)
        assert center - pixels(stop["height"]) / 2 == pytest.approx(17 * scale, abs=0.03)
        assert wave["alignItems"] == "center"
        peak = max(pixels(bar["h"]) * max(1, bar["scale"]) for bar in wave["data"])
        assert peak < height and center - peak / 2 == pytest.approx(11.5 * scale, abs=0.03)
