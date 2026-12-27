"""Exercise the deployed index.py with real renderer, fake Alexa events and local AWS."""

import json
import time
import types
import uuid
from xml.etree import ElementTree

import pytest

from test_alexa import ELICIT, SKILL, Context, checked, load, speech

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
        return checked(result)

    def answer(question, text, *, conversation=None, error=None):
        skill.aws.dynamodb.Table(skill.table).put_item(Item={
            "request_id": question["request_id"], "conversation_id": conversation or question["conversation_id"],
            "text": text, "status": "error" if error else "ok", "error": {"code": error}})

    skill.send, skill.reply = send, answer
    return skill


def directive(result):
    only, = [one for one in result["response"]["directives"] if one != ELICIT]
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
    assert result["response"]["directives"] == [ELICIT]
    assert len(show.queued()) == 1


def assert_listening(result, *, screen=False):
    response = result["response"]
    assert set(response) == {"outputSpeech", "shouldEndSession", "directives"}
    assert [one["type"] for one in response["directives"]] == (
        [APL + ".RenderDocument"] if screen else []) + ["Dialog.ElicitSlot"]
    assert response["shouldEndSession"] is False
    assert response["outputSpeech"]["type"] == "SSML"
    prompt = ElementTree.fromstring(response["outputSpeech"]["ssml"])
    assert prompt.tag == "speak" and not "".join(prompt.itertext()).strip()
    cue, = prompt
    assert cue.tag == "audio" and cue.attrib == {"src": "soundbank://soundlibrary/computers/beeps_tones/beeps_tones_06"}


def test_plain_voice_launch_listens_once_without_a_greeting(show):
    assert_listening(show.send("LaunchRequest", version=None, new=True))
    assert not show.queued()


def test_launch_and_completed_checks_are_quiet(show):
    r = show.send("LaunchRequest", version="2024.3", new=True)
    assert_listening(r, screen=True)
    assert turns(r) == []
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
    again = show.send(token=directive(answer)["token"], args=["repeat", "r0"])
    assert speech(again) == speech(answer)
    assert set(again["response"]) == {"outputSpeech"}
    ask = show.send(token=directive(answer)["token"], args=["ask"])
    assert_listening(ask)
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
    elif action == "stop":
        ready = show.send(token=token, args=["stop"])
        assert set(ready["response"]) == {"directives"}
        assert not turns(ready) and not directive(ready)["document"]["onMount"]
        fresh = directive(ready)["token"]
        assert fresh != token
        assert_listening(show.send(token=fresh, args=["ask"]))
        assert show.send(token=token, args=["stop"])["response"] == {}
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
        cancel, = show.queued()
        assert cancel["cancel"] == q["request_id"] and not show.pending()
        assert_listening(show.send("LaunchRequest", new=True), screen=True)
    else:
        assert not show.queued() and speech(show.send(name="Continue_Intent")) == "Late"


@pytest.mark.parametrize("action", ["stop", "close"])
def test_tap_while_answer_is_being_read_wins(show, monkeypatch, action):
    token = directive(show.send())["token"]
    q, = show.queued()
    show.reply(q, "Late")
    lookup = show.handler._replies

    def race(*args):
        show.send(token=token, args=[action])
        return lookup(*args)

    monkeypatch.setattr(show.handler, "_replies", race)
    assert show.send(token=token, args=["poll"])["response"] == {}
    assert bool(show.pending()) == (action == "close")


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
    assert show.send(token=token, args=["repeat", "r0"])["response"] == {}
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
    assert later["response"]["directives"] == [ELICIT]


def complete(show, text):
    pending = show.send()
    question, = show.queued()
    show.reply(question, text)
    return show.send(token=directive(pending)["token"], args=["poll"])


def test_waveform_cancels_only_current_turn_and_restores_controls(show):
    complete(show, "Earlier")
    show.send(query="the time")
    older, = show.queued()
    token = directive(show.send(query="the forecast"))["token"]
    target, = show.queued()
    ready = show.send(token=token, args=["stop"], attributes={"told": "News"})
    assert set(ready["response"]) == {"directives"}
    assert ready["sessionAttributes"] == {"told": "News"}
    prior, = turns(ready)
    assert prior["answer"] == "Earlier"
    assert not directive(ready)["document"]["onMount"]
    assert show.pending() == ["what's the time"]
    cancel, = show.queued()
    assert cancel["cancel"] == target["request_id"]
    show.reply(target, "Too late")
    fresh = directive(ready)["token"]
    for stale in (token, fresh):
        assert show.send(token=stale, args=["poll"])["response"] == {}
    assert speech(show.send(token=fresh, args=["repeat", prior["ref"]])) == "Earlier"
    assert_listening(show.send(token=fresh, args=["ask"]))
    show.reply(older, "Noon")
    assert speech(show.send(name="Continue_Intent")) == "Noon"
    assert not show.pending() and not show.queued()


def test_header_ask_on_welcome_and_ready_is_scoped_and_listens(show):
    result = show.send("LaunchRequest", new=True)
    token = directive(result)["token"]
    ask = show.send(token=token, args=["ask"], request_id="tap")
    assert_listening(ask)
    assert show.send(token=token, args=["ask"], request_id="tap")["response"] == {}
    assert show.send(token=token, args=["stop"])["response"] == {}
    ready = complete(show, "Ready")
    assert show.send(token=token, args=["ask"])["response"] == {}
    ask = show.send(token=directive(ready)["token"], args=["ask"], attributes={"asked": True})
    assert_listening(ask)
    assert ask["sessionAttributes"] == {"asked": True}
    assert not show.queued()


def test_unclear_replies_keep_the_screen_and_close_the_microphone(show):
    ready = complete(show, "Shall I?")
    attributes = ready["sessionAttributes"]
    for _ in range(show.handler.MAX_MISSES):
        miss = show.send(name="AMAZON.FallbackIntent", query=None, attributes=attributes)
        assert_listening(miss, screen=True)
        assert [t["answer"] for t in turns(miss)] == ["Shall I?"]
        attributes = miss["sessionAttributes"]
    quiet = show.send(name="AMAZON.FallbackIntent", query=None, attributes=attributes)
    assert set(quiet["response"]) == {"directives"} and [t["answer"] for t in turns(quiet)] == ["Shall I?"]
    assert quiet["sessionAttributes"] == {"asked": True}
    # A tap is a fresh start.
    ask = show.send(token=directive(quiet)["token"], args=["ask"], attributes={"asked": True, "missed": 2})
    assert_listening(ask)
    assert ask["sessionAttributes"] == {"asked": True} and not show.queued()


def test_message_specific_replay_does_not_remount_or_dispatch(show, clock):
    previous = complete(show, "First & <b>only</b>\nmore")
    ready = complete(show, "Second")
    token = directive(ready)["token"]
    first, second = turns(ready)
    assert first["answer"] == "First &amp; &lt;b&gt;only&lt;/b&gt;<br>more"
    args = ["repeat", first["ref"]]
    assert show.send(token=directive(previous)["token"], args=args)["response"] == {}
    for other in ({"session": "old"}, {"user": "two"}, {"current": "old"}, {"device": "other"}, {"new": True}):
        assert show.send(token=token, args=args, **other)["response"] == {}
    for bad in ([], ["repeat"], ["repeat", -1], ["repeat", True], ["repeat", "r01"], ["repeat", "r2"],
                ["repeat", "say this"], ["repeat", {"ref": "r0"}], [*args, "extra"], ["ask", "r1"], ["stop"]):
        assert show.send(token=token, args=bad)["response"] == {}
    state = show.handler.Pending("shared")
    replay = show.send(token=token, args=args, request_id="once", attributes={"asked": True})
    assert speech(replay) == "First &amp; &lt;b&gt;only&lt;/b&gt;\nmore"
    assert replay["sessionAttributes"] == {"asked": True}
    assert set(replay["response"]) == {"outputSpeech"}
    assert show.send(token=token, args=args, request_id="once")["response"] == {}
    assert speech(show.send(token=token, args=["repeat", second["ref"]])) == "Second"
    assert show.handler.Pending("shared").revision == state.revision
    clock(600)
    assert show.send(token=token, args=args)["response"] == {}
    assert show.send(token=token, args=["ask"])["response"] == {}
    assert not show.queued() and not show.pending()


def test_replay_references_survive_pruning_and_display_truncation(show):
    # Force removal of preceding rows, then clipping within the remaining answer.
    state = show.handler.Pending("shared")
    owner = show.handler._owner({"context": {"System": {"device": {"deviceId": "hub"}}},
                                 "session": {"sessionId": "open"}}, SKILL, "one")
    text = "🐾" * 7400
    history = [{"question": "Before", "answer": "Hidden"}, {"question": "Next", "answer": text}]
    result = show.handler._show(state, owner, history, show.handler._say(text, card=text), [])
    visible, = turns(result)
    assert visible["ref"] == "r1" and visible["answer"].endswith("…")
    assert len(json.dumps(result).encode()) <= 118000
    token = directive(result)["token"]
    assert show.send(token=token, args=["repeat", "r0"])["response"] == {}
    replay = show.send(token=token, args=["repeat", visible["ref"]])
    assert speech(replay) == speech(result) and "…" not in speech(replay)
    assert not show.queued()


def test_replay_while_pending_keeps_next_poll_and_original_deadline(show, clock):
    complete(show, "Earlier")
    pending = show.send(query="next")
    question, = show.queued()
    token = directive(pending)["token"]
    poll = directive(show.send(token=token, args=["poll"]))["commands"][0]
    state = show.handler.Pending("shared")
    clock(17)
    for invalid in (["ask"], ["repeat", "r1"], ["poll", True], ["poll", 1.0]):
        assert show.send(token=token, args=invalid)["response"] == {}
    replay = show.send(token=token, args=["repeat", turns(pending)[0]["ref"]])
    assert speech(replay) == "Earlier" and set(replay["response"]) == {"outputSpeech"}
    current = show.handler.Pending("shared")
    assert current.revision == state.revision and current.screen == state.screen
    assert current.questions == state.questions and not show.queued()
    show.reply(question, "New")
    args = poll["commands"][0]["arguments"]
    done = show.send(token=token, args=args)
    assert speech(done) == "New" and done["response"]["shouldEndSession"] is False
    assert [t["answer"] for t in turns(done)] == ["Earlier", "New"]
    assert show.send(token=token, args=args)["response"] == {} and not show.pending()


@pytest.mark.parametrize("action", ["stop", "close"])
def test_tap_wins_over_concurrent_empty_poll(show, monkeypatch, action):
    token = directive(show.send())["token"]
    question, = show.queued()
    save = show.handler.Pending.save

    def race(state, questions, screen=None):
        monkeypatch.setattr(show.handler.Pending, "save", save)
        next_poll = directive(show.send(token=token, args=["poll"]))
        assert next_poll["commands"][0]["commands"][0]["arguments"] == ["poll", 1]
        save(state, questions, screen)

    monkeypatch.setattr(show.handler.Pending, "save", race)
    result = show.send(token=token, args=[action])
    if action == "close":
        assert directive(result)["commands"] == [{"type": "Finish"}]
        assert result["response"]["shouldEndSession"] is True
    else:
        assert set(result["response"]) == {"directives"} and not turns(result)
        assert_listening(show.send(token=directive(result)["token"], args=["ask"]))
    show.reply(question, "Too late")
    assert show.send(token=token, args=["poll", 1])["response"] == {}
    assert bool(show.pending()) == (action == "close")
    assert [item["cancel"] for item in show.queued()] == ([question["request_id"]] if action == "stop" else [])


def test_close_during_replay_claim_suppresses_speech(show, monkeypatch):
    token = directive(complete(show, "Earlier"))["token"]
    claim = show.handler._claim

    def race(request_id):
        claim(request_id)
        show.send(token=token, args=["close"])

    monkeypatch.setattr(show.handler, "_claim", race)
    assert show.send(token=token, args=["repeat", "r0"])["response"] == {}


@pytest.mark.parametrize("width", [960, 1024, 1280, 1920])
def test_transcript_reclaims_footer_and_wave_is_centered_without_clipping(show, width):
    scale = width / 1024

    def pixels(value):
        assert value.endswith("vw")
        return float(value[:-2]) * scale * 1024 / 100

    reply = {"question": "When?", "answer": "Today."}
    for thinking in (False, True):
        history = [reply, {"question": "Next?"}] if thinking else [reply]
        doc = show.handler.apl_directive(token="layout", turns=history, thinking=thinking, poll_ms=1500)["document"]
        root, = doc["mainTemplate"]["items"]
        header, divider, body, *footer = root["items"]
        assert body["type"] == "ScrollView" and body["grow"] == 1 and body["height"] == 0
        icon, answer = body["item"]["items"][0]["items"][1]["items"]
        assert pixels(icon["width"]) == pixels(icon["height"]) == pytest.approx(60 * scale, abs=0.03)
        assert pixels(icon["width"]) + pixels(answer["spacing"]) == pytest.approx(62 * scale, abs=0.03)
        assert pixels(answer["width"]) == pytest.approx(860 * scale, abs=0.03)
        if not thinking:
            assert footer == [] and pixels(root["paddingBottom"]) == pytest.approx(20 * scale, abs=0.02)
            continue
        assert doc["onMount"][-1] == {"type": "ScrollToComponent", "componentId": "turn1", "align": "first"}
        stop, = footer
        assert stop["accessibilityLabel"] == "Stop waiting" and stop["alignSelf"] == "center"
        height = pixels(stop["height"])
        center = pixels(root["paddingBottom"]) + height / 2
        assert height == pytest.approx(94 * scale, abs=0.02) and center == pytest.approx(53 * scale, abs=0.02)
        box = stop["item"]
        assert box["justifyContent"] == box["alignItems"] == "center"
        left = pixels(root["paddingLeft"]) + pixels(box["paddingLeft"])
        assert left == pytest.approx(pixels(root["paddingRight"]), abs=0.03)
        wave, = box["items"]
        bar, = wave["items"]
        assert pixels(bar["width"]) * 20 + pixels(bar["spacing"]) * 19 < pixels(stop["width"])
        peak = max(pixels(bar["h"]) * max(1, bar["scale"]) for bar in wave["data"])
        assert peak < height and center - peak / 2 == pytest.approx(11.5 * scale, abs=0.03)
