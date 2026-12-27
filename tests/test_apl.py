"""Offline checks on the exact native document sent to Alexa."""

import json

import pytest
from conftest import ROOT

from alexa.apl import apl_directive


def nodes(tree, kind):
    if isinstance(tree, dict):
        if tree.get("type") == kind:
            yield tree
        for child in tree.values():
            yield from nodes(child, kind)
    elif isinstance(tree, list):
        for child in tree:
            yield from nodes(child, kind)


def events(tree):
    return [command["arguments"] for command in nodes(tree, "SendEvent")]


def test_ready_and_inline_build():
    source = (ROOT / "alexa" / "apl.py").read_text()
    compile("handler_code_above = True\n" + source, "handler.py", "exec")
    directive = apl_directive(token="new", turns=[])
    assert directive["type"] == "Alexa.Presentation.APL.RenderDocument"
    assert directive["token"] == "new"
    assert directive["datasources"]["conversation"] == {"title": "Assistant", "turns": []}
    doc = directive["document"]
    assert (doc["type"], doc["version"], doc["background"]) == ("APL", "1.8", "#07182f")
    assert doc["settings"]["idleTimeout"] == 600000
    assert doc["mainTemplate"]["parameters"] == ["conversation"]
    mark, = (c for c in nodes(doc, "Container") if c.get("data"))
    assert [bar["color"] for bar in mark["data"]] == ["#468bff", "#56bfff", "#88edff", "#63cfff", "#449aff"]
    assert any("localTime" in t["text"] for t in nodes(doc, "Text"))
    assert events(doc) == [["ask"], ["close"], ["ask"]]
    assert not list(nodes(doc, "AnimateItem"))


def test_plain_text_stays_in_data_and_long_turns_scroll():
    literal = "price ${2+2} & <b>hello</b>\r\n你好"
    long = "more words " * 600
    turns = [{"answer": "First"}, {"question": literal, "answer": long}]
    directive = apl_directive(token="reply", turns=turns, title="<D & D>", idle_minutes=2, poll_ms=500)
    assert directive["datasources"]["conversation"] == {
        "title": "&lt;D &amp; D&gt;",
        "turns": [{"question": "", "answer": "First", "current": False, "ref": "r0"},
                  {"question": "price ${2+2} &amp; &lt;b&gt;hello&lt;/b&gt;<br>你好", "answer": long, "current": True, "ref": "r1"}]}
    assert turns[1] == {"question": literal, "answer": long}
    doc = directive["document"]
    assert "${2+2}" not in json.dumps(doc)
    assert doc["settings"]["idleTimeout"] == 120000
    scroll, = nodes(doc, "ScrollView")
    assert scroll["item"]["data"] == "${conversation.turns}"
    bubble, = (frame for frame in nodes(scroll, "Frame") if frame.get("alignSelf") == "end")
    assert bubble["height"] == "auto"
    assert events(scroll) == [["repeat", "${replyRef}"]]
    assert all("maxLines" not in text for text in nodes(scroll, "Text"))
    assert doc["onMount"] == [{"type": "ScrollToComponent", "componentId": "turn1", "align": "first"}]
    assert events(doc) == [["ask"], ["close"], ["repeat", "${replyRef}"]]
    assert not list(nodes(doc, "AnimateItem"))
    assert "Thinking" not in json.dumps(doc)


def test_one_foreground_poll_independent_of_animation_and_cancelled_by_stop_or_close():
    turns = [{"question": "First?", "answer": "Yes."}, {"question": "Next?", "answer": ""}]
    doc = apl_directive(token="pending", turns=turns, thinking=True, poll_ms=2100)["document"]
    poll, scroll = doc["onMount"]
    assert scroll["type"] == "ScrollToComponent"
    assert poll["type"] == "Sequential" and poll["delay"] == 2100
    assert poll.get("repeatCount", 0) == 0 and "when" not in poll
    assert poll["commands"] == [{"type": "SendEvent", "when": "${displayState == 'foreground'}",
                                 "arguments": ["poll"]}]
    assert events(doc).count(["poll"]) == 1
    assert poll["sequencer"] not in ("", "MAIN")
    close, replay, stop = nodes(doc, "TouchWrapper")
    assert replay["onPress"] == [{"type": "SendEvent", "arguments": ["repeat", "${replyRef}"]}]
    for button, event in [(close, "close"), (stop, "stop")]:
        assert button["onPress"] == [{"type": "Idle", "sequencer": poll["sequencer"]},
                                     {"type": "SendEvent", "arguments": [event]}]
    assert not any(t["text"] in ("Thinking…", "Stop") for t in nodes(doc, "Text"))
    assert not list(nodes(stop, "Text"))
    assert events(stop) == [["stop"]] and ["ask"] not in events(doc)
    wave, = (c for c in nodes(doc, "Container") if len(c.get("data", [])) == 20)
    animation, = nodes(wave, "AnimateItem")
    assert animation["sequencer"] == "wave${index}" and animation["sequencer"] != poll["sequencer"]
    assert animation["repeatMode"] == "reverse" and animation["delay"] == "${index * 40}"
    assert len({bar["color"] for bar in wave["data"]}) == 20
    assert wave["data"][8]["color"] == "#a1f5ff"
    for i, bar in enumerate(wave["data"]):
        duration = (bar["repeats"] + 1) * bar["ms"] + 40 * i
        assert 600000 - bar["ms"] < duration <= 600000
    assert "https:" not in json.dumps(doc)


@pytest.mark.parametrize("delay", [0, -1])
def test_no_poll_without_positive_delay(delay):
    doc = apl_directive(token="pending", turns=[], thinking=True, poll_ms=delay)["document"]
    assert events(doc) == [["close"], ["stop"]]
    assert not doc["onMount"]


@pytest.mark.parametrize("thinking", [False, True])
def test_response_size_includes_card_speech_and_session(thinking):
    answer = "x < y & z. " * 650
    turns = [{"question": "First?", "answer": answer}, {"question": "Again?", "answer": "" if thinking else answer}]
    directive = apl_directive(token="x" * 128, turns=turns, thinking=thinking, poll_ms=1300)
    response = {"version": "1.0", "sessionAttributes": {"turns": turns}, "response": {
        "outputSpeech": {"type": "PlainText", "text": answer},
        "card": {"type": "Simple", "title": "Assistant", "content": answer},
        "directives": [directive], "shouldEndSession": False}}
    assert len(json.dumps(response).encode()) < 120000
    assert json.loads(json.dumps(response)) == response


@pytest.mark.parametrize("thinking", [False, True])
def test_all_user_bubbles_share_the_same_style_and_replay_uses_the_outer_binding(thinking):
    turns = [{"question": "First?", "answer": "Yesterday."},
             {"question": "Two lines\nof text", "answer": "" if thinking else "Today."}]
    directive = apl_directive(token="screen", turns=turns, thinking=thinking)
    data = directive["datasources"]["conversation"]["turns"]
    assert [t["current"] for t in data] == [False, True]
    assert [t["ref"] for t in data] == ["r0", "r1"]
    scroll, = nodes(directive["document"], "ScrollView")
    row, = scroll["item"]["items"]
    bubble, answer = row["items"]
    assert bubble["backgroundColor"] == "#1267d9" and bubble["alignSelf"] == "end"
    assert bubble["item"]["textAlign"] == "left" and bubble["item"]["color"] == "#ffffff"
    assert bubble["maxWidth"] == "94%" and bubble["paddingLeft"] == bubble["paddingRight"]
    assert answer["when"] == "${data.answer != ''}" and "backgroundColor" not in answer
    assert row["bind"] == [{"name": "replyRef", "value": "${data.ref}"}]
    icon, text = answer["items"]
    assert icon["accessibilityLabel"] == "Repeat this answer"
    assert icon["onPress"] == [{"type": "SendEvent", "arguments": ["repeat", "${replyRef}"]}]
    assert "onDown" not in icon and "onMove" not in icon
    assert icon["item"]["items"][0]["data"][0]["color"] == "#468bff"
    assert text["text"] == "${data.answer}" and text["shrink"] == 1


@pytest.mark.parametrize("history", [[], [{"question": "When?", "answer": "Today."}]])
def test_header_target_excludes_clock_space_and_close(history):
    doc = apl_directive(token="screen", turns=history)["document"]
    root, = doc["mainTemplate"]["items"]
    brand, spacer, clock, close = root["items"][0]["items"]
    logo, title = brand["item"]["items"]
    assert len(logo["data"]) == 5 and title["text"] == "${conversation.title}"
    assert events(brand) == [["ask"]] and "grow" not in brand and "grow" not in title
    assert brand["accessibilityLabel"] == "Ask another question"
    assert spacer["grow"] == 1 and "localTime" in clock["text"]
    assert events(close) == [["close"]] and close["accessibilityLabel"] == "Close"
    for tap in nodes(doc, "TouchWrapper"):
        style, = doc["styles"][tap["style"]]["values"]
        assert style["when"] == "${state.pressed}" and 0 < style["opacity"] < 1
    for button in ([close] if history else [close, root["items"][-1]]):
        label = button["item"]["item"]
        assert label["width"] == label["height"] == "100%"
        assert label["textAlign"] == label["textAlignVertical"] == "center"
