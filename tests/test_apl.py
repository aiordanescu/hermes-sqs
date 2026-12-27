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
    assert events(doc) == [["close"], ["ask"]]
    assert not list(nodes(doc, "AnimateItem"))


def test_plain_text_stays_in_data_and_long_turns_scroll():
    literal = "price ${2+2} & <b>hello</b>\r\n你好"
    long = "more words " * 600
    turns = [{"answer": "First"}, {"question": literal, "answer": long}]
    directive = apl_directive(token="reply", turns=turns, title="<D & D>", idle_minutes=2, poll_ms=500)
    assert directive["datasources"]["conversation"] == {
        "title": "&lt;D &amp; D&gt;",
        "turns": [{"question": "", "answer": "First", "current": False},
                  {"question": "price ${2+2} &amp; &lt;b&gt;hello&lt;/b&gt;<br>你好", "answer": long, "current": True}]}
    assert turns[1] == {"question": literal, "answer": long}
    doc = directive["document"]
    assert "${2+2}" not in json.dumps(doc)
    assert doc["settings"]["idleTimeout"] == 120000
    scroll, = nodes(doc, "ScrollView")
    assert scroll["item"]["data"] == "${conversation.turns}"
    bubble, = (frame for frame in nodes(scroll, "Frame") if frame.get("alignSelf") == "end")
    assert bubble["backgroundColor"] == "${data.current ? '#1267d9' : '#173d74'}"
    assert bubble["height"] == "auto"
    assert not events(scroll)
    assert all("maxLines" not in text for text in nodes(scroll, "Text"))
    assert doc["onMount"] == [{"type": "ScrollToComponent", "componentId": "turn1", "align": "first"}]
    assert events(doc) == [["close"], ["repeat"], ["ask"]]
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
    assert len(list(nodes(doc, "TouchWrapper"))) == 2
    for button, event in zip(nodes(doc, "TouchWrapper"), ["close", "stop"]):
        assert button["onPress"] == [{"type": "Idle", "sequencer": poll["sequencer"]},
                                     {"type": "SendEvent", "arguments": [event]}]
    assert any(t["text"] == "Thinking…" for t in nodes(doc, "Text"))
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


@pytest.mark.parametrize("turns, thinking, labels", [
    ([], False, ["×", "Ask a question"]),
    ([{"question": "When?", "answer": "Today."}], False, ["×", "Repeat", "Ask another"]),
    ([{"question": "When?"}], True, ["×", "Stop"]),
])
def test_labels_center_across_the_button(turns, thinking, labels):
    doc = apl_directive(token="screen", turns=turns, thinking=thinking)["document"]
    buttons = list(nodes(doc, "TouchWrapper"))
    assert len(buttons) == len(labels)
    for button, expected in zip(buttons, labels):
        frame = button["item"]
        content = frame["item"]
        assert content["width"] == content["height"] == frame["width"] == frame["height"] == "100%"
        if expected == "Stop":
            assert content["direction"] == "row" and content["justifyContent"] == content["alignItems"] == "center"
            icon, label = content["items"]
            assert icon["type"] == "Frame" and label.get("width", "auto") == "auto"
        else:
            label = content
        assert label["text"] == expected and label["textAlign"] == label["textAlignVertical"] == "center"
