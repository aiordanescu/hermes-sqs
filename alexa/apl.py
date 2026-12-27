"""Native conversation screen. build.py also inserts this file verbatim into the skill."""

import html as _apl_html


def _apl_vw(n):
    """Scale the 1024-wide design with the display."""
    return f"{100 * n / 1024:.3f}vw"


def _apl_text(text, size, color="#ffffff", weight=500, **props):
    return dict(type="Text", text=text, fontFamily="Amazon Ember Display, sans-serif",
                fontSize=_apl_vw(size), color=color, fontWeight=weight, **props)


def _apl_row(*items, align="center", **props):
    return dict(type="Container", direction="row", alignItems=align, items=list(items), **props)


def _apl_wave(scale=1, *, timeout=0):
    # Inflate one Frame per bar locally. Each animation has its own sequencer so neither
    # touching the transcript nor waiting for a reply interrupts the other bars.
    u = _apl_vw
    heights = [17, 35, 48, 25, 36]
    colors = "468bff 56bfff 88edff 63cfff 449aff"
    bar = {"type": "Frame", "width": u(7 * scale), "height": "${data.h}", "borderRadius": u(3.5 * scale),
           "spacing": u((5 if timeout else 4) * scale), "backgroundColor": "${data.color}"}
    if timeout:
        heights = [9, 14, 26, 46, 32, 18, 31, 58, 83, 60, 36, 22, 40, 64, 47, 28, 16, 24, 15, 9]
        colors = ("2359be 2b70ed 3387ff 30a6ff 59cbff 5abfff 71daff 8ceaff a1f5ff 8deaff "
                  "63d0ff 41aeff 3994ff 3284ff 2977f4 256aeb 2265dc 235ccd 2053af 1b478f")
        bar["onMount"] = [{"type": "AnimateItem", "sequencer": "wave${index}", "delay": "${index * 40}",
                           "duration": "${data.ms}", "easing": "ease-in-out", "repeatMode": "reverse",
                           "repeatCount": "${data.repeats}", "value": [
                               {"property": "transform", "from": [{"scaleY": 1}], "to": [{"scaleY": "${data.scale}"}]},
                               {"property": "opacity", "from": 1, "to": 0.56}]}]
    bars = []
    for i, (h, color) in enumerate(zip(heights, colors.split())):
        item = {"h": u(h * scale), "color": "#" + color}
        if timeout:
            ms = 430 + i % 4 * 35
            item.update(ms=ms, repeats=max(1, (timeout - 40 * i) // ms - 1), scale=1.55 if h < 20 else 0.34)
        bars.append(item)
    return _apl_row(bar, data=bars)


def _apl_button(event, label, width, height, bg, fg, size, spacing=0):
    u = _apl_vw
    content = _apl_text(label, size, fg, 400 if event == "close" else 500, textAlign="center",
                        textAlignVertical="center", height="100%")
    if event == "stop":
        content = _apl_row({"type": "Frame", "width": u(19), "height": u(19), "borderRadius": u(4),
                            "backgroundColor": "#adddff"}, dict(content, spacing=u(18)),
                           justifyContent="center", height="100%")
    # Center across the whole pill. Stop's icon and intrinsic-width label share one row.
    content["width"] = "100%"
    # The tap deliberately cancels any outstanding one-shot poll. Ordinary scrolling does not.
    press = [{"type": "Idle", "sequencer": "replyPoll"}] if event in ("stop", "close") else []
    press.append({"type": "SendEvent", "arguments": [event]})
    return {"type": "TouchWrapper", "width": u(width), "height": u(height), "spacing": u(spacing),
            "accessibilityLabel": "Close" if event == "close" else label, "onPress": press,
            "item": {"type": "Frame", "width": "100%", "height": "100%", "backgroundColor": bg,
                      "borderRadius": u(height / 2), "item": content}}


def _apl_transcript():
    u = _apl_vw
    question = {"type": "Frame", "when": "${data.question != ''}", "alignSelf": "end",
                "width": "auto", "height": "auto", "maxWidth": "94%",
                "paddingLeft": u(28), "paddingRight": u(28), "paddingTop": u(16), "paddingBottom": u(16),
                "borderRadius": u(36), "borderBottomRightRadius": u(10),
                "backgroundColor": "${data.current ? '#1267d9' : '#173d74'}",
                "item": _apl_text("${data.question}", 31, "${data.current ? '#ffffff' : '#dceeff'}",
                                  textAlign="center")}
    answer = _apl_row(_apl_wave(0.76),
                      _apl_text("${data.answer}", 33, "${data.current ? '#ffffff' : '#d8e7ff'}",
                                "${data.current ? 500 : 400}", spacing=u(23), width=u(860), shrink=1, height="auto"),
                      when="${data.answer != ''}", spacing=u(26), align="start")
    turns = {"type": "Container", "width": "100%", "height": "auto", "paddingTop": u(26), "paddingBottom": u(10),
             "data": "${conversation.turns}", "items": [
                 {"type": "Container", "id": "turn${index}", "spacing": u(26), "items": [question, answer]}]}
    return {"type": "ScrollView", "width": "100%", "height": 0, "grow": 1, "item": turns}


def apl_directive(*, token, turns, thinking=False, idle_minutes=10, title="Assistant", poll_ms=0):
    """Return a RenderDocument directive. User text stays in data, never in APL expressions."""
    u = _apl_vw
    timeout = int(max(1, min(60, idle_minutes)) * 60000)

    def plain(text):
        text = text.replace("\r\n", "\n").replace("\r", "\n")
        return _apl_html.escape(text, quote=False).replace("\n", "<br>")

    history = [{"question": plain(t.get("question", "")), "answer": plain(t.get("answer", ""))}
               for t in turns if t.get("question") or t.get("answer")]
    for i, turn in enumerate(history):
        turn["current"] = i == len(history) - 1
    clock = "${Time.format('h:mm', localTime) + (Time.hours(localTime) >= 12 ? ' PM' : ' AM')}"
    header = _apl_row(_apl_wave(), _apl_text("${conversation.title}", 38, "#f5faff", 600,
                                             spacing=u(18), grow=1, shrink=1, maxLines=1),
                      _apl_text(clock, 28, "#c4d7f3", when="${localTime != null}"),
                      _apl_button("close", "×", 66, 66, "#173153", "#e4f4ff", 43, 34), height=u(115))
    body = _apl_transcript() if history else {"type": "Container", "grow": 1, "justifyContent": "center", "items": [
        _apl_text("How can I help?", 37, "#d8e7ff", textAlign="center")] if not thinking else []}
    # Anchor both rows to the reply buttons' center, leaving the rest to the transcript.
    button_height = 66
    row_height = 94 if thinking else button_height
    center_from_bottom = 20 + button_height / 2
    mount = []
    if thinking:
        if poll_ms > 0:
            # APL tests a command's when before its delay. Test visibility on the child instead.
            mount.append({"type": "Sequential", "sequencer": "replyPoll", "delay": int(poll_ms), "commands": [
                {"type": "SendEvent", "when": "${displayState == 'foreground'}", "arguments": ["poll"]}]})
        actions = _apl_row(_apl_wave(timeout=timeout), _apl_text("Thinking…", 37, "#92dbff", spacing=u(31), grow=1),
                           _apl_button("stop", "Stop", 172, 72, "#193960", "#e4f3ff", 28), height=u(row_height))
    else:
        buttons = []
        if history and history[-1]["answer"]:
            buttons.append(_apl_button("repeat", "Repeat", 266, button_height, "#a3ddff", "#091e3c", 27))
        buttons.append(_apl_button("ask", "Ask another" if history else "Ask a question",
                                   302, button_height, "#183963", "#edf6ff", 27, 20))
        actions = _apl_row(*buttons, paddingLeft=u(62), height=u(row_height))
    if len(history) > 1:
        mount.append({"type": "ScrollToComponent", "componentId": f"turn{len(history) - 1}", "align": "first"})
    divider = {"type": "Frame", "backgroundColor": "#1b3556", "width": "100%", "height": u(2)}
    root = {"type": "Container", "width": "100vw", "height": "100vh", "paddingLeft": u(50), "paddingRight": u(52),
            "paddingBottom": u(center_from_bottom - row_height / 2),
            "items": [header, divider, body, actions]}
    doc = {"type": "APL", "version": "1.8", "theme": "dark", "background": "#07182f",
           "settings": {"idleTimeout": timeout}, "onMount": mount,
           "mainTemplate": {"parameters": ["conversation"], "items": [root]}}
    return {"type": "Alexa.Presentation.APL.RenderDocument", "token": token, "document": doc,
            "datasources": {"conversation": {"title": plain(title), "turns": history}}}
