"""An OpenAI-compatible chat endpoint on 127.0.0.1: the only part of Hermes these tests replace.

The last user message carries a command in double brackets, e.g. ``[[say hello]]``.
"""

import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeModel:
    def __init__(self):
        self.turns = []  # commands of agent turns, in order of arrival
        self.requests = []
        model = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):
                self._json(200, {"object": "list", "data": [{"id": "fake", "object": "model"}]})

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                status, message = model.answer(body)
                if status != 200:
                    self._json(status, {"error": {"message": "fake failure", "type": "invalid_request_error"}})
                elif body.get("stream"):
                    self._stream(message)
                else:
                    self._json(200, {**self._head("chat.completion"), "choices": [{
                        "index": 0, "message": message, "finish_reason": self._reason(message)}]})

            def _head(self, kind):
                return {"id": "x", "object": kind, "created": 1, "model": "fake",
                        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}}

            def _reason(self, message):
                return "tool_calls" if message.get("tool_calls") else "stop"

            def _json(self, status, payload):
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _stream(self, message):
                delta = dict(message)
                if delta.get("tool_calls"):
                    delta["tool_calls"] = [{"index": i, **call} for i, call in enumerate(delta["tool_calls"])]
                chunks = [{"index": 0, "delta": delta, "finish_reason": None},
                          {"index": 0, "delta": {}, "finish_reason": self._reason(message)}]
                data = "".join(f"data: {json.dumps({**self._head('chat.completion.chunk'), 'choices': [c]})}\n\n"
                               for c in chunks) + "data: [DONE]\n\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Content-Length", str(len(data.encode())))
                self.end_headers()
                self.wfile.write(data.encode())

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self._server.server_port}/v1"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self):
        self._server.shutdown()

    def answer(self, body):
        if not body.get("tools"):  # titles and other side calls
            return 200, {"role": "assistant", "content": "Title"}
        self.requests.append(body)
        messages = body["messages"]
        last_user = max(i for i, m in enumerate(messages) if m["role"] == "user")
        commands = re.findall(r"(?:\[\[|::)(.*?)(?:\]\]|::)", json.dumps(messages[last_user]["content"]))
        name, _, rest = (commands[-1] if commands else "none").partition(" ")
        results = [m for m in messages[last_user + 1:] if m["role"] == "tool"]
        if not results:
            self.turns.append(f"{name} {rest}".strip())

        def say(text):
            return 200, {"role": "assistant", "content": text}

        def call(tool, arguments, text):
            return 200, {"role": "assistant", "content": text, "tool_calls": [
                {"id": "call_1", "type": "function", "function": {"name": tool, "arguments": json.dumps(arguments)}}]}

        if name == "say":
            return say(rest)
        if name == "slow":
            seconds, _, text = rest.partition(" ")
            time.sleep(float(seconds))
            return say(text)
        if name == "file":  # an answer that names a file which exists, and links an image
            return say(f"The report is at {rest} and the chart is ![chart](https://example.com/a.png) here.")
        if name == "history":
            users = [c for m in messages if m["role"] == "user"
                     for c in re.findall(r"\[\[(.*?)\]\]", json.dumps(m["content"]))]
            return say(" | ".join(users))
        if name == "run":  # interim text, then a tool, then the answer
            return say(f"Done: {results[-1]['content'][:2000]}") if results else call(
                "terminal", {"command": rest}, "Let me look at that first.")
        if name == "clarify":
            return say(f"Nobody answered: {results[-1]['content'][:500]}") if results else call(
                "clarify", {"questions": [{"question": "Which one?", "choices": ["a", "b"]}]}, "I need to ask.")
        if name == "delegate":  # the subagent's own model calls come here too, with ``rest`` as its command
            return say(f"Done: {results[-1]['content'][:4000]}") if results else call(
                "delegate_task", {"tasks": [{"goal": f"Answer this: ::{rest}::"}]}, "I will ask a subagent.")
        if name == "fail":
            return 400, None
        return say(f"no command in {last_user}")
