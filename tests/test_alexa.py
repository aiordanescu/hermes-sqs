"""The Alexa Lambda against the fake AWS, and the files build.py writes. A thread plays the Hermes gateway."""

import hashlib
import importlib.util
import json
import logging
import threading
import time
from urllib.parse import parse_qs, urlsplit
from xml.etree import ElementTree

import pytest

from conftest import ROOT, needs_hermes

SKILL = "amzn1.ask.skill.test"


def load(name):
    spec = importlib.util.spec_from_file_location(f"alexa_{name}", ROOT / "alexa" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Context:
    def __init__(self, seconds=8.0):
        self.seconds = seconds

    def get_remaining_time_in_millis(self):
        return int(self.seconds * 1000)


ELICIT = {"type": "Dialog.ElicitSlot", "slotToElicit": "query", "updatedIntent": {
    "name": "Ask_Anything", "confirmationStatus": "NONE",
    "slots": {"query": {"name": "query", "confirmationStatus": "NONE"}}}}


def checked(result):
    """Amazon's rules for every response: an open microphone always takes free speech, and nothing else does."""
    response = result["response"]
    directives = response.get("directives", [])
    dialog = [one for one in directives if one["type"].startswith("Dialog.")]
    assert dialog == ([ELICIT] if response.get("shouldEndSession") is False else [])
    if dialog:
        assert response["outputSpeech"]["ssml"]  # the prompt
        assert not any(one["type"].endswith("ExecuteCommands") for one in directives)
    return result


class Skill:
    def __init__(self, handler, aws, queue, table):
        self.handler, self.aws, self.queue, self.table = handler, aws, queue, table

    def request(self, kind="IntentRequest", intent=None, query=None, *, new=False, asked=None, user="u1", skill=SKILL,
                attributes=None):
        request = {"type": kind, "requestId": "r", "locale": "en-US"}
        if intent:
            slot = "sentence" if intent == "Say_Anything" else "query"
            request["intent"] = {"name": intent, "slots": {slot: {"name": slot, "value": query}} if query else {}}
        app = {"application": {"applicationId": skill}, "user": {"userId": user}}
        event = {"version": "1.0", "session": {"new": new, "sessionId": "s", **app}, "context": {"System": dict(app)},
                 "request": request}
        if asked is not None:
            event["session"]["attributes"] = {"asked": asked}
        if attributes is not None:  # Alexa sends back what the last response had
            event["session"]["attributes"] = attributes
        return checked(self.handler.lambda_handler(event, Context()))

    def ask(self, query, intent="Say_Whats", **more):
        return self.request(intent=intent, query=query, **more)

    def queued(self):
        return [json.loads(m["Body"]) for m in self.aws.messages(self.queue)]

    def answer(self, request_id, text="Fine.", error=None):
        self.aws.dynamodb.Table(self.table).put_item(Item={
            "request_id": request_id, "conversation_id": "c", "status": "error" if error else "ok",
            "text": "" if error else text, "error": {"code": error, "message": "m"} if error else None})

    def pending(self):
        items = self.aws.dynamodb.Table(self.table).scan()["Items"]
        return [q["text"] for i in items if i["request_id"].startswith("pending:") for q in i["questions"]]

    def gateway(self, reply="Fine.", delay=0.0, error=None):
        """Answer the next message, like the plugin would."""
        def run():
            while not (messages := self.queued()):
                time.sleep(0.05)
            time.sleep(delay)
            self.answer(messages[0]["request_id"], reply, error)
        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        return thread


@pytest.fixture
def skill(aws, monkeypatch):
    queue, table = aws.queue(), aws.table()
    monkeypatch.setenv("AWS_ENDPOINT_URL", aws.url)
    for name, value in {"SKILL_ID": SKILL, "QUEUE_URL": queue, "REPLY_TABLE": table, "ASSISTANT_NAME": "Jarvis"}.items():
        monkeypatch.setenv(name, value)
    handler = load("handler")
    monkeypatch.setattr(handler, "WAIT_SECONDS", 1.0)
    monkeypatch.setattr(handler, "POLL_SECONDS", 0.05)
    return Skill(handler, aws, queue, table)


def speech(response):
    return response["response"]["outputSpeech"]["ssml"].removeprefix("<speak>").removesuffix("</speak>")


def is_open(response):
    return not response["response"]["shouldEndSession"]


def is_cue(response):
    return speech(response) == '<audio src="soundbank://soundlibrary/computers/beeps_tones/beeps_tones_06"/>'


def test_a_quick_answer(skill):
    skill.gateway("You have one meeting.")
    response = skill.ask("on my calendar", new=True)
    assert speech(response) == "You have one meeting."
    assert not is_open(response)  # "Alexa, ask Jarvis ..." is done with its answer
    assert response["response"]["card"] == {"type": "Simple", "title": "Jarvis", "content": "You have one meeting."}
    assert skill.pending() == []


def test_the_queued_request_fits_the_plugin(skill):
    from test_messages import messages  # sqs/messages.py, loaded without Hermes
    skill.handler.WAIT_SECONDS = 0.1
    before = time.time()
    skill.ask("on my calendar")
    body = skill.queued()[0]
    parsed = messages.parse_request(json.dumps(body), "m", "default")
    assert parsed.problem == "" and parsed.text == "what's on my calendar" and parsed.sender == "alexa"
    assert before + 299 <= parsed.expires_at <= time.time() + 300
    assert "u1" not in body["conversation_id"]  # a hash, not Amazon's user id


def test_inside_an_open_session_the_microphone_stays_open(skill):
    skill.gateway("Done.")
    response = skill.ask("the lights off", "Say_Turn")
    assert is_open(response) and speech(response) == "Done." and "reprompt" not in response["response"]


@pytest.mark.parametrize("intent, query", [("AMAZON.FallbackIntent", None), ("Ask_Anything", None), ("Ask_Anything", " "),
                                           ("Say_What", None)])
def test_unclear_replies_get_the_cue_twice_and_then_silence(skill, intent, query):
    attributes = {"asked": True, "told": "News"}
    for missed in (1, 2):
        response = skill.request(intent=intent, query=query, attributes=attributes)
        assert is_cue(response) and is_open(response) and "reprompt" not in response["response"]
        attributes = response["sessionAttributes"]
        assert attributes == {"asked": True, "told": "News", "missed": missed}
    response = skill.request(intent=intent, query=query, attributes=attributes)
    assert response["response"] == {"shouldEndSession": True}
    assert skill.queued() == []


def test_a_clear_reply_starts_the_count_again(skill):
    skill.gateway("Fine.")
    assert "missed" not in skill.ask("the time", attributes={"missed": 2})["sessionAttributes"]


@pytest.mark.parametrize("said", ["How are things at home?", "Paris", "stop the music in the kitchen", "yes please"])
def test_a_free_reply_is_passed_on_as_it_was_said(skill, said):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask(said, "Ask_Anything")
    assert skill.queued()[0]["text"] == said


@pytest.mark.parametrize("said, intent", [
    ("stop", "AMAZON.StopIntent"), ("Exit.", "AMAZON.StopIntent"), ("goodbye", "AMAZON.StopIntent"),
    ("that's all", "AMAZON.StopIntent"), ("no thanks", "AMAZON.NoIntent"),
    ("cancel", "AMAZON.CancelIntent"), ("never mind", "AMAZON.CancelIntent"), ("drop it", "Cancel_Question"),
    ("help", "AMAZON.HelpIntent"), ("what did you find", "Continue_Intent"),
    ("yes", "AMAZON.YesIntent"), ("No", "AMAZON.NoIntent")])
@pytest.mark.parametrize("pending", [False, True])
def test_controls_work_when_they_arrive_as_a_free_reply(skill, said, intent, pending):
    skill.handler.WAIT_SECONDS = 0.1

    def respond(user, **request):
        if pending:
            skill.ask("that noise", user=user)
        skill.queued()  # out of the way
        return skill.request(user=user, **request), skill.pending(), len(skill.queued())

    as_text = respond("u1", intent="Ask_Anything", query=said)
    skill.aws.dynamodb.Table(skill.table).delete_item(
        Key={"request_id": "pending:alexa-" + hashlib.sha256(b"u1").hexdigest()[:16]})
    assert as_text == respond("u2", intent=intent)


@pytest.mark.parametrize("said, sent", [("yes", "yes"), ("Yeah.", "yes"), ("no", "no"), ("no thank you", "no")])
def test_yes_and_no_as_a_free_reply_answer_a_question(skill, said, sent):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask(said, "Ask_Anything", asked=True)
    assert skill.queued()[0]["text"] == sent


def test_yes_without_a_question_only_listens(skill):
    response = skill.request(intent="AMAZON.YesIntent", asked=False)
    assert is_cue(response) and is_open(response)


def test_your_own_cue_is_a_signed_link_to_a_private_file(skill, monkeypatch):
    monkeypatch.setenv("CUE_OBJECT", "some-bucket/cues/ready.mp3")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-2")
    monkeypatch.delenv("AWS_ENDPOINT_URL")
    handler = load("handler")
    ssml = handler._listen()["response"]["outputSpeech"]["ssml"]
    cue, = ElementTree.fromstring(ssml)
    link = urlsplit(cue.attrib["src"])
    query = parse_qs(link.query)
    assert (link.scheme, link.netloc, link.path) == (
        "https", "some-bucket.s3.us-east-2.amazonaws.com", "/cues/ready.mp3")
    assert query["X-Amz-Expires"] == ["300"] and query["X-Amz-Signature"] and len(ssml) < 8000


@pytest.mark.parametrize("broken", ["no-key", "Not A Bucket/x.mp3"])
def test_a_wrong_cue_setting_falls_back_to_the_sound_library(skill, monkeypatch, broken):
    monkeypatch.setenv("CUE_OBJECT", broken)
    assert load("handler")._cue() == skill.handler.DEFAULT_CUE


def test_a_question_back_can_be_answered_with_yes(skill):
    skill.gateway("Shall I book it?")
    response = skill.ask("a table", "Say_Book", new=True)
    assert is_open(response) and response["sessionAttributes"] == {"asked": True}
    skill.handler.WAIT_SECONDS = 0.1
    skill.request(intent="AMAZON.YesIntent", asked=True)
    assert skill.queued()[0]["text"] == "yes"


def test_no_without_a_question_ends(skill):
    response = skill.request(intent="AMAZON.NoIntent", asked=False)
    assert speech(response) == "Goodbye." and not is_open(response) and skill.queued() == []


def test_a_slow_answer_is_read_out_later_and_only_once(skill):
    late = skill.gateway("It was the cat.", delay=1.5)
    response = skill.ask("that noise", new=True)
    assert speech(response) == skill.handler.WORKING and is_open(response)
    assert skill.pending() == ["what's that noise"]
    late.join()
    assert speech(skill.request(intent="Continue_Intent")) == "It was the cat."
    assert speech(skill.request(intent="Continue_Intent")) == skill.handler.NOTHING_OPEN


@pytest.mark.parametrize("intent, query", [
    ("AMAZON.CancelIntent", None), ("Cancel_Question", None), ("Say_Anything", "stand down"),
    ("Say_Forget", "that question")])
def test_cancel_drops_every_open_question(skill, intent, query):
    from test_messages import messages
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("that noise")
    skill.ask("that smell")
    asked = [body["request_id"] for body in skill.queued()]
    skill.aws.sqs.purge_queue(QueueUrl=skill.queue)
    response = skill.request(intent=intent, query=query)
    assert speech(response) == "Okay, dropped it. What else?" and is_open(response) and skill.pending() == []
    parsed = [messages.parse_request(json.dumps(body), "m", "default") for body in skill.queued()]
    assert sorted(one.cancel for one in parsed) == sorted(asked) and not any(one.problem for one in parsed)
    assert speech(skill.request(intent="Continue_Intent")) == skill.handler.NOTHING_OPEN


def test_cancel_with_something_to_cancel_is_a_question(skill):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("my meeting tomorrow", "Say_Cancel")
    assert [body["text"] for body in skill.queued()] == ["cancel my meeting tomorrow"]


def test_stop_leaves_the_question_running(skill):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("that noise")
    response = skill.request(intent="AMAZON.StopIntent")
    assert speech(response) == "Goodbye." and not is_open(response)
    assert skill.pending() == ["what's that noise"]


@pytest.mark.parametrize("come_back", ["launch", "what did you find"])
def test_a_new_session_gets_the_slow_answer(skill, come_back):
    skill.gateway("It was the cat.", delay=1.2)
    skill.ask("that noise", new=True)
    time.sleep(0.6)
    response = (skill.request("LaunchRequest", new=True) if come_back == "launch"
                else skill.ask("did you find", "Say_What", new=True))  # Alexa may match the free-speech intent
    assert speech(response) == "It was the cat."
    assert skill.queued() == []


def test_continue_waits_for_an_answer_that_is_on_its_way(skill):
    skill.gateway("Found it.", delay=1.4)
    skill.ask("that noise")
    assert speech(skill.request(intent="Continue_Intent")) == "Found it."


def test_an_older_answer_comes_with_the_next_question(skill):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("that noise")
    skill.answer(skill.queued()[0]["request_id"], "The cat.")
    skill.handler.WAIT_SECONDS = 1.0
    skill.gateway("Sunny.")
    assert speech(skill.ask("the weather")) == "You asked: what's that noise. The cat.\nSunny."
    assert skill.pending() == []


def test_one_of_two_is_ready(skill):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("that noise")
    skill.ask("the weather")
    first, second = skill.queued()
    assert first["conversation_id"] == second["conversation_id"]
    skill.answer(first["request_id"], "The cat.")
    response = skill.request(intent="Continue_Intent")
    assert speech(response) == f"You asked: what's that noise. The cat.\n{skill.handler.WORKING}"
    assert skill.pending() == ["what's the weather"]


def test_nobody_picked_it_up(skill, monkeypatch):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("that noise")
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now + 301)
    assert speech(skill.request(intent="Continue_Intent")) == skill.handler.NO_ANSWER_YET
    monkeypatch.setattr(time, "time", lambda: now + 3601)
    assert speech(skill.request(intent="Continue_Intent")) == skill.handler.NOTHING_OPEN


@pytest.mark.parametrize("code", ["expired", "interrupted", "cancelled", "not_run", "empty_reply", "agent_failed", "malformed"])
def test_failures_are_spoken_plainly(skill, code):
    skill.gateway(error=code)
    said = speech(skill.ask("that noise"))
    assert said == skill.handler.FAILED.get(code, skill.handler.FAILED_OTHERWISE) and "_" not in said


def test_users_do_not_hear_each_others_answers(skill):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("that noise", user="u1")
    skill.answer(skill.queued()[0]["request_id"], "The cat.")
    assert speech(skill.request(intent="Continue_Intent", user="u2")) == skill.handler.NOTHING_OPEN


def test_silence_starts_a_new_conversation(skill, monkeypatch):
    skill.handler.WAIT_SECONDS = 0.1
    clock, now = [0], time.time()
    monkeypatch.setattr(time, "time", lambda: now + clock[0])
    seen = []
    for seconds in (0, 500, 1000, 1601):  # the silence counts from the last question
        clock[0] = seconds
        skill.ask("that noise")
        seen += [body["conversation_id"] for body in skill.queued()]
    assert seen[0] == seen[1] == seen[2] != seen[3] and len(seen) == 4


def test_several_names_share_one_conversation(skill, monkeypatch):
    monkeypatch.setenv("SKILL_ID", f"{SKILL}, amzn1.ask.skill.second")
    monkeypatch.setenv("CONVERSATION", "home")
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("that noise", user="u1")
    question = skill.queued()[0]
    assert question["conversation_id"].startswith("home-")
    skill.answer(question["request_id"], "The cat.")
    heard = skill.request(intent="Continue_Intent", user="u2", skill="amzn1.ask.skill.second")
    assert speech(heard) == "The cat."


def test_a_sentence_without_a_known_first_word(skill):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("good morning", "Say_Anything")
    assert skill.queued()[0]["text"] == "good morning"


def test_the_log_says_why_a_session_ended(skill, caplog):
    event = {"session": {"application": {"applicationId": SKILL}}, "request": {
        "type": "SessionEndedRequest", "reason": "ERROR", "error": {"type": "INVALID_RESPONSE", "message": "secretword"}}}
    with caplog.at_level(logging.INFO, logger="hermes_alexa"):
        skill.handler.lambda_handler(event, Context())
    assert "session ended ERROR INVALID_RESPONSE" in caplog.text and "secretword" not in caplog.text


@pytest.mark.parametrize("skill_id", ["amzn1.ask.skill.other", None])
def test_another_skill_is_refused(skill, skill_id):
    response = skill.ask("that noise", skill=skill_id)
    assert response["response"] == {} and skill.queued() == []


def test_without_a_skill_id_everything_is_refused(skill, monkeypatch):
    monkeypatch.setenv("SKILL_ID", "")
    assert skill.ask("that noise", skill="")["response"] == {} and skill.queued() == []


@pytest.mark.parametrize("intent", ["AMAZON.StopIntent", "AMAZON.CancelIntent", "Cancel_Question", "AMAZON.HelpIntent",
                                    "AMAZON.FallbackIntent", "AMAZON.YesIntent", "Say_What", "Unknown"])
def test_nothing_to_ask_sends_nothing(skill, intent):
    assert speech(skill.request(intent=intent)) and skill.queued() == []


def test_session_end_gets_no_speech(skill):
    assert skill.request("SessionEndedRequest")["response"] == {}


def test_an_aws_outage_is_spoken_and_logs_no_words(skill, caplog):
    skill.aws.fail(500, "InternalError")
    with caplog.at_level(logging.DEBUG, logger="hermes_alexa"):
        response = skill.ask("secretword")
    assert speech(response) == skill.handler.UNREACHABLE
    assert "failed: " in caplog.text and "secretword" not in caplog.text


def test_speech_is_valid_and_short_enough(skill):
    skill.gateway("Fish & chips <b> \x01 see https://example.com/a?b=1. " + "x&" * 5000)
    response = skill.ask("for dinner")
    ssml = response["response"]["outputSpeech"]["ssml"]
    assert "Fish &amp; chips &lt;b&gt;  see a link. " in ssml and len(ssml) < 8000
    assert "https://example.com/a?b=1" in response["response"]["card"]["content"]


def test_the_model_and_the_handler_agree(skill):
    build = load("build")
    whole = build.interaction_model("Jarvis", ["Jarvis", "My Butler"])["interactionModel"]
    model = whole["languageModel"]
    assert model["invocationName"] == "jarvis"
    assert len(model["intents"]) + sum(len(i.get("slots", [])) for i in model["intents"]) <= 350  # Alexa's limit
    names = [i["name"] for i in model["intents"]]
    samples = [s for i in model["intents"] for s in i["samples"]]
    assert len(set(names)) == len(names) < 250 and len(set(samples)) == len(samples)
    types = {}
    for intent in model["intents"]:
        if intent.get("slots"):
            for sample in intent["samples"]:
                slot = intent["slots"][0]
                assert types.setdefault(slot["name"], slot["type"]) == slot["type"]  # Alexa refuses two types for a name
                said = sample.replace("{query}", "the thing")
                got = skill.handler._spoken_text({"name": intent["name"], "slots": {slot["name"]: {"value": "the thing"}}})
                assert got == ("the thing" if intent["name"] in ("Ask_Anything", "Say_Anything") else said)
                assert sample != "{query}" and sample.count("{") == 1  # AMAZON.SearchQuery wants words around it
    # What the Lambda elicits is in the dialog model, is never delegated to Alexa, and takes the bare reply.
    elicit = ELICIT["updatedIntent"]
    assert [i["name"] for i in model["intents"] for s in i.get("slots", []) if "samples" in s] == [elicit["name"]]
    slot, = next(i["slots"] for i in model["intents"] if i["name"] == elicit["name"])
    assert slot == {"name": ELICIT["slotToElicit"], "type": "AMAZON.SearchQuery", "samples": ["{query}"]}
    rules, = whole["dialog"]["intents"]
    rule, = rules["slots"]
    assert rules["name"] == elicit["name"] and set(elicit["slots"]) == {rule["name"]} == {slot["name"]}
    assert {whole["dialog"]["delegationStrategy"], rules["delegationStrategy"]} == {"SKILL_RESPONSE"}
    assert rule["type"] == slot["type"] and rule["elicitationRequired"]
    assert [p["id"] for p in whole["prompts"]] == [rule["prompts"]["elicitation"]]


def test_what_you_say_can_differ_from_the_name(tmp_path, monkeypatch):
    build = load("build")
    monkeypatch.setattr("sys.argv", ["build.py", "--name", "Jarvis", "--say", "My Butler"])
    for name in ("handler.py", "apl.py", "notify.py", "template.yaml"):
        (tmp_path / name).write_text((ROOT / "alexa" / name).read_text())
    monkeypatch.setattr(build, "HERE", tmp_path)
    build.main()
    package = tmp_path / "build" / "skill-package"
    model = json.loads((package / "interactionModels" / "custom" / "en-US.json").read_text())
    listing = json.loads((package / "skill.json").read_text())["manifest"]["publishingInformation"]["locales"]["en-US"]
    assert model["interactionModel"]["languageModel"]["invocationName"] == "my butler"
    assert listing["name"] == "Jarvis" and listing["examplePhrases"][0] == "Alexa, open My Butler"


def test_several_names_make_one_package_each(tmp_path, monkeypatch):
    build = load("build")
    monkeypatch.setattr("sys.argv", ["build.py", "--name", "Jarvis", "--say", "My Butler", "jarvis"])
    for name in ("handler.py", "apl.py", "notify.py", "template.yaml"):
        (tmp_path / name).write_text((ROOT / "alexa" / name).read_text())
    monkeypatch.setattr(build, "HERE", tmp_path)
    build.main()
    for folder, spoken in (("skill-package-my-butler", "my butler"), ("skill-package-jarvis", "jarvis")):
        path = tmp_path / "build" / folder / "interactionModels" / "custom" / "en-US.json"
        assert json.loads(path.read_text())["interactionModel"]["languageModel"]["invocationName"] == spoken


def test_the_template_carries_the_handler():
    build = load("build")
    text = build.template()
    assert "@handler@" not in text and len(text.encode()) < 51_200  # CloudFormation's limit without S3
    code = json.loads(text.split("ZipFile: ", 1)[1].splitlines()[0])
    renderer = vars(load("apl"))["apl_directive"]
    scope = {}
    exec(code[code.index("import html as _apl_html"):code.index("logger = ")], scope)
    options = dict(token="t", turns=[{"question": "Why?", "answer": "So <b>."}], thinking=True, poll_ms=9)
    assert scope["apl_directive"](**options) == renderer(**options)
    assert "from alexa.apl" not in code
    compile(code, "index.py", "exec")
    notify = text.split("ZipFile: |\n")[1].split("\n  NotifySource:", 1)[0]
    assert "\n".join(line[10:] for line in notify.splitlines()).strip() == (ROOT / "alexa/notify.py").read_text().strip()


@pytest.fixture
def notify(skill, monkeypatch):
    """The second Lambda, with Amazon's two web addresses replaced. ``posts`` has what it sent there."""
    monkeypatch.setenv("CLIENT_PARAMETER", "/test/skill-client")
    module, posts = load("notify"), []

    def post(url, body, headers):
        posts.append((url, body.decode(), headers))
        if module.fail:
            raise module.fail
        return b'{"access_token": "t-1", "expires_in": 3600}' if url == module.TOKEN_URL else b""

    module.fail, module.posts = None, posts
    monkeypatch.setattr(module, "_post", post)
    module.ssm.put_parameter(Name="/test/skill-client", Type="SecureString", Overwrite=True,
                             Value='{"clientId": "id-1", "clientSecret": "s-1"}')
    module.deliver = lambda *bodies: module.lambda_handler(
        {"Records": [{"messageId": f"m-{i}", "body": body if isinstance(body, str) else json.dumps(body)}
                     for i, body in enumerate(bodies)]}, None)
    return module


def own(id_, text, kind="notification"):
    return {"id": id_, "kind": kind, "text": text, "truncated": False, "created_at": 1_798_000_000}


def test_a_message_is_announced_and_read_out_once(skill, notify):
    assert notify.deliver(own("a", "The backup failed.")) == {"batchItemFailures": []}
    (token_url, form, _), (url, body, headers) = notify.posts
    event = json.loads(body)
    assert "client_id=id-1" in form and "scope=alexa%3A%3Aproactive_events" in form
    assert url.endswith("/proactiveEvents/stages/development") and headers["Authorization"] == "Bearer t-1"
    assert event["event"]["payload"]["messageGroup"] == {
        "creator": {"name": "Jarvis. The backup failed"}, "count": 1}  # Alexa adds the full stop

    notify.deliver(own("b", "The door is open.", "alert"))
    later = json.loads(notify.posts[-1][1])
    assert len(notify.posts) == 3  # the token is used again
    assert later["event"]["payload"]["messageGroup"] == {"creator": {"name": "Jarvis. The door is open"}, "count": 1}
    assert later["referenceId"] != event["referenceId"]  # each one is read out, none replaces another

    response = skill.request("LaunchRequest", new=True)
    assert speech(response) == "You have 2 messages.\nThe backup failed.\nThe door is open."
    assert is_open(response) and "door" in response["response"]["card"]["content"]
    quiet = skill.request("LaunchRequest", new=True)
    assert is_open(quiet) and speech(quiet).startswith('<audio src="soundbank://')

    # The agent learns what the next question is about.
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("why", attributes=response["sessionAttributes"])
    assert "The door is open." in skill.queued()[0]["text"]


def test_messages_come_after_answers_and_on_request(skill, notify):
    skill.handler.WAIT_SECONDS = 0.1
    skill.ask("on my calendar")
    notify.deliver(own("a", "Shall I restart it?"))
    response = skill.request("LaunchRequest", new=True)
    assert speech(response) == "You have a message.\nShall I restart it?\nStill thinking."
    skill.answer(skill.queued()[0]["request_id"], "Nothing.")
    notify.deliver(own("b", "Shall I go on?"))
    response = skill.request(intent="Continue_Intent")
    assert speech(response) == "Nothing.\nYou have a message.\nShall I go on?"
    skill.request(intent="AMAZON.YesIntent", attributes=response["sessionAttributes"])
    assert skill.queued()[0]["text"].startswith("yes\n\n(") and skill.pending()


def test_long_messages_come_in_parts_and_duplicates_once(skill, notify):
    notify.deliver(own("a", "a" * 3000), own("a", "a" * 3000), own("b", "b" * 3000), "not json", own("c", " "))
    first = speech(skill.request("LaunchRequest", new=True))
    assert "a" * 3000 in first and "bbb" not in first and first.count("aaa" * 1000) == 1 and "go on" in first
    second = speech(skill.request(intent="Continue_Intent"))
    assert "b" * 3000 in second and "go on" not in second


def test_a_notification_is_one_short_line(notify):
    assert notify._spoken("Two disks:\n\n a is  full!") == "Jarvis. Two disks: a is full!"
    exact = notify._spoken("b" * 248)
    assert len(exact) == 256 and exact.endswith("b")
    long = notify._spoken("One, two, " * 100)
    assert 230 < len(long) <= 256 and long.endswith(("One... Open the skill for the rest", "two... Open the skill for the rest"))


@pytest.mark.parametrize("problem", ["credentials", "amazon"])
def test_a_message_waits_when_it_cannot_be_announced(skill, notify, problem, caplog):
    if problem == "credentials":
        notify.ssm.delete_parameter(Name="/test/skill-client")
    else:
        notify.fail = OSError("secret")
    assert notify.deliver(own("a", "Hello there.")) == {"batchItemFailures": []}
    assert "secret" not in caplog.text and "Hello there" not in caplog.text
    assert "Hello there." in speech(skill.request("LaunchRequest", new=True))


def test_a_message_that_cannot_be_kept_comes_again(skill, notify, aws):
    aws.fail(400, "AccessDeniedException", only="UpdateItem")
    assert notify.deliver(own("a", "Hello.")) == {"batchItemFailures": [{"itemIdentifier": "m-0"}]}
    assert notify.posts == []


def test_only_the_first_skill_may_notify():
    build = load("build")
    listing = build.manifest("Jarvis", "jarvis", "arn:x", notify=True)["manifest"]
    assert listing["permissions"] == [{"name": "alexa::devices:all:notifications:write"}]
    assert listing["events"]["publications"] == [{"eventName": "AMAZON.MessageAlert.Activated"}]
    assert listing["events"]["subscriptions"] == [{"eventName": "SKILL_PROACTIVE_SUBSCRIPTION_CHANGED"}]
    assert "events" not in build.manifest("Jarvis", "jarvis", "arn:x")["manifest"]


@pytest.mark.parametrize("events, state", [([{"eventName": "AMAZON.MessageAlert.Activated"}], "on"), ([], "off")])
def test_turning_notifications_on_or_off_is_logged(skill, caplog, events, state):
    system = {"application": {"applicationId": SKILL}, "user": {"userId": "u1"}}
    event = {"version": "1.0", "context": {"System": system}, "request": {
        "type": "AlexaSkillEvent.ProactiveSubscriptionChanged", "body": {"subscriptions": events}}}
    with caplog.at_level(logging.INFO, logger="hermes_alexa"):
        assert skill.handler.lambda_handler(event, Context())["response"] == {}
    assert f"notifications turned {state} in the Alexa app" in caplog.text and skill.queued() == []


def test_the_plugin_writes_what_the_second_lambda_reads(skill, notify):
    from test_messages import messages
    notify.deliver(messages.outbound_record("alert", "From the plugin."))
    assert "From the plugin." in speech(skill.request("LaunchRequest", new=True))


@needs_hermes
def test_through_the_real_gateway(skill, model, gateway):
    """Alexa request -> Lambda -> queue -> plugin -> Hermes -> table -> speech."""
    gateway(skill.queue, SQS_REPLY_TABLE=skill.table, SQS_VOICE_STYLE="true")
    skill.handler.WAIT_SECONDS = 20
    skill.handler.lambda_handler.__globals__["SPARE_SECONDS"] = -20
    assert speech(skill.ask("[[say hello]]", "Say_What")) == "hello"


from test_gateway import gateway, model  # noqa: E402,F401  the fixtures of the end-to-end test
