"""Write alexa/build/: the CloudFormation template with the Lambda code in it, and the skill package.

    python alexa/build.py --name Hermes [--say "my butler" "mission control"] [--lambda-arn ARN]
        [--notify]

Alexa allows one spoken name per skill, so several names make several skill packages.
"""

import argparse
import ast
import json
import re
import textwrap
from pathlib import Path

HERE = Path(__file__).resolve().parent
BUILT_IN = ("CancelIntent", "HelpIntent", "StopIntent", "NavigateHomeIntent", "FallbackIntent", "YesIntent", "NoIntent")
# Free speech without a known first word. Alexa takes these as examples and passes on other sentences too.
FREE_SPEECH = (
    "good morning", "good night", "hello there", "hey how's it going", "weather tomorrow", "weather in paris this weekend",
    "today's news", "tomorrow's calendar", "calendar for friday", "latest email from the bank", "new messages",
    "next appointment", "another joke", "more about that", "every meeting this week", "seven times eight",
    "ten dollars in euros", "dinner ideas for tonight", "directions to the airport", "movies playing near me",
    "traffic to work", "summary of my day", "status of the server", "backup status", "stock price of apple",
    "today", "tomorrow morning", "nothing much", "both of them", "first one", "second one", "sounds good", "sure thing",
    "great thanks", "never mind that one", "wait until monday", "monday at three", "half past seven", "two of them",
    "big plans for the weekend", "dad's birthday present ideas", "something for lunch", "someone at the door")


def constants() -> dict:
    """The tables in handler.py, read without importing it: that would need boto3 and a region."""
    names = {"_LEADS", "LEAD_INTENTS", "PLAIN_INTENT", "FREE_INTENT", "CONTINUE_INTENT", "CONTINUE_SAMPLES",
             "CANCEL_INTENT", "CANCEL_SAMPLES"}
    tree = ast.parse((HERE / "handler.py").read_text())
    tree.body = [node for node in tree.body if isinstance(node, ast.Assign) and node.targets[0].id in names]
    values: dict = {}
    exec(compile(tree, "handler.py", "exec"), values)
    return values


def skill_code() -> str:
    """Keep the inline template below CloudFormation's 51,200-byte direct upload limit.

    Drop comments and docstrings, and put the native renderer in place of the local import.
    A JSON string is also a YAML scalar, without per-line padding.
    """
    def small(name: str) -> str:
        tree = ast.parse((HERE / name).read_text())
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(node):
                del node.body[0]
        return ast.unparse(tree)

    source = small("handler.py")
    marker = "from alexa.apl import apl_directive"
    if source.count(marker) != 1:
        raise ValueError("Missing renderer import")
    return source.replace(marker, small("apl.py")) + "\n"


def template() -> str:
    text = (HERE / "template.yaml").read_text().replace("@handler@", json.dumps(skill_code()))
    notify = textwrap.indent((HERE / "notify.py").read_text(), " " * 10)
    text = text.replace(" " * 10 + "@notify@\n", notify)
    if len(text.encode()) > 51_200:
        raise ValueError("Template too large for a direct CloudFormation upload")
    return text


def apl_interface() -> dict:
    """Amazon's Hub Landscape Small, Medium, Large and Extra Large profiles."""
    return {"type": "ALEXA_PRESENTATION_APL", "supportedViewports": [
        {"mode": "HUB", "shape": "RECTANGLE", "minWidth": w, "maxWidth": w2, "minHeight": h, "maxHeight": h2}
        for w, w2, h, h2 in [(960, 1279, 100, 599), (960, 1279, 600, 959),
                             (1280, 1920, 600, 1279), (1920, 2560, 960, 1279)]]}


def interaction_model(spoken: str, others: list | tuple = ()) -> dict:
    """``others`` are your other names for it: understood once the skill is open, but only ``spoken`` opens it."""
    values, spoken = constants(), spoken.lower()
    names = dict.fromkeys([spoken, *(other.lower() for other in others)])
    called = [f"{before}{name}{after} {{query}}" for name in names
              for before, after in (("", ""), ("ask ", ""), ("ask ", " to"), ("tell ", ""), ("tell ", " to"))]

    def speech(intent: str, samples: list) -> dict:
        return {"name": intent, "slots": [{"name": "query", "type": "AMAZON.SearchQuery"}], "samples": samples}

    intents = [{"name": f"AMAZON.{one}", "samples": []} for one in BUILT_IN]
    intents.append({"name": values["CONTINUE_INTENT"], "slots": [], "samples": list(values["CONTINUE_SAMPLES"])})
    intents.append({"name": values["CANCEL_INTENT"], "slots": [], "samples": list(values["CANCEL_SAMPLES"])})
    # The Lambda asks for this slot whenever it opens the microphone (Dialog.ElicitSlot). Only the reply to that
    # may be the bare slot: the intent's own samples need words around it.
    plain, prompt = speech(values["PLAIN_INTENT"], ["ask {query}", *called]), "Elicit.Slot.query"
    plain["slots"][0]["samples"] = ["{query}"]
    intents.append(plain)
    intents.append({"name": values["FREE_INTENT"], "samples": ["{sentence}"],
                    "slots": [{"name": "sentence", "type": "Free_Speech"}]})  # a slot name can have only one type
    intents += [speech(intent, [f"{lead} {{query}}"]) for intent, lead in values["LEAD_INTENTS"].items()]
    dialog = {"delegationStrategy": "SKILL_RESPONSE", "intents": [{
        "name": plain["name"], "delegationStrategy": "SKILL_RESPONSE", "confirmationRequired": False, "prompts": {},
        "slots": [{"name": "query", "type": "AMAZON.SearchQuery", "confirmationRequired": False,
                   "elicitationRequired": True, "prompts": {"elicitation": prompt}}]}]}
    return {"interactionModel": {
        "languageModel": {"invocationName": spoken, "intents": intents, "types": [
            {"name": "Free_Speech", "values": [{"name": {"value": one}} for one in FREE_SPEECH]}]},
        "dialog": dialog,
        # Required by the model, never spoken: the Lambda sends its own prompt every time.
        "prompts": [{"id": prompt, "variations": [{"type": "PlainText", "value": "What would you like to know?"}]}]}}


def manifest(name: str, spoken: str, lambda_arn: str, notify: bool = False) -> dict:
    """``notify`` lets the skill send Alexa notifications, once somebody turns them on for it in the Alexa app."""
    notifications = {
        "permissions": [{"name": "alexa::devices:all:notifications:write"}],
        "events": {"publications": [{"eventName": "AMAZON.MessageAlert.Activated"}],
                   # Tells the Lambda when somebody turns them on or off. Amazon says it nowhere else.
                   "subscriptions": [{"eventName": "SKILL_PROACTIVE_SUBSCRIPTION_CHANGED"}],
                   **({"endpoint": {"uri": lambda_arn}} if lambda_arn else {})}} if notify else {}
    return {"manifest": {
        **notifications,
        "manifestVersion": "1.0",
        "publishingInformation": {
            "locales": {"en-US": {
                "name": name, "summary": f"Talk to {name}, your own Hermes Agent.",
                "description": f"Ask {name} anything. A personal skill that stays in the development stage.",
                "examplePhrases": [f"Alexa, open {spoken}", f"Alexa, open {spoken} and tell me a joke",
                                   f"Alexa, ask {spoken} what's on my calendar tomorrow"]}},
            "isAvailableWorldwide": False, "distributionCountries": ["US"],
            # The only value Amazon documents. It publishes nothing: that takes a submission.
            "distributionMode": "PUBLIC",
            "category": "ORGANIZERS_AND_ASSISTANTS",
            "testingInstructions": "Personal skill, not submitted for certification."},
        "apis": {"custom": {"interfaces": [apl_interface()],
                            **({"endpoint": {"uri": lambda_arn}} if lambda_arn else {})}},
        "privacyAndCompliance": {
            "allowsPurchases": False, "usesPersonalInfo": False, "isChildDirected": False,
            "isExportCompliant": True, "containsAds": False}}}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--name", default="Hermes", help="the assistant's name")
    parser.add_argument("--say", nargs="+", help="what you say to open it, if not the name; several make one skill each")
    parser.add_argument("--lambda-arn", default="", help="the stack's LambdaArn output")
    parser.add_argument("--notify", action="store_true",
                        help="Alexa notifications for the agent's own messages, by the first skill")
    args = parser.parse_args()
    says = args.say or [args.name]
    for spoken in says:
        several = len(says) > 1
        package = HERE / "build" / ("skill-package" + ("-" + re.sub(r"\W+", "-", spoken.lower()) if several else ""))
        (package / "interactionModels" / "custom").mkdir(parents=True, exist_ok=True)
        listing = manifest(spoken.title() if several else args.name, spoken, args.lambda_arn,
                           notify=args.notify and spoken == says[0])
        (package / "skill.json").write_text(json.dumps(listing, indent=2) + "\n")
        (package / "interactionModels" / "custom" / "en-US.json").write_text(
            json.dumps(interaction_model(spoken, says), indent=2) + "\n")
    (HERE / "build" / "template.yaml").write_text(template())
    print(f"Wrote {HERE / 'build'}")


if __name__ == "__main__":
    main()
