"""Write alexa/build/: the CloudFormation template with the Lambda code in it, and the skill package.

    python alexa/build.py --name Hermes [--say "my butler"] [--lambda-arn ARN]
"""

import argparse
import ast
import json
import textwrap
from pathlib import Path

HERE = Path(__file__).resolve().parent
BUILT_IN = ("CancelIntent", "HelpIntent", "StopIntent", "NavigateHomeIntent", "FallbackIntent", "YesIntent", "NoIntent")


def constants() -> dict:
    """The tables in handler.py, read without importing it: that would need boto3 and a region."""
    names = {"_LEADS", "LEAD_INTENTS", "PLAIN_INTENT", "CONTINUE_INTENT", "CONTINUE_SAMPLES"}
    tree = ast.parse((HERE / "handler.py").read_text())
    tree.body = [node for node in tree.body if isinstance(node, ast.Assign) and node.targets[0].id in names]
    values: dict = {}
    exec(compile(tree, "handler.py", "exec"), values)
    return values


def template() -> str:
    text = (HERE / "template.yaml").read_text()
    code = textwrap.indent((HERE / "handler.py").read_text(), " " * 10)
    return text.replace(" " * 10 + "@handler@\n", code)


def interaction_model(spoken: str) -> dict:
    values, spoken = constants(), spoken.lower()

    def speech(intent: str, samples: list) -> dict:
        return {"name": intent, "slots": [{"name": "query", "type": "AMAZON.SearchQuery"}], "samples": samples}

    intents = [{"name": f"AMAZON.{one}", "samples": []} for one in BUILT_IN]
    intents.append({"name": values["CONTINUE_INTENT"], "slots": [], "samples": list(values["CONTINUE_SAMPLES"])})
    intents.append(speech(values["PLAIN_INTENT"], ["ask {query}", f"ask {spoken} {{query}}", f"{spoken} {{query}}"]))
    intents += [speech(intent, [f"{lead} {{query}}"]) for intent, lead in values["LEAD_INTENTS"].items()]
    return {"interactionModel": {"languageModel": {"invocationName": spoken, "intents": intents, "types": []}}}


def manifest(name: str, spoken: str, lambda_arn: str) -> dict:
    return {"manifest": {
        "manifestVersion": "1.0",
        "publishingInformation": {
            "locales": {"en-US": {
                "name": name, "summary": f"Talk to {name}, your own Hermes Agent.",
                "description": f"Ask {name} anything. A personal skill that stays in the development stage.",
                "examplePhrases": [f"Alexa, open {spoken}", f"Alexa, ask {spoken} what's on my calendar tomorrow"]}},
            "isAvailableWorldwide": False, "distributionCountries": ["US"], "distributionMode": "PRIVATE",
            "category": "ORGANIZERS_AND_ASSISTANTS",
            "testingInstructions": "Personal skill, not submitted for certification."},
        "apis": {"custom": {"endpoint": {"uri": lambda_arn}} if lambda_arn else {}},
        "privacyAndCompliance": {
            "allowsPurchases": False, "usesPersonalInfo": False, "isChildDirected": False,
            "isExportCompliant": True, "containsAds": False}}}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--name", default="Hermes", help="the assistant's name")
    parser.add_argument("--say", help="what you say to open it, if Alexa mishears the name: Alexa, open <say>")
    parser.add_argument("--lambda-arn", default="", help="the stack's LambdaArn output")
    args = parser.parse_args()
    spoken = args.say or args.name
    package = HERE / "build" / "skill-package"
    (package / "interactionModels" / "custom").mkdir(parents=True, exist_ok=True)
    (HERE / "build" / "template.yaml").write_text(template())
    (package / "skill.json").write_text(json.dumps(manifest(args.name, spoken, args.lambda_arn), indent=2) + "\n")
    (package / "interactionModels" / "custom" / "en-US.json").write_text(
        json.dumps(interaction_model(spoken), indent=2) + "\n")
    print(f"Wrote {HERE / 'build'}")


if __name__ == "__main__":
    main()
