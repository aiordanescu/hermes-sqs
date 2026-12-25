# Alexa skill

"Alexa, ask Hermes what's on my calendar tomorrow", for an agent that runs the [`hermes-sqs`](../README.md) plugin.

```
Echo -> Alexa -> Lambda -> SQS queue -> plugin in the Hermes gateway
                   ^                                 |
                   +-------- DynamoDB table <--------+
```

Nothing at home has to be reachable from the internet.

## How it behaves

- **Ways in:** "Alexa, open Hermes" and then your question, "Alexa, open Hermes and tell me a joke", or "Alexa, ask Hermes ...".
  Alexa decides on its own which skill to call, and sometimes one of these works while another never reaches the skill. The
  Lambda's log shows what arrived; the simulator can report a failure for a question that was answered.
- **Quick answers** are spoken right away.
- **Slow answers:** Alexa waits about 8 seconds. After 6.5 the skill says "Still thinking". Say "what did you
  find" or ask something else, and it reads out what has come in since. It keeps an unread answer for an hour.
  It can't start talking on its own.
- **Taking too long?** After "Still thinking", say "cancel", "never mind", "drop it", "scratch that", "stand down" or "abort
  mission". The agent stops, and you can ask something else. What it already did stays done. "Stop" only closes the skill: the
  agent keeps working, and the answer waits for you. Once the skill is closed, "Alexa, cancel" goes to Alexa, so open it again
  first. This needs plugin 0.3.0 or later.
- **Gateway offline:** a question nobody picked up within 5 minutes is dropped, not run late.
- **Follow-ups** are one conversation per Amazon account, on every Echo of that account. After 10 minutes without a question
  (`FRESH_SECONDS` in `handler.py`) the next one starts a new conversation, so that old talk doesn't slow the agent down.
- The answer also appears as a card in the Alexa app and on Echos with a screen, links included.

Alexa passes free speech on only after a known first word, so the skill knows about 150 of them ("what", "turn", "remind
me"). A catch-all takes many other sentences ("weather tomorrow"). If one isn't understood, start it with "ask".

A fast model with little reasoning makes the difference between an answer and "Still thinking". To give Alexa its own and
leave the gateway's default alone, see "A model of its own" in the [README](../README.md#a-model-of-its-own).

### Another name

`--name` is what the assistant is called, `--say` is what you say to Alexa. They can differ, which helps when Alexa mishears
the name. Short or foreign names often go wrong: Alexa takes them for a word it already knows. Pick plain English words that
it doesn't use for something else, and try them on a real Echo.

```sh
python alexa/build.py --name Jarvis --say "my butler"
```

Look the name up in the Alexa skill store first: a public skill with the same spoken name can get your questions, "Hermes"
for one. Check your smart home devices and routines too: a robot vacuum with the same name wins. Alexa allows one spoken
name per skill, so several names (`--say "my butler" jarvis`) make several skills, each with a package
`alexa/build/skill-package-<name>`. Create them all, give the stack every id (`SkillId=<id>,<id>`), and add
`Conversation=home` so that they share one conversation. Everyone who can use one of the skills is then in it.

### Routines

An unpublished skill is not in the list of skills for a routine. Use a "Customized" action instead and type
`open the hermes skill`. The word "skill" matters: with "open hermes", Alexa may look for a device of that name.

## Set up

You need an AWS account, the AWS CLI, an [Amazon developer account](https://developer.amazon.com) that uses the same Amazon
login as your Echos, and the [ASK CLI](https://developer.amazon.com/docs/alexa/smapi/quick-start-alexa-skills-kit-command-line-interface.html).
The AWS region must be one that Alexa accepts for custom skills.

1. Create the queue, the table and the Lambda:

   ```sh
   python alexa/build.py --name Hermes
   aws cloudformation deploy --stack-name hermes-sqs --template-file alexa/build/template.yaml \
     --capabilities CAPABILITY_NAMED_IAM CAPABILITY_AUTO_EXPAND --parameter-overrides AssistantName=Hermes
   aws cloudformation describe-stacks --stack-name hermes-sqs --query 'Stacks[0].Outputs'
   ```

2. Make an access key for the gateway's own user. It can only read this queue and write this table:

   ```sh
   aws iam create-access-key --user-name hermes-sqs-gateway
   ```

3. Install the plugin ([README](../README.md)) and give it the stack's outputs:

   ```sh
   SQS_QUEUE_URL=<QueueUrl>
   SQS_ALLOWED_USERS=<QueueName>
   SQS_REPLY_TABLE=<ReplyTable>
   SQS_VOICE_STYLE=true
   SQS_MAX_REPLY_CHARS=3000
   SQS_ACCESS_KEY_ID=<key id>
   SQS_SECRET_ACCESS_KEY=<secret>
   ```

4. Sign in with `ask configure`; no AWS account needs to be linked there. Then create the skill:

   ```sh
   (cd alexa/build/skill-package && zip -qr ../skill.zip .)
   ask smapi create-upload-url                 # prints an uploadUrl
   curl -T alexa/build/skill.zip "<uploadUrl>"
   ask smapi create-skill-package --location "<uploadUrl>"
   ask smapi list-skills-for-vendor            # after a minute, shows the skill's id
   ```

5. Deploy the stack again with `SkillId=<id>` added to `--parameter-overrides`. Until then the Lambda refuses everything.
6. Run `build.py` again with the same names and `--lambda-arn <LambdaArn>`. Delete `skill.zip`, zip and upload as in step 4,
   and update the skill. Alexa refuses an endpoint that doesn't trust the skill, hence the order.

   ```sh
   ask smapi import-skill-package --skill-id <id> --location "<uploadUrl>"
   ask smapi set-skill-enablement --skill-id <id> --stage development
   ```

If the developer sign-up form only ever says "Something went wrong", clear the tracking cookies for amazon.com: its last step
fails when the browser sends more than about 7 KB of cookies.

Now try "Alexa, ask Hermes what is seven times eight". Leave the skill in the development stage: it then works on your own
Echos and nowhere else.

To remove everything: delete the skill and the user's access keys, then `aws cloudformation delete-stack --stack-name hermes-sqs`.

## Privacy

What you say, and the answers, pass through Amazon. They are in the queue until the gateway takes them, and in the table for
a day. The Lambda's log has outcomes and timings only. The skill's id is checked on every request.
