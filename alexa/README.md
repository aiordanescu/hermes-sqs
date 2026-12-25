# Alexa skill

"Alexa, open Hermes" for an agent that runs the `hermes-sqs` plugin. Pick any name for it.

If Alexa mishears the name, give the skill another one to listen for: `build.py --name Dorel --say hermes`.

```
Echo -> Alexa -> Lambda -> SQS queue -> plugin in the Hermes gateway
                   ^                                 |
                   +-------- DynamoDB table <--------+
```

Nothing at home has to be reachable from the internet.

## How it behaves

- **Quick answers** are spoken right away.
- **Slow answers:** Alexa waits about 8 seconds. After 6.5 the skill says "Still thinking". Say "what did you
  find", open the skill again or ask something else, and it reads out what has come in since. It keeps an unread answer
  for an hour. It can't start talking on its own.
- **Gateway offline:** a question nobody picked up within 5 minutes is dropped, not run late.
- **Follow-ups** are one conversation per Amazon account, on every Echo of that account.
- The answer also appears as a card in the Alexa app and on Echos with a screen, links included.

Alexa passes free speech on only after a known first word, so the skill knows about 150 of them ("what", "turn", "remind
me"). If a sentence isn't understood, start it with "ask".

A fast model with little reasoning makes the difference between an answer and "Still thinking". To give Alexa its own and
leave the gateway's default alone, see "A model of its own" in the [README](../README.md#a-model-of-its-own).

## Set up

You need an AWS account, the AWS CLI, an [Amazon developer account](https://developer.amazon.com) that uses the same Amazon
login as your Echos, and the [ASK CLI](https://developer.amazon.com/docs/alexa/smapi/quick-start-alexa-skills-kit-command-line-interface.html).
The AWS region must be one that Alexa accepts for custom skills.

1. Create the queue, the table and the Lambda:

   ```sh
   python alexa/build.py --name Hermes
   aws cloudformation deploy --stack-name hermes-sqs --template-file alexa/build/template.yaml \
     --capabilities CAPABILITY_NAMED_IAM --parameter-overrides AssistantName=Hermes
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

4. Sign in with `ask configure` and create the skill. No AWS account needs to be linked there. Zip the *contents* of
   `alexa/build/skill-package`, then:

   ```sh
   ask smapi create-upload-url                                    # PUT the zip to the uploadUrl it prints
   ask smapi create-skill-package --location "<uploadUrl>"
   ask smapi list-skills-for-vendor                               # shows the skill's id
   ```

5. Deploy the stack again with `SkillId=<id>` added to `--parameter-overrides`. Until then the Lambda refuses everything.
6. Run `build.py` again with `--lambda-arn <LambdaArn>`, zip and upload as before, and update the skill. Alexa refuses an
   endpoint that doesn't trust the skill, hence the order.

   ```sh
   ask smapi import-skill-package --skill-id <id> --location "<uploadUrl>"
   ask smapi set-skill-enablement --skill-id <id> --stage development
   ```

If the developer sign-up form only ever says "Something went wrong", clear the tracking cookies for amazon.com: its last step
fails when the browser sends more than about 7 KB of cookies.

Leave the skill in the development stage: it then works on your own Echos and nowhere else.

To remove everything: delete the skill and the user's access keys, then `aws cloudformation delete-stack --stack-name hermes-sqs`.

## Privacy

What you say, and the answers, pass through Amazon. They are in the queue until the gateway takes them, and in the table for
a day. The Lambda's log has outcomes and timings only. The skill's id is checked on every request.
