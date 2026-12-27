# Alexa skill

"Alexa, ask Hermes what's on my calendar tomorrow", for an agent that runs the [`hermes-sqs`](../README.md) plugin.

```
Echo -> Alexa -> Lambda -> SQS queue -> plugin in the Hermes gateway
                   ^                                 |
                   +-------- DynamoDB table <--------+

Hermes -> outbound queue -> second Lambda -> DynamoDB table, and Alexa's notifications
```

Nothing at home has to be reachable from the internet.

## How it behaves

- **Ways in:** "Alexa, open Hermes" and then your question, "Alexa, open Hermes and tell me a joke", or "Alexa, ask Hermes ...".
  A plain launch plays a [short sound](#a-listening-sound-of-your-own) and listens, with no greeting or reprompt. Pending
  answers and messages still play.
  Alexa decides on its own which skill to call, and sometimes one of these works while another never reaches the skill. The
  Lambda's log shows what arrived; the simulator can report a failure for a question that was answered.
- **Quick answers** are spoken right away. In an open conversation Alexa then listens again, without a prompt.
- **Free replies:** whenever the skill opens the microphone, it asks Alexa for a free-form reply
  ([`Dialog.ElicitSlot`](https://developer.amazon.com/en-US/docs/alexa/custom-skills/dialog-interface-reference.html#elicitslot)
  with an `AMAZON.SearchQuery` slot). "Paris" or "the second one" is enough. This is not dictation: Alexa still cuts long
  replies short and mishears some.
- **Not understood:** the sound plays again and Alexa listens again, twice at most. Then the microphone closes without a word.
- **Slow answers on audio-only devices:** Alexa waits about 8 seconds. After 6.5 the skill says "Still thinking". Say "what did you
  find" or ask something else, and it reads out what has come in since. It keeps an unread answer for an hour.
  It can't start talking on its own, but it can [leave you a message](#messages-from-the-agent).
- **Taking too long?** After "Still thinking", say "cancel", "never mind", "drop it", "scratch that", "stand down" or "abort
  mission". The agent stops, and you can ask something else. What it already did stays done. "Stop" only closes the skill: the
  agent keeps working, and the answer waits for you. Once the skill is closed, "Alexa, cancel" goes to Alexa, so open it again
  first. This needs plugin 0.3.0 or later.
- **Gateway offline:** a question nobody picked up within 5 minutes is dropped, not run late.
- **Follow-ups** are one conversation per Amazon account, on every Echo of that account. After 10 minutes without a question
  (`FRESH_SECONDS` in `handler.py`) the next one starts a new conversation. A follow-up to a delayed answer on the
  active screen can continue the original conversation even when the wait was longer.
- The answer also appears as a card in the Alexa app and on Echos with a screen, links included.

Alexa passes free speech on only after a known first word, so the skill knows about 150 of them ("what", "turn", "remind
me"). A catch-all takes many other sentences ("weather tomorrow"). If one isn't understood, start it with "ask". This
matters most in "Alexa, ask Hermes ...": replies in an open conversation don't need a known first word.

A fast model with little reasoning makes the difference between an answer and "Still thinking". To give Alexa its own and
leave the gateway's default alone, see "A model of its own" in the [README](../README.md#a-model-of-its-own).

### Conversation screen

Rectangular landscape Echo displays with [APL 1.8 or later](https://developer.amazon.com/en-US/docs/alexa/alexa-presentation-language/apl-interface.html)
show a welcome screen, then up to four recent turns from the current session. Other devices keep the voice flow.
After a quick or delayed answer, Alexa listens for a follow-up for a few seconds. Silence ends that listening
window without a spoken reminder.

- Tap the name or logo at the top left to ask a question on the welcome screen or after a reply.
  Alexa plays the same short sound and listens without moving the conversation.
- Scroll through the conversation and tap the small waveform beside an answer to hear just that reply again.
  This also works while you wait for a new answer.
- Tap the animated waveform at the bottom to cancel only the displayed question. The screen returns to
  earlier replies or the welcome screen, with the microphone closed. Tap the name or logo to ask again.
- Tap **×** or say “stop” to close the skill and leave an unanswered question available for later.

If the answer takes longer than a second, the waveform animates silently. A question already in progress can
keep running past the five-minute deadline for picking it up from the queue. While the screen is in the foreground,
the skill checks for the displayed answer at intervals that grow from 1.5 to 8 seconds. It reads out any ready
answers or messages without adding a waiting prompt. The microphone stays closed while the displayed question
is pending.

Set the stack parameter `IdleMinutes` to change the requested display time (default 10 minutes, 600,000 ms).
Checks reuse the same document and never extend its deadline. The answer appears once and starts a fresh display
period. Completed screens send no checks. If time runs out, checks stop silently.
[Alexa can shorten the display time](https://developer.amazon.com/en-US/docs/alexa/alexa-presentation-language/apl-document.html)
or interrupt the session. Say “what did you find” or open the skill again to retrieve an unread answer.

For an existing development skill, deploy the updated stack first. Add only the generated
`ALEXA_PRESENTATION_APL` entry to the current development manifest's `apis.custom.interfaces` array.
Preserve all other manifest fields and the skill's enablement. No extra AWS permissions are required. To roll back,
restore the prior development manifest and the previous stack template, retaining the existing parameters.

### Updating an older skill

Free replies need the dialog model that `build.py` writes since 2026-12-27. Without it, Alexa rejects the Lambda's
answers. Update the voice model first and wait until it is built, then deploy the stack. To go back, do it in reverse.

```sh
ask smapi set-interaction-model --skill-id <id> --stage development --locale en-US \
  --interaction-model file:alexa/build/skill-package/interactionModels/custom/en-US.json
ask smapi get-skill-status --skill-id <id>      # SUCCEEDED for the interaction model
```

### A listening sound of your own

The sound before Alexa listens comes from Amazon's sound library. To use your own, turn a short recording into
[what Alexa accepts](https://developer.amazon.com/en-US/docs/alexa/custom-skills/speech-synthesis-markup-language-ssml-reference.html#audio),
a 48 kbps MP3, and put it in a private S3 bucket in the stack's region:

```sh
ffmpeg -i cue.wav -ac 2 -codec:a libmp3lame -b:a 48k -ar 24000 -write_xing 0 -map_metadata -1 cue.mp3
aws s3api create-bucket --bucket <bucket> --create-bucket-configuration LocationConstraint=<region>
aws s3api put-object --bucket <bucket> --key cue.mp3 --body cue.mp3 --content-type audio/mpeg
```

Leave out `--create-bucket-configuration` in us-east-1. Then deploy the stack with `CueObject=<bucket>/cue.mp3` added to
`--parameter-overrides`. The bucket stays closed to the public: the Lambda may read this one file, and gives Alexa a signed
link that works for five minutes. With `CueObject=` (empty) the skill goes back to Amazon's sound. Upload the file before you deploy: the
Lambda doesn't check that it is there.

### Messages from the agent

Tell the agent "let me know when the backup is done", or have a scheduled job deliver to `sqs:notification`. Then:

1. The Echo signals a new notification.
2. "Alexa, read my notifications": "You have 1 new unread message from Hermes. The backup is done." Amazon's sentence is fixed
   and has no place for a message, so it travels in the sender's name. Long ones are cut at 256 characters.
3. "Alexa, open Hermes" reads out the whole message, and you can go on talking about it.

A message waits for a week and is read out once. Without Amazon's notifications it still waits, and you hear it the next time
you open the skill. With the skill open, "read my messages" works too. `sqs:alert` does the same as `sqs:notification` for now.
This needs plugin 0.4.0 or later and the extra steps under [Notifications](#notifications).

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

2. Make an access key for the gateway's own user. It can only read the request queue, send to the
   outbound queue and write the table:

   ```sh
   aws iam create-access-key --user-name hermes-sqs-gateway
   ```

3. Install the plugin ([README](../README.md)) and give it the stack's outputs:

   ```sh
   SQS_QUEUE_URL=<QueueUrl>
   SQS_ALLOWED_USERS=<QueueName>
   SQS_REPLY_TABLE=<ReplyTable>
   SQS_OUTBOUND_QUEUE_URL=<OutboundQueueUrl>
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

### Notifications

1. Add `--notify` to both `build.py` runs, or run it again with your names and `--lambda-arn`, and update the skill as in step 6.
   With several names, the first one sends the notifications.
2. Give the second Lambda the skill's client id and secret, so that it can sign in to Alexa. This keeps them off the screen and
   out of your shell history:

   ```sh
   (umask 077; ask smapi get-skill-credentials --skill-id <id> \
     | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["skillMessagingCredentials"]))' > client.json)
   aws ssm put-parameter --type SecureString --name /hermes-sqs/skill-client --value file://client.json
   rm client.json
   ```

   `/hermes-sqs/` is the stack's name.
3. In the Alexa app, open the skill's settings and allow it to send notifications. The skill Lambda's log then says
   "notifications turned on in the Alexa app". Without that Amazon still accepts every message and delivers none, and
   enabling the skill again can turn it off.
4. Try it: `hermes send --to sqs:notification "Hello from Hermes."` "Accepted by Amazon" in the second Lambda's log doesn't
   mean delivered: ask Alexa to read your notifications.

The Lambda uses Alexa's North American endpoint for unpublished skills. Elsewhere, change `EVENTS_URL` in `notify.py`.

If the developer sign-up form only ever says "Something went wrong", clear the tracking cookies for amazon.com: its last step
fails when the browser sends more than about 7 KB of cookies.

Now try "Alexa, ask Hermes what is seven times eight". Leave the skill in the development stage: it then works on your own
Echos and nowhere else.

To remove everything: delete your cue bucket if you made one, the skill and the user's access keys, then `aws cloudformation delete-stack --stack-name hermes-sqs`
and `aws ssm delete-parameter --name /hermes-sqs/skill-client`.

## Privacy

What you say, and the answers, pass through Amazon. They are in the queue until the gateway takes them, and in the table for
a day. The agent's own messages stay in the table until you have heard them, for a week at most. The pending list
also stores the current screen's recent turns and a random document token until the session ends or the record
expires (one hour). The Lambda's log has outcomes and timings only. The skill's id is checked on every request.
