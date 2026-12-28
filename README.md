# hermes-sqs

An Amazon SQS platform plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent). It reads one request
queue, runs each message as an agent turn and, if you want one, writes the outcome to a reply queue or a DynamoDB
table. The agent can also [send messages of its own](#messages-of-its-own) to another queue. The gateway only makes outbound
connections, and no model runs while the queue is empty.

Built on the Hermes plugin SDK (`hermes_sdk`), so it needs Hermes 1.1.0 or later. Tested against Hermes 1.1.0 and 1.1.2 on Python 3.14.
For an older Hermes use [v0.1.0](https://github.com/aiordanescu/hermes-sqs/tree/v0.1.0).

Anything that can put a message on an SQS queue can then talk to your agent, without opening a port at home: a script, a
Lambda, a web form, a scheduled job, another agent. One example is in this repo: an [Alexa skill](#example-an-alexa-skill).

## Install

The plugin is the `sqs/` folder. The commands use the default Hermes home, `~/.hermes`.

```sh
mkdir -p ~/.hermes/plugins
cp -R sqs ~/.hermes/plugins/sqs
hermes plugins enable sqs-platform
```

The name to enable is `sqs-platform`, not `sqs`. With the wrong name Hermes skips the plugin and only says so at debug
level. `enable` also installs `boto3` if it is missing.

Then set at least these in `~/.hermes/.env` and restart the gateway:

```sh
SQS_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/123456789012/requests
SQS_ALLOWED_USERS=requests
SQS_REPLY_TABLE=replies
SQS_ACCESS_KEY_ID=<key id>
SQS_SECRET_ACCESS_KEY=<secret>
```

`Polling queue requests, replies go to table replies` in the gateway log means it works.

The key is for an IAM user that can do [only what the plugin needs](#security). Both parts are required. The plugin never uses
AWS credentials it finds on the host (`AWS_ACCESS_KEY_ID`, `AWS_BEARER_TOKEN_SQS`, `~/.aws`, an instance role): with several Hermes
profiles on one machine, those can belong to another AWS account. Without its own key it refuses to connect and to send.

The host also has no say in where messages go. Endpoint URLs, region, profile, FIPS and dual-stack are ignored, in `AWS_*` variables
and in `~/.aws`. The plugin talks to the regular AWS address of its region, or to the FIPS ones for
everything when one of your queue URLs starts with `https://sqs-fips.`. The machine's proxies, CA bundles
(`AWS_CA_BUNDLE`, `REQUESTS_CA_BUNDLE`) and TLS key logging settings still apply.
Since 0.5.1, set the CA bundle with one of those variables because the plugin ignores `ca_bundle` in `~/.aws/config`.

**Updating from 0.5.1 or earlier?** Wait until nothing is running. A request waiting behind a running turn
[can run twice](#plugin-reloads).

**Updating from 0.5.0 or earlier:** if you relied on one of those settings, note that the region now comes from the queue URL or
`SQS_REGION`, and that another endpoint, such as LocalStack, can't be set any more.

**Updating from 0.4 or earlier:** if you relied on the host's AWS credentials, set both keys before you restart the gateway.

**Updating from 0.1:** replace the folder and restart the gateway. The list of handled requests moves along by itself. Each
conversation starts fresh once, because Hermes now files them under the queue's name.

## Configuration

Settings go in the environment or in `config.yaml`. The environment wins.

| Environment | `platforms.sqs.extra` | Default | Meaning |
| --- | --- | --- | --- |
| `SQS_QUEUE_URL` | `queue_url` | required | The request queue |
| `SQS_ALLOWED_USERS` | | none | Names of the queues that may talk to the agent |
| `SQS_ALLOW_ALL_USERS` | | `false` | Skip that check |
| `SQS_REPLY_QUEUE_URL` | `reply_queue_url` | none | Send outcomes to this queue |
| `SQS_REPLY_TABLE` | `reply_table` | none | Or put them in this DynamoDB table (not both) |
| `SQS_REPLY_TTL_SECONDS` | `reply_ttl_seconds` | `86400` | Lifetime of a table item |
| `SQS_OUTBOUND_QUEUE_URL` | `outbound_queue_url` | none | Queue for [messages of its own](#messages-of-its-own) |
| `SQS_REGION` | `region` | from the queue URL | AWS region. Required when the queue URL does not name it, as with a VPC endpoint |
| `SQS_ACCESS_KEY_ID`, `SQS_SECRET_ACCESS_KEY` | | required | AWS key for this plugin, never taken from the host |
| `SQS_MAX_CONCURRENCY` | `max_concurrency` | `4` | Messages held at once, running or waiting (1-50) |
| `SQS_MAX_REPLY_CHARS` | `max_reply_chars` | `60000` | Cut longer answers at a sentence end |
| `SQS_VOICE_STYLE` | `voice_style` | `false` | Ask for short spoken answers in few steps, and strip markdown |

```yaml
platforms:
  sqs:
    enabled: true
    extra:
      queue_url: https://sqs.us-east-1.amazonaws.com/123456789012/requests
      reply_table: replies
      voice_style: true
      max_reply_chars: 6000
```

With no reply target the plugin is one-way: the agent acts and nothing is sent back.

Use the table when a caller waits for one specific answer. On a shared reply queue, one waiting caller can receive
another one's answer.

### A model of its own

The queue can use another model than the rest of the gateway. Use the queue's name in `config.yaml` and restart:

```yaml
platforms:
  sqs:
    channel_overrides:
      requests:
        provider: openai-codex
        model: gpt-6.3-astra
agent:
  reasoning_overrides:
    gpt-6.3-astra: medium  # applies to this model everywhere
```

A `conversation_id` works in place of the queue's name, for that conversation only. If the queue has an entry too, that one wins.

### AWS resources

- Request queue: a standard or FIFO queue. Any visibility timeout works; the plugin sets its own (30 seconds).
- Reply table: partition key `request_id` (string), no sort key, TTL turned on for the attribute `ttl`.
- Everything must be in the same region.

## Request

The body is plain text, or a JSON object. A body whose first character is `{` must be valid JSON.

```json
{
  "text": "What is on my calendar tomorrow?",
  "request_id": "5f0c1c1e-0001",
  "conversation_id": "kitchen",
  "sender": "voice-app",
  "expires_at": 1798144200
}
```

| Field | Rule | If left out |
| --- | --- | --- |
| `text` | 1 to 32,000 characters | malformed |
| `request_id` | 1-128 of `A-Z a-z 0-9 . _ @ = + -` | the SQS message id |
| `conversation_id` | same as `request_id` | the queue name, so all such messages share one conversation |
| `sender` | same, plus `:` and `/` | none |
| `expires_at` | epoch seconds, or ISO 8601 with a UTC offset | never expires |

Unknown fields make a message malformed, so a misspelled `expires_at` can't turn into a request that never expires.
Text such as `/new` or `yes` is only text, never a Hermes command or an approval.

Set your own `request_id` whenever you want a reply, and never reuse one: a second message with the same id is dropped,
whatever it says. See [plugin reloads](#plugin-reloads) for exceptions.

### Cancel

To stop a request, put its `request_id` in `cancel`, with the same `conversation_id` and no `text`:

```json
{"cancel": "5f0c1c1e-0001", "conversation_id": "kitchen"}
```

A request that waits never runs, not even when the cancel arrives first. A running turn is stopped the way Hermes' `/stop` does
it, including the commands and subagents it started. What the agent already did stays done. The request's outcome is then
`cancelled`; if it was over before, its outcome stays as it is. The cancel message has no outcome of its own.
See [plugin reloads](#plugin-reloads) for when the last cancellation check can be missed.

## Reply

```json
{
  "request_id": "5f0c1c1e-0001",
  "conversation_id": "kitchen",
  "status": "ok",
  "text": "You have one meeting, at ten.",
  "truncated": false,
  "error": null,
  "completed_at": 1798144171
}
```

In a reply queue this is the message body, and `request_id` is also a string message attribute. In the table it is the
item, plus a number `ttl` (`completed_at` plus the TTL setting). DynamoDB deletes expired items late, so check `ttl`
yourself if it matters.

`status` is `ok`, `expired` or `error`. When it isn't `ok`, `text` is empty and `error` is
`{"code": "...", "message": "..."}` with a fixed message:

| Code | Meaning | Did the agent act? |
| --- | --- | --- |
| `malformed` | The request was not valid | No |
| `expired` | It expired before work began | No, with [two exceptions](#limits) |
| `not_run` | Hermes did not run it | No, with [two exceptions](#limits) |
| `agent_failed` | The turn failed, for example a provider error | Maybe |
| `interrupted` | The turn was stopped or the plugin could not confirm how it ended | Maybe |
| `cancelled` | A `cancel` message stopped it | Maybe |
| `empty_reply` | The agent finished without an answer | Maybe |

Only the final answer is returned. Progress notes, tool output, commentary, questions and approval prompts are not. A
question or approval request is refused at once, because nobody can answer it. Attachments can't be returned; file
paths and image links stay in the text.

## Messages of its own

With `SQS_OUTBOUND_QUEUE_URL` set, the agent can write to a queue without being asked something on it first. There are two
targets, and the kind of message is all that differs:

- `sqs:notification`: it can wait.
- `sqs:alert`: it can't.

They work wherever Hermes takes a delivery target: when you ask the agent to let you know, in a scheduled job, or from a script.
A script needs neither the model nor a running gateway:

```sh
hermes send --to sqs:notification "The backup is done."
hermes cron create --name disk --script disk-check.sh --no-agent --deliver sqs:alert "0 * * * *"
```

The message body, with `kind` also as a string message attribute:

```json
{
  "id": "0f8f1c5e9d3b4a86a1f2c7b0d4e5f601",
  "kind": "notification",
  "text": "The backup is done.",
  "truncated": false,
  "created_at": 1798144171
}
```

The plugin only sends. What a notification or an alert does is up to whatever reads the queue. SQS can deliver a message twice, so
use `id` to tell. `voice_style` and `max_reply_chars` apply here too. Attachments are refused. Use a queue of its own, not
the request or reply queue. Every new conversation's system prompt gets a short note that the two targets exist.

## What is guaranteed

- **At most one run per `request_id`.** The plugin records the id in a local SQLite file right before the first model call and
  never starts it again, also after a restart. It is kept for 15 days; SQS keeps a message for at most 14. The file is
  `requests.db` under `~/.hermes/plugin-data/`. If you delete it, or run two gateways with different Hermes homes on one
  queue, this guarantee is gone. See also the exceptions during [plugin reloads](#plugin-reloads).
- **Never late.** `expires_at` is checked when its turn comes and again right before the first model call. It limits when
  work may start, not how long it takes. A [plugin reload](#plugin-reloads) can skip the second check.
- **One at a time per conversation.** Different conversations run side by side. A standard queue doesn't keep order.
- **One outcome per request.** The table keeps the first one. A reply queue can receive the same outcome twice if the
  connection breaks at the wrong moment.

What happens to a message:

1. It is received and hidden from other readers, and stays hidden while it waits for its conversation.
2. When its turn comes, Hermes gets it. Right before the first model call it is recorded, and then deleted from the queue.
   Malformed and expired ones are recorded and deleted too, so they never loop.
3. The agent runs, then the outcome is stored locally and delivered. A failed delivery is retried until it works.

If Hermes turns the message away before step 2 is done, for example while it is paused or at its session limit, the message goes
back to the queue for 5 to 60 seconds. After 8 deliveries the outcome is `not_run`. In two cases it gets no second chance:

- The gateway hasn't run a turn in this profile since it started. Then the outcome is `not_run` at once, because an answer from another
  Hermes (proxy mode) looks just like a notice.
- Hermes ignores the new attempts. It does so after some other notices, such as the one for maintenance, and at the session
  limit in a profile that isn't the gateway's main one.

If the queue has a dead-letter queue, set its `maxReceiveCount` above 8.

If the gateway crashes:

- **Before it is recorded:** SQS delivers the message again after up to 30 seconds and it runs normally, unless it expired.
- **During the turn:** the turn is lost, not repeated. The next start reports `interrupted`. Some of the work may be done.
- **After the turn:** the stored outcome is delivered at the next start.

A clean stop gives a running turn Hermes' own drain time, then reports `interrupted`. Waiting messages go back
to the queue. The stopped gateway's last long poll can still pick up a message; it then shows up again after 30 seconds.

AWS errors: outages and throttling are retried with growing pauses of up to a minute. Bad credentials and a missing queue
show up as the platform's error state, and Hermes keeps trying to reconnect. Missing rights on the reply target only show
up in the log, at the first reply.

### Plugin reloads

Updating this plugin gives running turns `agent.restart_drain_timeout` seconds to finish. The default is 0, so
they are cut short and reported as `interrupted`. The old version can still answer waiting requests during that
time. The new version takes the rest. If the adapter disconnects after handing a request to Hermes but before
its turn starts, redelivery to the same gateway process gives `interrupted`.
Reloading another plugin leaves this adapter running, including for scheduled messages.

The first update from 0.5.1 or earlier cuts a running turn short even if it finishes in time. A request waiting
behind it in the same conversation can run twice and get its answer minutes late. The same can happen if you turn
the plugin off during a turn and back on before it ends.

Whenever Hermes reloads plugins, their hooks are absent for a moment. A turn that starts just then can miss the
last check for expiry and cancellation. It is reported as `interrupted` even if it ran. It can run again only
if the gateway also stops or crashes during that turn.

## Limits

- `max_concurrency` counts waiting messages too, so many messages in one conversation can hold up the others, and a `cancel`.
- It doesn't work in Hermes' proxy mode, where it can't tell an answer from a failure. With `GATEWAY_PROXY_URL` it refuses to
  start. It can't see `gateway.proxy_url` in `config.yaml`; there requests end as `not_run` or `expired`, although they may
  have run. The same goes for a route (`gateway.profile_routes`) to another profile.
- Reasoning and the runtime footer, if you turned them on for display, are left out of the reply. The plugin can't tell them
  apart from an answer that Hermes changed, for example to hide a secret or to take out the address of an image or the path
  of a file, or when the model runs through the Codex app server. Then they come along. An empty answer from the Codex app
  server arrives as Hermes' own notice.
- A request has one answer and nothing after it. Background tasks can't report back to it; for later news, use
  [a message of its own](#messages-of-its-own).
- Leave `plugins.isolation` at its default, `in_process`. With `host`, requests go unanswered once Hermes has reloaded its
  plugins, until the gateway restarts.
- Hermes waits for subagents within the turn, unless you turned on `display.interim_assistant_messages` for everything. Then
  turn it off for this platform, or the answer is only "I started a subagent":

  ```yaml
  display:
    platforms:
      sqs:
        interim_assistant_messages: false
  ```

## Security

Whoever may write to the queue may talk to the agent, with all of its tools. Limit `sqs:SendMessage` on it.
`SQS_ALLOWED_USERS` holds queue names, not people. `sender` is not verified and grants nothing; the agent is told so.

The plugin logs ids, sender labels and lengths, never message text. Hermes itself logs the start of each message at INFO,
as it does for every platform.

`requests.db` holds an answer only until it is delivered.

The plugin's IAM user needs this and nothing more. Keep the statement for your reply target and drop the other. The last
one is also for the outbound queue; list both queues if you use both:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility", "sqs:GetQueueAttributes"],
      "Resource": "arn:aws:sqs:us-east-1:123456789012:requests"
    },
    {
      "Effect": "Allow",
      "Action": "dynamodb:PutItem",
      "Resource": "arn:aws:dynamodb:us-east-1:123456789012:table/replies"
    },
    {
      "Effect": "Allow",
      "Action": "sqs:SendMessage",
      "Resource": "arn:aws:sqs:us-east-1:123456789012:replies"
    }
  ]
}
```

Queues or tables encrypted with your own KMS key also need `kms:Decrypt` and `kms:GenerateDataKey` on that key.

## Example: an Alexa skill

[alexa/](alexa/README.md) is one complete use of the plugin: ask Hermes something through an Amazon Echo and hear the answer.
The agent can also leave you a message there, with an Alexa
notification. It has the skill, its Lambdas, the AWS template and a setup guide. The plugin doesn't need it. If you build your own caller
that waits for its answer, it shows how.

## Tests

No test can reach AWS: it is replaced by [moto](https://github.com/getmoto/moto) on `127.0.0.1`, with dummy credentials. The
plugin reaches it at AWS's real host names, through a local proxy with a certificate of the tests' own.

```sh
uv run pytest
```

That covers the message format and the store, and skips the rest, which needs Hermes. To run everything, use a Hermes
source checkout:

```sh
cd /path/to/hermes-agent
uv run --python 3.14 --extra bedrock --with pytest --with pytest-xdist --with 'moto[server]' \
  python -m pytest -n 4 --dist worksteal /path/to/hermes-sqs/tests
```

These tests start real `hermes gateway run` processes in temporary homes. Only the model endpoint and AWS are fake. They
take one to two minutes, because some of them wait for retries and visibility timeouts.

## License

[MIT](LICENSE). `alexa/` is based in part on [hermes-for-alexa](https://github.com/trexchery/hermes-for-alexa), also MIT.
