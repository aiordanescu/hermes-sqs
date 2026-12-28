# Amazon SQS for Hermes

Anything that can write to an Amazon SQS queue can talk to your Hermes agent. The plugin reads one queue, runs each message as
an agent turn and, if you want the answer, writes it to a DynamoDB table or a second queue. The gateway only makes outbound
connections, and no model runs while the queue is empty.

- **At most one run per request**, also after a redelivery or a crash.
- **Stale requests are dropped** once their `expires_at` has passed. Both have
  [rare exceptions](https://github.com/aiordanescu/hermes-sqs#plugin-reloads) while Hermes updates or reloads plugins.
- **A request can be cancelled**, also while the agent works on it.
- **Separate conversations** by `conversation_id`, side by side.
- **A model of its own** for the queue, if you want one.
- **Messages from the agent**, too: what it sends to `sqs:notification` or `sqs:alert`, in a chat or from a scheduled job, goes to
  a queue of your choice (`SQS_OUTBOUND_QUEUE_URL`).

## Set up

Create a queue and a DynamoDB table (partition key `request_id`, a string; TTL on `ttl`). Then set these in the `.env` file of
your Hermes home and restart the gateway:

```sh
SQS_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/123456789012/requests
SQS_ALLOWED_USERS=requests
SQS_REPLY_TABLE=replies
SQS_ACCESS_KEY_ID=<key id>
SQS_SECRET_ACCESS_KEY=<secret>
```

`SQS_ALLOWED_USERS` is the queue's name. The key is for an IAM user with access to these resources only. Both parts are required:
the plugin never uses AWS credentials, endpoints or a region it finds on the host, and without its own key it refuses to connect
and to send.

Send a message:

```sh
aws sqs send-message --queue-url "$SQS_QUEUE_URL" \
  --message-body '{"text": "What is on my calendar tomorrow?", "request_id": "first-1"}'
aws dynamodb get-item --table-name replies --key '{"request_id": {"S": "first-1"}}'
```

All settings, the message format, the exact guarantees and the smallest IAM policy are in the
[full documentation](https://github.com/aiordanescu/hermes-sqs#readme). The same repository has an
[Alexa skill](https://github.com/aiordanescu/hermes-sqs/tree/main/alexa) built on this plugin.

## Before you install

- **Whoever can write to the queue can use the agent, with all of its tools.** Limit `sqs:SendMessage` on it.
- **Your messages and the answers pass through your AWS account**, which AWS may charge for.
- It runs a background long poll against SQS while the gateway is up, and keeps a small SQLite file in Hermes' plugin data
  folder with the ids of handled requests. An answer stays in it only until it is delivered.
- It sends no telemetry, runs no shell commands of its own and contacts nothing but AWS.
