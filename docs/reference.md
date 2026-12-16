# Reference

## Operations

| Area | Operations |
|---|---|
| Topics | `CreateTopic`, `DeleteTopic`, `GetTopicAttributes`, `SetTopicAttributes`, `ListTopics` |
| Tags | `TagResource`, `UntagResource`, `ListTagsForResource` |
| Permissions | `AddPermission`, `RemovePermission` |
| Subscriptions | `Subscribe`, `ConfirmSubscription`, `Unsubscribe`, `GetSubscriptionAttributes`, `SetSubscriptionAttributes`, `ListSubscriptions`, `ListSubscriptionsByTopic` |
| Publishing | `Publish`, `PublishBatch` |

Any other operation raises `NotSimulated` (platform applications and endpoints, SMS settings and sandbox, data
protection policies).

## Behaviour covered

| Topic | Behaviour |
|---|---|
| Topic names | 1-256 letters, digits, `_` and `-`; FIFO names end in `.fifo` and need `FifoTopic` "true" |
| `CreateTopic` again | the same ARN; other attribute values or other tags are refused |
| `DeleteTopic` | of a topic that does not exist: no error; deletes the topic's subscriptions |
| Regions | topics per region; a topic ARN of another region is an invalid parameter |
| Pages | `ListTopics`, `ListSubscriptions`, `ListSubscriptionsByTopic`: 100 per page and `NextToken` |
| Subscribe | endpoint checked per protocol; the same protocol and endpoint again: the same subscription (other attributes are refused); FIFO topics take SQS queues only; FIFO queues cannot subscribe to standard topics |
| Confirmation | http, https, email, email-json pending until `ConfirmSubscription`; `"pending confirmation"` unless `ReturnSubscriptionArn` |
| Publish | empty message, size over 256 KB (message, subject and attributes), subject over 100 characters or with line breaks, attribute names and types, `MessageStructure` |
| FIFO | `MessageGroupId` required; a deduplication id or content-based deduplication required; duplicates in five minutes return the first message id and are not delivered; 20-digit sequence numbers that grow |
| PublishBatch | 1-10 entries, distinct ids of 1-80 letters, digits, `_` and `-`, 256 KB in all; invalid entries go to `Failed` |
| Tags | at most 50; keys 1-128 characters, values up to 256, no `aws:` prefix |

## `Simulator`

```text
Simulator(sqs=None, lambda_=None, http=None, clock=None)
```

| Member | What it does |
|---|---|
| `start()` / `stop()`, or `with Simulator() as sim:` | answer every boto3 SNS client in the process / stop |
| `clock` | the `Clock`; `clock.advance(seconds)` moves time (FIFO deduplication). With `sqs=` an aws-sqs-simulator, its clock is shared |
| `inspect(name_or_arn, region=None)` | a `TopicView` |
| `deliveries` | every `Delivery`, in order |
| `delivered(endpoint=None, protocol=None, kind="Notification")` | the deliveries of one kind, optionally for one endpoint or protocol |
| `confirm_pending()` | confirm every pending subscription; returns their ARNs |
| `fail_next(operation="*", code="Throttled", message="Rate exceeded", status=429, times=1)` | the next calls fail; through the client's retry decision |
| `reset()` | drop topics, subscriptions, deliveries and calls; keep the clock and the targets |
| `calls` | `(operation, parameters)` of every call |
| `engine` | the `Engine` (topics, subscriptions) |

Targets: see [delivery](delivery.md#targets).

## `Delivery`

| Field | Meaning |
|---|---|
| `protocol`, `endpoint` | the subscription's |
| `topic_arn`, `subscription_arn` | `subscription_arn` is `None` for a subscription confirmation |
| `kind` | `"Notification"`, `"SubscriptionConfirmation"` or `"UnsubscribeConfirmation"` |
| `body` | what the endpoint received; `.json` parses it |
| `message_id` | the message's id |
| `attributes` | SQS message attributes (raw delivery to SQS) |
| `headers` | HTTP/S headers |
| `status` | `"delivered"`, `"failed"` or `"dead-lettered"` |
| `attempts`, `error` | HTTP attempts; why it failed, or an exception inside a Python Lambda function |

## `TopicView` and `SubscriptionView`

`TopicView`: `arn`, `fifo`, `attributes`, `tags`, `subscriptions` (a list of `SubscriptionView`: `arn`, `protocol`,
`endpoint`, `pending`, `attributes`, `token`), `published` (a list of `Published`: `message_id`, `message`, `subject`,
`attributes`, `structure`, `group`, `dedup`, `sequence`, `timestamp`), and `messages` (the message texts).

## Topic attributes

| Attribute | Default | Settable |
|---|---|---|
| `TopicArn`, `Owner`, `SubscriptionsPending`, `SubscriptionsConfirmed`, `SubscriptionsDeleted` | computed | no |
| `Policy` | SNS's default policy (owner account only) | yes |
| `DisplayName` | `""` | yes (up to 100 characters) |
| `EffectiveDeliveryPolicy` | SNS's default HTTP retry policy | through `DeliveryPolicy` |
| `FifoTopic`, `ContentBasedDeduplication`, `FifoThroughputScope` | FIFO only: `"true"`, `"false"`, `"Topic"` | `FifoTopic` at creation only |
| `SignatureVersion`, `TracingConfig`, `KmsMasterKeyId`, `ArchivePolicy` (FIFO), feedback role ARNs and sample rates | absent | yes; stored, not acted on |

## Subscription attributes

| Attribute | Notes |
|---|---|
| `RawMessageDelivery` | `"true"`/`"false"`; sqs, http, https only |
| `FilterPolicy`, `FilterPolicyScope` | see [filter policies](filter-policies.md); an empty `FilterPolicy` removes it |
| `RedrivePolicy` | `{"deadLetterTargetArn": "<SQS queue ARN>"}` |
| `DeliveryPolicy` | http, https only; `healthyRetryPolicy.numRetries` sets the retries |
| `SubscriptionRoleArn`, `ReplayPolicy` | firehose and archive replay: not simulated |
