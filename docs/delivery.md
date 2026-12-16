# Delivery

When a message is published, every confirmed subscription whose [filter policy](filter-policies.md) it passes gets a
delivery, at once, in subscription order. Each one is kept in `sim.deliveries` as a `Delivery`, whatever the target.

## What each protocol receives

| Protocol | Body | Notes |
|---|---|---|
| `sqs` | the notification document (JSON) | `RawMessageDelivery` "true": the message itself, with the message attributes as SQS message attributes (at most 10) |
| `lambda` | the Lambda event `{"Records": [{"EventSource": "aws:sns", "Sns": {...}}]}` | `Subject` is `null` when none was given; `MessageAttributes` is `{}` when there are none |
| `http`, `https` | the notification document | headers `x-amz-sns-message-type`, `x-amz-sns-message-id`, `x-amz-sns-topic-arn`, `x-amz-sns-subscription-arn`; raw delivery adds `x-amz-sns-rawdelivery: true` and sends the message itself |
| `email` | the message text | |
| `email-json` | the notification document | |
| `sms` | the message text | |

With `MessageStructure="json"` each protocol gets its own entry of the message, or `default`.

The notification document has the fields in SNS's order and layout (two-space indent, `" : "` between key and
value). FIFO topics add `SequenceNumber` and carry no signature fields:

```python
import json

import boto3
from sns_simulator import Simulator

with Simulator() as sim:
    sns = boto3.client("sns", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:jobs")
    sns.publish(TopicArn=topic, Message="order 7", Subject="New order",
                MessageAttributes={"kind": {"DataType": "String", "StringValue": "paid"}})
    (delivery,) = sim.delivered()
    doc = delivery.json
    assert list(doc) == ["Type", "MessageId", "TopicArn", "Subject", "Message", "Timestamp", "SignatureVersion",
                         "Signature", "SigningCertURL", "UnsubscribeURL", "MessageAttributes"]
    assert doc["MessageAttributes"] == {"kind": {"Type": "String", "Value": "paid"}}
```

Signatures are placeholders and do not verify ([security](../SECURITY.md)).

## Targets

| Argument | Accepts | Without it |
|---|---|---|
| `sqs=` | a started aws-sqs-simulator `Simulator`, or any boto3 SQS client | deliveries are kept, not sent |
| `lambda_=` | a started aws-lambda-simulator `Simulator`, any boto3 Lambda client, or a dict `{function name or ARN: callable(event, context)}` | deliveries are kept, not sent |
| `http=` | `callable(url, headers, body) -> status code` | deliveries are kept and count as answered with 200 |

A simulator object is used through a new boto3 client with dummy credentials (it answers every client of its
service while started). A client you pass is used as is, or with its credentials in the queue's region when the
queue is in another region. SQS messages are sent with `GetQueueUrl` (with the owner account from the ARN), then
`SendMessage`; FIFO queues get the message group and a deduplication id. Lambda functions are invoked with
`InvocationType="Event"`.

## Confirmation

`sqs`, `lambda` and `sms` subscriptions are confirmed at once. `http`, `https`, `email` and `email-json` start
pending: SNS sends a `SubscriptionConfirmation` with a token and a `SubscribeURL`, and the subscription is confirmed
by `ConfirmSubscription(TopicArn, Token)`. Pending subscriptions receive nothing.

```python
import boto3
from sns_simulator import Simulator

with Simulator() as sim:
    sns = boto3.client("sns", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    assert sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com/hook")["SubscriptionArn"] \
        == "pending confirmation"
    token = sim.delivered(kind="SubscriptionConfirmation")[0].json["Token"]
    arn = sns.confirm_subscription(TopicArn=topic, Token=token)["SubscriptionArn"]
    sns.publish(TopicArn=topic, Message="ping")
    assert [d.subscription_arn for d in sim.delivered()] == [arn]
```

`sim.confirm_pending()` confirms every pending subscription in one call. Unsubscribing an HTTP/S endpoint sends it an
`UnsubscribeConfirmation`.

## Failures, retries and dead-letter queues

| Target | A failed delivery is |
|---|---|
| SQS | the queue does not exist (any `ClientError` from the client), or raw delivery with more than 10 attributes |
| Lambda | the function does not exist (any `ClientError` from `Invoke`, or no such key in the dict). An exception inside a Python function is **not** a failed delivery: SNS invokes asynchronously, so it is kept in `Delivery.error` and the status stays "delivered" |
| HTTP/S | a status outside 200-299, or an exception from the callable. Retried per the delivery policy (3 retries by default; `healthyRetryPolicy.numRetries` of the subscription's `DeliveryPolicy`); a 4xx other than 404 and 429 is not retried. No time passes between attempts |

A failed delivery is sent to the subscription's dead-letter queue when it has a `RedrivePolicy`, and its status is
then "dead-lettered"; otherwise "failed". `Delivery.attempts` counts the HTTP attempts.

```python
import json

import boto3
from sqs_simulator import Simulator as SqsSimulator
from sns_simulator import Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")

with SqsSimulator() as queues, Simulator(sqs=queues, http=lambda url, headers, body: 503) as sim:
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    dead = sqs.create_queue(QueueName="hook-dead")["QueueUrl"]
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://down.example.com", Attributes={
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": "arn:aws:sqs:us-east-1:123456789012:hook-dead"})})
    sim.confirm_pending()
    sns.publish(TopicArn=topic, Message="ping")
    (d,) = sim.delivered()
    assert (d.status, d.attempts, d.error) == ("dead-lettered", 4, "HTTP 503")
    assert json.loads(sqs.receive_message(QueueUrl=dead)["Messages"][0]["Body"])["Message"] == "ping"
```
