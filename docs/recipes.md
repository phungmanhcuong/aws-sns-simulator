# Recipes

Every block runs in the test suite, in order; the first one defines the helpers the others use.

```python
import json

import boto3
from sqs_simulator import Simulator as SqsSimulator
from sns_simulator import Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")


def make_queue(sqs, name, **attributes):
    url = sqs.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
    return url, sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
```

## Fan-out to several queues

```python
with SqsSimulator() as queues, Simulator(sqs=queues):
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    topic = sns.create_topic(Name="orders")["TopicArn"]
    urls = []
    for name in ("billing", "shipping", "email"):
        url, arn = make_queue(sqs, name)
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
        urls.append(url)
    sns.publish(TopicArn=topic, Message="order 7")
    assert all(json.loads(sqs.receive_message(QueueUrl=u)["Messages"][0]["Body"])["Message"] == "order 7"
               for u in urls)
```

## FIFO: ordering per group and deduplication

Deduplication lasts five minutes of the simulator's clock; move it instead of sleeping.

```python
with SqsSimulator() as queues, Simulator(sqs=queues) as sim:
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    url, arn = make_queue(sqs, "steps.fifo", FifoQueue="true")
    topic = sns.create_topic(Name="steps.fifo", Attributes={"FifoTopic": "true",
                                                            "ContentBasedDeduplication": "true"})["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
    for step in ("paid", "packed", "paid"):              # the second "paid" is a duplicate
        sns.publish(TopicArn=topic, Message=step, MessageGroupId="order-7")
    got = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
    assert [json.loads(m["Body"])["Message"] for m in got] == ["paid", "packed"]
    sim.clock.advance(301)                              # the deduplication interval ends
    assert sns.publish(TopicArn=topic, Message="paid", MessageGroupId="order-7")["SequenceNumber"]
```

## Raw delivery

```python
with SqsSimulator() as queues, Simulator(sqs=queues):
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    url, arn = make_queue(sqs, "raw")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    sns.publish(TopicArn=topic, Message='{"id": 7}', MessageAttributes={"kind": {"DataType": "String",
                                                                                 "StringValue": "paid"}})
    m = sqs.receive_message(QueueUrl=url, MessageAttributeNames=["All"])["Messages"][0]
    assert m["Body"] == '{"id": 7}' and m["MessageAttributes"]["kind"]["StringValue"] == "paid"
```

## One message, a text per protocol

```python
with Simulator() as sim:
    sns = boto3.client("sns", **KW)
    topic = sns.create_topic(Name="alerts")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:ops")
    sns.subscribe(TopicArn=topic, Protocol="sms", Endpoint="+15555550100")
    sns.publish(TopicArn=topic, MessageStructure="json",
                Message=json.dumps({"default": "Disk 91% full on db-1", "sms": "db-1 disk 91%"}))
    sqs_copy, sms_copy = sim.delivered()
    assert sqs_copy.json["Message"] == "Disk 91% full on db-1" and sms_copy.body == "db-1 disk 91%"
```

## Test what your code does when SNS fails

`fail_next` makes the next call fail. It goes through the client's own retry decision, so a throttled call that is
retried is invisible to your code, as on the wire, and enough failures reach it:

```python
with Simulator() as sim:
    sns = boto3.client("sns", **KW)
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sim.fail_next("Publish")                       # throttled once: the retry succeeds
    assert sns.publish(TopicArn=topic, Message="x")["ResponseMetadata"]["RetryAttempts"] == 1
    sim.fail_next("Publish", code="AuthorizationError", message="not allowed", status=403)
    try:
        sns.publish(TopicArn=topic, Message="x")
    except sns.exceptions.AuthorizationErrorException as e:
        assert e.response["Error"]["Message"] == "not allowed"
```

## A subscriber that breaks

```python
def handler(event, context):
    raise RuntimeError("bug in the subscriber")


with Simulator(lambda_={"worker": handler}) as sim:
    sns = boto3.client("sns", **KW)
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint="arn:aws:lambda:us-east-1:123456789012:function:worker")
    sns.publish(TopicArn=topic, Message="x")           # Publish still succeeds: Lambda is invoked asynchronously
    (d,) = sim.delivered()
    assert d.status == "delivered" and "RuntimeError" in d.error
```

## Regions

Topics belong to the region of the client that created them; a topic ARN of another region is refused, as on SNS.
Queues of another region can subscribe.

```python
with Simulator():
    east = boto3.client("sns", **KW)
    west = boto3.client("sns", **{**KW, "region_name": "eu-west-1"})
    topic = east.create_topic(Name="orders")["TopicArn"]
    assert west.list_topics()["Topics"] == []
    try:
        west.publish(TopicArn=topic, Message="x")
    except west.exceptions.InvalidParameterException as e:
        assert e.response["Error"]["Message"] == "Invalid parameter: TopicArn"
```

## Start each test clean

```python
sim = Simulator().start()
sns = boto3.client("sns", **KW)
sns.create_topic(Name="orders")
sim.reset()                                    # topics, subscriptions, deliveries and calls dropped
assert sns.list_topics()["Topics"] == []
sim.stop()
```
