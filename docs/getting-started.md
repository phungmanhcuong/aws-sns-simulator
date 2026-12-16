# Getting started

Every Python block on this page runs in the test suite (`tests/test_docs.py`), so it works as copied.

## 1. Install

```bash
pip install "aws-sns-simulator @ git+https://github.com/phungmanhcuong/aws-sns-simulator@v0.1.0"
```

Pin a tag (`@v0.1.0`) so CI runs the same version every time. The package is not on PyPI yet. Python 3.10+, and
the only dependency is `boto3`.

## 2. Turn it on around your code

```python
import boto3
from sns_simulator import Simulator

with Simulator() as sim:
    sns = boto3.client("sns", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    arn = sns.create_topic(Name="orders")["TopicArn"]
    sns.publish(TopicArn=arn, Message="hello")
    print(sim.inspect("orders").messages)          # ['hello']
```

Inside the block every boto3 and botocore SNS client in the process is answered from memory, including clients
created before the block. Outside it, clients talk to AWS again.

Why the dummy credentials and region: botocore looks for credentials and a region before it builds a request,
and the simulator answers only after that. Any values work; nothing is sent.

## 3. pytest

Installing the package registers two fixtures (a `pytest11` entry point; nothing to import):

| Fixture | What it is |
|---|---|
| `sns_simulator` | a started `Simulator`, stopped after the test; `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION` and `AWS_REGION` (us-east-1) are set to dummy values for the test |
| `sns_client` | a boto3 SNS client in us-east-1, answered by `sns_simulator` |

```python
import boto3


def announce(topic_arn, order_id, total):
    """The code under test: publishes an order event with a total the subscribers can filter on."""
    boto3.client("sns").publish(TopicArn=topic_arn, Message=f"order {order_id}", MessageAttributes={
        "total": {"DataType": "Number", "StringValue": str(total)}})


def test_order_is_announced(sns_client, sns_simulator):
    arn = sns_client.create_topic(Name="orders")["TopicArn"]
    announce(arn, 7, 120)
    (published,) = sns_simulator.inspect("orders").published
    assert published.message == "order 7" and published.attributes["total"]["StringValue"] == "120"
```

## 4. Deliver into SQS and Lambda

Pass the targets. A started [aws-sqs-simulator](https://github.com/phungmanhcuong/aws-sqs-simulator) or
[aws-lambda-simulator](https://github.com/phungmanhcuong/aws-lambda-simulator) works, and so does any boto3 client
(moto, LocalStack). For Lambda a dict of Python functions is the lightest option:

```python
import json

import boto3
from sqs_simulator import Simulator as SqsSimulator
from sns_simulator import Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
events = []

with SqsSimulator() as queues, Simulator(sqs=queues, lambda_={"audit": lambda event, context: events.append(event)}):
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:jobs",
                  Attributes={"RawMessageDelivery": "true"})
    sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint="arn:aws:lambda:us-east-1:123456789012:function:audit")
    sns.publish(TopicArn=topic, Message="order 7")
    assert sqs.receive_message(QueueUrl=url)["Messages"][0]["Body"] == "order 7"
    assert events[0]["Records"][0]["Sns"]["Message"] == "order 7"
```

Without targets every delivery is still kept in `sim.deliveries`; nothing leaves the process. The
[delivery guide](delivery.md) shows what each protocol receives.

## 5. Look inside

| Call | Returns |
|---|---|
| `sim.inspect("orders")` | a `TopicView`: attributes, tags, subscriptions (with confirmation tokens), every accepted message |
| `sim.deliveries` | every `Delivery`, in order: protocol, endpoint, body, headers, status |
| `sim.delivered(endpoint=..., protocol=..., kind=...)` | the deliveries of one kind (default `"Notification"`) |
| `sim.confirm_pending()` | confirms every pending HTTP/email subscription |
| `sim.calls` | every SNS call: `(operation, parameters)` |

Next: [recipes](recipes.md) for the common test situations, [filter policies](filter-policies.md), [errors](errors.md).
