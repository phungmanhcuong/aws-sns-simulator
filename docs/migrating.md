# Migrating

## From moto

moto's `mock_aws` answers SNS and SQS together, and delivers SNS messages to its own SQS queues. The same with the
simulators:

```python
import json

import boto3
from sqs_simulator import Simulator as SqsSimulator
from sns_simulator import Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")

with SqsSimulator() as queues, Simulator(sqs=queues):       # instead of: with mock_aws():
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:jobs")
    sns.publish(TopicArn=topic, Message="hello")
    assert json.loads(sqs.receive_message(QueueUrl=url)["Messages"][0]["Body"])["Message"] == "hello"
```

| moto | aws-sns-simulator |
|---|---|
| `sns_backends[account][region]` to look inside | `sim.inspect(name)`, `sim.deliveries` |
| HTTP endpoints are called with `requests` | an `http=` callable; nothing is sent unless it sends |
| Lambda subscribers need Docker | a dict of Python functions, or aws-lambda-simulator |
| time with `freezegun` | `sim.clock.advance(seconds)` |

## Next to moto

The simulator only answers SNS clients. It can deliver into queues that moto serves: pass a moto-backed SQS client
as `sqs=`.

```python
import importlib.util

if importlib.util.find_spec("moto") is not None:
    from moto import mock_aws

    with mock_aws():
        sqs = boto3.client("sqs", **KW)
        url = sqs.create_queue(QueueName="jobs")["QueueUrl"]
        with Simulator(sqs=sqs):
            sns = boto3.client("sns", **KW)
            topic = sns.create_topic(Name="orders")["TopicArn"]
            sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:jobs")
            sns.publish(TopicArn=topic, Message="hello")
        assert json.loads(sqs.receive_message(QueueUrl=url)["Messages"][0]["Body"])["Message"] == "hello"
```

## From LocalStack

Point the SQS client you pass at LocalStack (`endpoint_url=`) and drop the SNS endpoint: SNS is answered in the
process.
