<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <img alt="aws-sns-simulator" src="docs/assets/logo-light.svg" width="370">
  </picture>
</p>

<p align="center"><em>Amazon SNS in memory for boto3: topics, subscriptions, filter policies, FIFO, and delivery to SQS, Lambda and HTTP.</em></p>

<p align="center">
  <a href="https://github.com/phungmanhcuong/aws-sns-simulator/actions/workflows/tests.yml"><img src="https://github.com/phungmanhcuong/aws-sns-simulator/actions/workflows/tests.yml/badge.svg" alt="tests"></a>
  <img src="https://img.shields.io/badge/python-3.10%20%7C%203.13%20%7C%203.14-3776AB?logo=python&logoColor=white" alt="Python 3.10 | 3.13 | 3.14">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="License: Apache-2.0"></a>
  <a href="https://github.com/astral-sh/ruff"><img src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json" alt="Ruff"></a>
</p>

---

aws-sns-simulator keeps SNS topics and subscriptions in memory and answers the boto3 calls your code already makes.
A published message goes through each subscription's filter policy and is delivered on the spot: into
[aws-sqs-simulator](https://github.com/phungmanhcuong/aws-sqs-simulator) queues, to
[aws-lambda-simulator](https://github.com/phungmanhcuong/aws-lambda-simulator) functions or plain Python functions,
and to an HTTP callable you control. Every payload is kept, so a test can assert on exactly what each endpoint got.
No server, no Docker, no network.

> [!IMPORTANT]
> Unlike its sibling simulators, version 0.1.0 has **not yet been checked against recordings of real Amazon SNS**.
> Response shapes come from botocore's model of SNS; error codes, messages, limits and payload formats from the
> Amazon SNS documentation. [Limits](docs/limits.md) lists what that means and what is not simulated.

## Highlights

| | |
|---|---|
| 📣 **boto3 unchanged** | The client and the resource layer, paginators, modeled exceptions such as `NotFoundException` |
| 🔎 **Filter policies** | Attribute and body scope, `prefix`, `suffix`, `anything-but`, `numeric`, `exists`, `cidr`, `equals-ignore-case`, `$or`, with SNS's limits ([guide](docs/filter-policies.md)) |
| 📬 **Real delivery** | SQS (envelope or raw), Lambda events, HTTP/S with confirmation, retries and headers, email, SMS ([guide](docs/delivery.md)) |
| 🔁 **FIFO and dead-letter queues** | Message groups, deduplication by id or content for five minutes of the clock, sequence numbers, redrive on failed delivery |
| 🔄 **Real retry decisions** | A failure from `fail_next()` goes through the client's own botocore retry handler |
| 🚫 **No silent guesses** | An operation or protocol outside its scope raises `NotSimulated` with its name |
| 🧪 **Test helpers** | pytest fixtures, `inspect()`, `deliveries`, `confirm_pending()`, `fail_next()`, `reset()` |

## Installation

```bash
pip install "aws-sns-simulator @ git+https://github.com/phungmanhcuong/aws-sns-simulator@v0.1.0"
```

Python 3.10+. The only dependency is `boto3`. Delivery into SQS or Lambda uses whatever answers those clients: the
sibling simulators, moto, or LocalStack.

## A 30-second example

<!-- file: examples/quickstart.py -->
```python
import json

import boto3
from sqs_simulator import Simulator as SqsSimulator

from sns_simulator import Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")

with SqsSimulator() as queues, Simulator(sqs=queues) as sim:   # SNS delivers into the in-memory SQS
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    url = sqs.create_queue(QueueName="big-orders")["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=queue_arn, Attributes={
        "FilterPolicy": json.dumps({"total": [{"numeric": [">=", 100]}]})})

    for total in (250, 20):
        sns.publish(TopicArn=topic, Message=f"order worth {total}",
                    MessageAttributes={"total": {"DataType": "Number", "StringValue": str(total)}})

    for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]:
        print("queue got:", json.loads(m["Body"])["Message"])
    print("topic accepted:", sim.inspect("orders").messages)
    try:
        sns.publish(TopicArn=topic, Message="")
    except sns.exceptions.InvalidParameterException as e:
        print(e.response["Error"]["Code"], "-", e.response["Error"]["Message"])
```

<!-- output: examples/quickstart.py -->
```text
queue got: order worth 250
topic accepted: ['order worth 250', 'order worth 20']
InvalidParameter - Invalid parameter: Empty message
```

In pytest the fixtures come with the package:

```python
def test_order_is_announced(sns_client, sns_simulator):
    arn = sns_client.create_topic(Name="orders")["TopicArn"]
    sns_client.publish(TopicArn=arn, Message="order 7")
    assert sns_simulator.inspect("orders").messages == ["order 7"]
```

## How it works

```mermaid
flowchart LR
    C["your code"] -->|"boto3 call"| B["botocore<br/>validates and serializes"]
    B -->|"before-call event"| H{{"simulator hook"}}
    H --> E[("engine<br/>topics · subscriptions · clock")]
    E -->|"filter policy passes"| R["router"]
    R --> Q["SQS client<br/>(aws-sqs-simulator)"]
    R --> L["Lambda client or<br/>Python function"]
    R --> W["HTTP callable"]
    R --> D[("sim.deliveries")]
    E -->|"status + parsed response"| B
    B -->|"response or modeled exception"| C
```

botocore still validates parameters, runs the resource layer and raises modeled exceptions; the simulator only
supplies what SNS would have answered. Details: [how it works](docs/how-it-works.md).

## Documentation

| Guide | What is in it |
|---|---|
| [Getting started](docs/getting-started.md) | Install, pytest fixtures, wiring SQS and Lambda, inspecting topics |
| [Delivery](docs/delivery.md) | What each protocol receives, targets, confirmation, retries, dead-letter queues |
| [Filter policies](docs/filter-policies.md) | Every operator, both scopes, the limits, with examples that run |
| [Recipes](docs/recipes.md) | Fan-out, FIFO ordering, failure paths, MessageStructure, regions |
| [A pipeline with other simulators](https://github.com/phungmanhcuong/aws-lambda-simulator/blob/main/docs/recipes.md#a-pipeline-upload-queue-function-table) | An S3 upload, an SQS queue, a Lambda function and a DynamoDB table in one test |
| [Migrating](docs/migrating.md) | From moto's SNS; using it next to moto |
| [Reference](docs/reference.md) | The operations, `Simulator`, `Delivery`, `TopicView`, attributes |
| [Errors](docs/errors.md) | Which exception for which situation; batches; `NotSimulated` |
| [FAQ](docs/faq.md) | aioboto3, threads, time, signatures |
| [How it works](docs/how-it-works.md) | The botocore hook, the engine, the router, retries |
| [Limits](docs/limits.md) | What is not simulated, and what is not yet checked against real SNS |
| [Stories](docs/stories.md) | Every test, as Given / When / Then: what the simulator is checked to do |
| [Related projects](docs/related.md) | moto, LocalStack, and the sibling simulators |

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for the setup and the tests. Changes are
listed in [CHANGELOG.md](CHANGELOG.md).

## License

[Apache-2.0](LICENSE). Not affiliated with Amazon Web Services. "Amazon SNS" is a trademark of Amazon.com, Inc. or its
affiliates; see [NOTICE](NOTICE).
