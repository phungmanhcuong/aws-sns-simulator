import json

import boto3
import pytest

from sns_simulator import Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing")


@pytest.fixture()
def sns():
    """A boto3 SNS client answered by a fresh simulator (as `sns.simulator`)."""
    with Simulator() as sim:
        client = boto3.client("sns", **KW)
        client.simulator = sim
        yield client


@pytest.fixture()
def wired():
    """SNS delivering into aws-sqs-simulator: (sns client, sqs client, sns simulator)."""
    from sqs_simulator import Simulator as Sqs
    with Sqs() as queues, Simulator(sqs=queues) as sim:
        yield boto3.client("sns", **KW), boto3.client("sqs", **KW), sim


def queue(sqs, name: str, **attributes):
    """Create a queue; returns (url, arn)."""
    url = sqs.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
    return url, sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]


def bodies(sqs, url: str) -> list:
    got = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, MessageAttributeNames=["All"]).get("Messages", [])
    return got


def attrs(**values) -> dict:
    """Message attributes from Python values: str -> String, int/float -> Number, list -> String.Array."""
    out = {}
    for k, v in values.items():
        if isinstance(v, list):
            out[k] = {"DataType": "String.Array", "StringValue": json.dumps(v)}
        elif isinstance(v, (int, float)):
            out[k] = {"DataType": "Number", "StringValue": str(v)}
        elif isinstance(v, bytes):
            out[k] = {"DataType": "Binary", "BinaryValue": v}
        else:
            out[k] = {"DataType": "String", "StringValue": v}
    return out


# the fixtures are loaded here, after pytest-cov has started; pyproject.toml turns off the pytest11 entry point, which
# would import the package earlier. PLUGIN_INSTALLED tells the docs test whether a child pytest gets the entry point.
import importlib.metadata as _md  # noqa: E402

PLUGIN_INSTALLED = any(ep.value == "sns_simulator.pytest_plugin" for ep in _md.entry_points(group="pytest11"))
pytest_plugins = ["sns_simulator.pytest_plugin"]
