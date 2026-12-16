"""pytest fixtures, registered through the `pytest11` entry point when aws-sns-simulator is installed.

    def test_publish(sns_client, sns_simulator):
        arn = sns_client.create_topic(Name="orders")["TopicArn"]
        sns_client.publish(TopicArn=arn, Message="hello")
        assert sns_simulator.inspect("orders").messages == ["hello"]

`sns_simulator` is a started Simulator, stopped after the test. `sns_client` is a boto3 SNS client in us-east-1 with
dummy credentials, answered by that simulator. AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_DEFAULT_REGION and
AWS_REGION are set to dummy values for the test (AWS_PROFILE, AWS_DEFAULT_PROFILE, AWS_SESSION_TOKEN, AWS_ENDPOINT_URL
removed), so code that makes its own client does not look for real credentials.
"""
import pytest


@pytest.fixture()
def sns_simulator(monkeypatch):
    from .hook import Simulator
    for name, value in (("AWS_ACCESS_KEY_ID", "testing"), ("AWS_SECRET_ACCESS_KEY", "testing"),
                        ("AWS_DEFAULT_REGION", "us-east-1"), ("AWS_REGION", "us-east-1")):
        monkeypatch.setenv(name, value)
    for name in ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_SESSION_TOKEN", "AWS_ENDPOINT_URL"):
        monkeypatch.delenv(name, raising=False)
    with Simulator() as sim:
        yield sim


@pytest.fixture()
def sns_client(sns_simulator):
    import boto3
    return boto3.client("sns", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing")
