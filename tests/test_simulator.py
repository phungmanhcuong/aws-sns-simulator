"""The Simulator as tests use it: isolation, fail_next, reset, inspect, the clock, threads, what is not simulated."""
import threading

import boto3
import botocore.client
import pytest
from conftest import KW

from sns_simulator import Clock, Engine, NotSimulated, Simulator


def test_two_simulators_do_not_share_state():
    client = boto3.client("sns", **KW)
    with Simulator():
        client.create_topic(Name="orders")
    with Simulator():
        assert client.list_topics()["Topics"] == []


def test_stop_restores_botocore_and_start_is_idempotent():
    original = botocore.client.BaseClient._make_api_call
    sim = Simulator()
    assert sim.start() is sim and sim.start() is sim
    boto3.client("sns", **KW).list_topics()
    sim.stop()
    sim.stop()
    assert botocore.client.BaseClient._make_api_call is original


def test_other_services_are_not_touched(sns):
    from botocore.stub import Stubber
    sts = boto3.client("sts", **KW)
    with Stubber(sts) as stub:
        stub.add_response("get_caller_identity", {"Account": "111122223333"})
        assert sts.get_caller_identity()["Account"] == "111122223333"
    assert sns.simulator.calls == []


def test_fail_next(sns):
    """A client in standard retry mode (3 attempts) retries a
    throttled call: one failure is not seen, three are."""
    from botocore.config import Config
    sim = sns.simulator
    sns = boto3.client("sns", config=Config(retries={"mode": "standard", "total_max_attempts": 3}), **KW)
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sim.fail_next("Publish")
    out = sns.publish(TopicArn=topic, Message="x")
    assert out["ResponseMetadata"]["RetryAttempts"] == 1
    sim.fail_next("Publish", times=3)
    with pytest.raises(sns.exceptions.ThrottledException) as e:
        sns.publish(TopicArn=topic, Message="y")
    meta = e.value.response["ResponseMetadata"]
    assert (meta["HTTPStatusCode"], meta["RetryAttempts"], meta["MaxAttemptsReached"]) == (429, 2, True)
    sim.fail_next(code="NotFound", message="Topic does not exist", status=404)       # not retried
    with pytest.raises(sns.exceptions.NotFoundException):
        sns.list_topics()
    assert sim.inspect("orders").messages == ["x"]
    assert [n for n, _ in sim.calls].count("Publish") == 5


def test_retries_follow_the_client_config():
    from botocore.config import Config
    with Simulator() as sim:
        sns = boto3.client("sns", config=Config(retries={"mode": "standard", "max_attempts": 3}), **KW)
        sim.fail_next("ListTopics", code="InternalError", message="Internal error", status=500, times=2)
        assert sns.list_topics()["ResponseMetadata"]["RetryAttempts"] == 2     # max_attempts counts retries
        none = boto3.client("sns", config=Config(retries={"mode": "standard", "total_max_attempts": 1}), **KW)
        sim.fail_next("ListTopics")
        with pytest.raises(none.exceptions.ThrottledException):
            none.list_topics()
        assert [n for n, _ in sim.calls].count("ListTopics") == 4


def test_reset_keeps_clock_and_targets(sns):
    sim = sns.simulator
    sns.create_topic(Name="orders")
    sim.clock.advance(10)
    sim.reset()
    assert sns.list_topics()["Topics"] == [] and sim.calls == [("ListTopics", {})] and sim.clock.offset == 10
    assert sim.deliveries == []


def test_inspect(sns):
    topic = sns.create_topic(Name="orders", Tags=[{"Key": "a", "Value": "b"}])["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com")
    view = sns.simulator.inspect(topic)
    assert view.arn == topic and view.fifo is False and view.tags == {"a": "b"}
    (sub,) = view.subscriptions
    assert sub.pending and sub.protocol == "https" and len(sub.token) == 128
    assert sns.simulator.inspect("orders", region="us-east-1").arn == topic
    with pytest.raises(KeyError):
        sns.simulator.inspect("missing")


def test_a_shared_clock(sns):
    clock = Clock()
    clock.advance(5)
    with Simulator(clock=clock) as sim:
        assert sim.clock is clock and sim.engine.clock is clock


def test_the_sqs_simulator_clock_is_used():
    from sqs_simulator import Simulator as Sqs
    queues = Sqs()
    assert Simulator(sqs=queues).clock is queues.clock


def test_threads(sns):
    topic = sns.create_topic(Name="orders")["TopicArn"]
    client = boto3.client("sns", **KW)

    def work(n):
        for i in range(20):
            client.publish(TopicArn=topic, Message=f"{n}-{i}")

    threads = [threading.Thread(target=work, args=(n,)) for n in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(sns.simulator.inspect("orders").messages) == 100


@pytest.mark.parametrize("call", [
    lambda c: c.create_platform_application(Name="a", Platform="GCM", Attributes={}),
    lambda c: c.get_sms_attributes(),
    lambda c: c.check_if_phone_number_is_opted_out(phoneNumber="+15555550100"),
    lambda c: c.get_data_protection_policy(ResourceArn="arn:aws:sns:us-east-1:123456789012:t"),
])
def test_outside_the_scope_says_so(sns, call):
    with pytest.raises(NotSimulated):
        call(sns)


def test_protocols_outside_the_scope(sns):
    topic = sns.create_topic(Name="orders")["TopicArn"]
    for protocol in ("application", "firehose"):
        with pytest.raises(NotSimulated, match=protocol):
            sns.subscribe(TopicArn=topic, Protocol=protocol, Endpoint="arn:aws:x")


def test_engine_without_callbacks():
    engine = Engine()
    arn = engine.call("CreateTopic", {"Name": "t"}, {})["TopicArn"]
    engine.call("Subscribe", {"TopicArn": arn, "Protocol": "https", "Endpoint": "https://e.com"}, {})
    engine.call("Subscribe", {"TopicArn": arn, "Protocol": "sqs", "Endpoint": "arn:aws:sqs:us-east-1:123456789012:q"},
                {})
    sub = next(s for s in engine.subscriptions.values() if s.protocol == "sqs")
    engine.call("Publish", {"TopicArn": arn, "Message": "x"}, {})
    engine.call("Unsubscribe", {"SubscriptionArn": sub.arn}, {})
    assert sub.shown_arn == sub.arn


def test_pytest_fixtures(sns_client, sns_simulator, monkeypatch):
    import os
    arn = sns_client.create_topic(Name="orders")["TopicArn"]
    boto3.client("sns").publish(TopicArn=arn, Message="from code")      # a client made by the code under test
    assert sns_simulator.inspect("orders").messages == ["from code"]
    assert os.environ["AWS_ACCESS_KEY_ID"] == "testing" and "AWS_PROFILE" not in os.environ
