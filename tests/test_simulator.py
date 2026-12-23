"""The Simulator as tests use it: isolation, fail_next, reset, inspect, the clock, threads, what is not simulated.

Written as stories (mockkit): Given / When / Then."""
import os
import threading

import boto3
import botocore.client
import pytest
from botocore.config import Config
from botocore.stub import Stubber
from conftest import KW
from mockkit.story import feature
from sqs_simulator import Simulator as Sqs

from sns_simulator import Clock, Engine, NotSimulated, Simulator

pytestmark = feature("The simulator in a test")


def times_called(sim, name: str) -> int:
    return [n for n, _ in sim.calls].count(name)


def test_two_simulators_do_not_share_state(story):
    """Each test starts empty, even with a client made earlier."""
    story.given("a client, and a topic made in one simulator")
    client = boto3.client("sns", **KW)
    with Simulator():
        client.create_topic(Name="orders")
    with story.when("the client is used in another simulator") as listed:
        with Simulator():
            listed.value = client.list_topics()["Topics"]
    with story.then("there are no topics"):
        assert listed.value == []


def test_stop_restores_botocore_and_start_is_idempotent(story):
    """After the test boto3 is as it was."""
    story.given("a simulator that is started twice")
    original = botocore.client.BaseClient._make_api_call
    sim = Simulator()
    assert sim.start() is sim and sim.start() is sim
    boto3.client("sns", **KW).list_topics()
    with story.when("it is stopped twice"):
        sim.stop()
        sim.stop()
    with story.then("botocore's method is the original one"):
        assert botocore.client.BaseClient._make_api_call is original


def test_other_services_are_not_touched(story, sns):
    """Only SNS is simulated."""
    story.given("an STS client with a stubbed answer")
    sts = boto3.client("sts", **KW)
    with Stubber(sts) as stub:
        stub.add_response("get_caller_identity", {"Account": "111122223333"})
        with story.when("it is called while the simulator runs") as call:
            call.value = sts.get_caller_identity()["Account"]
    with story.then("the stub answered, and the simulator saw nothing"):
        assert call.value == "111122223333" and sns.simulator.calls == []


def test_fail_next(story, sns):
    """Retries can be tested: a client that makes 3 attempts does not notice one throttled call, but three."""
    sim = sns.simulator
    story.given("a topic, and a client in standard retry mode with 3 attempts")
    sns = boto3.client("sns", config=Config(retries={"mode": "standard", "total_max_attempts": 3}), **KW)
    topic = sns.create_topic(Name="orders")["TopicArn"]
    with story.when("the next Publish is throttled once") as once:
        sim.fail_next("Publish")
        once.value = sns.publish(TopicArn=topic, Message="x")
    with story.then("the message is published after one retry"):
        assert once.value["ResponseMetadata"]["RetryAttempts"] == 1
    with story.when("it is throttled three times") as thrice:
        sim.fail_next("Publish", times=3)
        sns.publish(TopicArn=topic, Message="y")
    with story.then("the caller gets the error, after 2 retries"):
        assert thrice.raised(sns.exceptions.ThrottledException)
        meta = thrice.error.response["ResponseMetadata"]
        assert (meta["HTTPStatusCode"], meta["RetryAttempts"], meta["MaxAttemptsReached"]) == (429, 2, True)
    with story.when("the next call, whatever it is, fails with NotFound") as other:
        sim.fail_next(code="NotFound", message="Topic does not exist", status=404)
        sns.list_topics()
    with story.then("it is not retried"):
        assert other.raised(sns.exceptions.NotFoundException) and times_called(sim, "ListTopics") == 1
    with story.then("one message arrived, in 5 attempts"):
        assert sim.inspect("orders").messages == ["x"] and times_called(sim, "Publish") == 5


def test_retries_follow_the_client_config(story):
    """How often a call is retried is the client's setting, as with real SNS."""
    with Simulator() as sim:
        story.given("a client with max_attempts 3, and one that makes a single attempt")
        three = boto3.client("sns", config=Config(retries={"mode": "standard", "max_attempts": 3}), **KW)
        one = boto3.client("sns", config=Config(retries={"mode": "standard", "total_max_attempts": 1}), **KW)
        with story.when("two calls of the first fail with 500") as first:
            sim.fail_next("ListTopics", code="InternalError", message="Internal error", status=500, times=2)
            first.value = three.list_topics()["ResponseMetadata"]["RetryAttempts"]
        with story.then("the third succeeds"):
            assert first.value == 2
        with story.when("one call of the second is throttled") as second:
            sim.fail_next("ListTopics")
            one.list_topics()
        with story.then("the caller gets the error"):
            assert second.raised(one.exceptions.ThrottledException) and times_called(sim, "ListTopics") == 4


def test_reset_keeps_clock_and_targets(story, sns):
    """reset() empties the simulator between two parts of a test."""
    sim = sns.simulator
    story.given("a simulator with a topic, 10 seconds ahead")
    sns.create_topic(Name="orders")
    sim.clock.advance(10)
    with story.when("it is reset"):
        sim.reset()
    with story.then("topics, calls and deliveries are gone; the clock stays"):
        assert sns.list_topics()["Topics"] == [] and sim.calls == [("ListTopics", {})] and sim.clock.offset == 10
        assert sim.deliveries == []


def test_inspect(story, sns):
    """A test reads a topic without calling SNS."""
    story.given("a topic with a tag and a pending subscription")
    topic = sns.create_topic(Name="orders", Tags=[{"Key": "a", "Value": "b"}])["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com")
    with story.when("it is inspected by its ARN") as inspected:
        inspected.value = view = sns.simulator.inspect(topic)
    with story.then("the view shows the topic, its tags and the subscription with its token"):
        assert view.arn == topic and view.fifo is False and view.tags == {"a": "b"}
        (sub,) = view.subscriptions
        assert sub.pending and sub.protocol == "https" and len(sub.token) == 128
    with story.then("name and region find it too"):
        assert sns.simulator.inspect("orders", region="us-east-1").arn == topic
    with story.when("a missing topic is inspected") as missing:
        sns.simulator.inspect("missing")
    with story.then("it is a KeyError"):
        assert missing.raised(KeyError)


def test_a_shared_clock(story):
    """Several simulators can run on one clock."""
    story.given("a clock that is 5 seconds ahead")
    clock = Clock()
    clock.advance(5)
    with story.when("a simulator is made with it") as made:
        with Simulator(clock=clock) as sim:
            made.value = sim.clock is clock and sim.engine.clock is clock
    with story.then("it uses that clock"):
        assert made.value


def test_the_sqs_simulator_clock_is_used(story):
    """Topics and queues agree on the time without a setting."""
    story.given("an SQS simulator")
    queues = Sqs()
    with story.when("an SNS simulator is made that delivers to it") as made:
        made.value = Simulator(sqs=queues)
    with story.then("both have the same clock"):
        assert made.value.clock is queues.clock


def test_threads(story, sns):
    """Calls from several threads do not lose messages."""
    story.given("a topic")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    client = boto3.client("sns", **KW)

    def work(n):
        for i in range(20):
            client.publish(TopicArn=topic, Message=f"{n}-{i}")

    with story.when("5 threads publish 20 messages each"):
        threads = [threading.Thread(target=work, args=(n,)) for n in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    with story.then("all 100 are there"):
        assert len(sns.simulator.inspect("orders").messages) == 100


@pytest.mark.parametrize("name, params", [
    ("create_platform_application", {"Name": "a", "Platform": "GCM", "Attributes": {}}),
    ("get_sms_attributes", {}),
    ("check_if_phone_number_is_opted_out", {"phoneNumber": "+15555550100"}),
    ("get_data_protection_policy", {"ResourceArn": "arn:aws:sns:us-east-1:123456789012:t"}),
], ids=["platform", "sms", "opt-out", "data-protection"])
def test_outside_the_scope_says_so(story, sns, name, params):
    """An operation that is not simulated never returns a guess."""
    story.given("a simulator")
    with story.when(f"{name} is called") as call:
        getattr(sns, name)(**params)
    with story.then("NotSimulated is raised"):
        assert call.raised(NotSimulated)


@pytest.mark.parametrize("protocol", ["application", "firehose"])
def test_protocols_outside_the_scope(story, sns, protocol):
    """A protocol that is not simulated is named."""
    story.given("a topic")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    with story.when(f"an endpoint is subscribed with the protocol {protocol}") as subscribed:
        sns.subscribe(TopicArn=topic, Protocol=protocol, Endpoint="arn:aws:x")
    with story.then("NotSimulated is raised"):
        assert subscribed.raised(NotSimulated, match=protocol)


def test_engine_without_callbacks(story):
    """The engine works on its own, without boto3 and without anyone to deliver to."""
    story.given("an engine with a topic that has a web endpoint and a queue")
    engine = Engine()
    arn = engine.call("CreateTopic", {"Name": "t"}, {})["TopicArn"]
    engine.call("Subscribe", {"TopicArn": arn, "Protocol": "https", "Endpoint": "https://e.com"}, {})
    engine.call("Subscribe", {"TopicArn": arn, "Protocol": "sqs", "Endpoint": "arn:aws:sqs:us-east-1:123456789012:q"}, {})
    sub = next(s for s in engine.subscriptions.values() if s.protocol == "sqs")
    with story.when("a message is published and the queue unsubscribed") as used:
        used.value = engine.call("Publish", {"TopicArn": arn, "Message": "x"}, {})
        engine.call("Unsubscribe", {"SubscriptionArn": sub.arn}, {})
    with story.then("both work"):
        assert used.value["MessageId"] and sub.arn not in engine.subscriptions and sub.shown_arn == sub.arn


def test_pytest_fixtures(story, sns_client, sns_simulator):
    """The package's fixtures start a simulator and set dummy credentials for the code under test."""
    story.given("the fixtures sns_client and sns_simulator")
    arn = sns_client.create_topic(Name="orders")["TopicArn"]
    with story.when("the code under test makes its own client and publishes"):
        boto3.client("sns").publish(TopicArn=arn, Message="from code")
    with story.then("the simulator has the message"):
        assert sns_simulator.inspect("orders").messages == ["from code"]
    with story.then("no real credentials are in the environment"):
        assert os.environ["AWS_ACCESS_KEY_ID"] == "testing" and "AWS_PROFILE" not in os.environ
