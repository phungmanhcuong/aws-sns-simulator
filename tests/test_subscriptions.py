"""Subscriptions: protocols and endpoints, confirmation, attributes, listing, unsubscribing."""
import json

import pytest

Q = "arn:aws:sqs:us-east-1:123456789012:"
L = "arn:aws:lambda:us-east-1:123456789012:function:"


@pytest.fixture()
def topic(sns):
    return sns.create_topic(Name="orders")["TopicArn"]


def msg(info) -> str:
    return info.value.response["Error"]["Message"]


def test_sqs_and_lambda_subscriptions_are_confirmed_at_once(sns, topic):
    sqs = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"]
    lam = sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "worker:live")["SubscriptionArn"]
    assert sqs.startswith(topic + ":") and lam != sqs
    a = sns.get_subscription_attributes(SubscriptionArn=sqs)["Attributes"]
    assert a == {"Owner": "123456789012", "RawMessageDelivery": "false", "TopicArn": topic, "Endpoint": Q + "jobs",
                 "Protocol": "sqs", "SubscriptionArn": sqs, "PendingConfirmation": "false",
                 "ConfirmationWasAuthenticated": "true"}
    assert sns.subscribe(TopicArn=topic, Protocol="SQS", Endpoint=Q + "jobs")["SubscriptionArn"] == sqs
    assert sns.get_topic_attributes(TopicArn=topic)["Attributes"]["SubscriptionsConfirmed"] == "2"


def test_http_subscription_waits_for_confirmation(sns, topic):
    assert sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com/hook")["SubscriptionArn"] \
        == "pending confirmation"
    sim = sns.simulator
    (sent,) = sim.delivered(kind="SubscriptionConfirmation")
    doc = sent.json
    assert doc["Type"] == "SubscriptionConfirmation" and doc["TopicArn"] == topic
    assert doc["SubscribeURL"].endswith("&Token=" + doc["Token"])
    assert sent.headers["x-amz-sns-message-type"] == "SubscriptionConfirmation"
    assert "x-amz-sns-subscription-arn" not in sent.headers
    rows = sns.list_subscriptions_by_topic(TopicArn=topic)["Subscriptions"]
    assert rows[0]["SubscriptionArn"] == "PendingConfirmation"
    assert sns.get_topic_attributes(TopicArn=topic)["Attributes"]["SubscriptionsPending"] == "1"
    with pytest.raises(sns.exceptions.InvalidParameterException, match="Token"):
        sns.confirm_subscription(TopicArn=topic, Token="nope")
    arn = sns.confirm_subscription(TopicArn=topic, Token=doc["Token"], AuthenticateOnUnsubscribe="true")["SubscriptionArn"]
    assert sns.confirm_subscription(TopicArn=topic, Token=doc["Token"])["SubscriptionArn"] == arn
    a = sns.get_subscription_attributes(SubscriptionArn=arn)["Attributes"]
    assert a["PendingConfirmation"] == "false" and a["ConfirmationWasAuthenticated"] == "true"
    assert json.loads(a["EffectiveDeliveryPolicy"])["defaultHealthyRetryPolicy"]["numRetries"] == 3


def test_subscribing_again_while_pending_resends_the_confirmation(sns, topic):
    sns.subscribe(TopicArn=topic, Protocol="email", Endpoint="ops@example.com")
    arn = sns.subscribe(TopicArn=topic, Protocol="email", Endpoint="ops@example.com",
                        ReturnSubscriptionArn=True)["SubscriptionArn"]
    assert arn.startswith(topic + ":")
    sent = sns.simulator.delivered(kind="SubscriptionConfirmation")
    assert len(sent) == 2 and "SubscribeURL" not in sent[0].body and "Token=" in sent[0].body
    with pytest.raises(sns.exceptions.NotFoundException):        # a pending subscription has no attributes yet
        sns.get_subscription_attributes(SubscriptionArn=arn)
    assert sns.simulator.confirm_pending() == [arn]
    assert sns.get_subscription_attributes(SubscriptionArn=arn)["Attributes"]["PendingConfirmation"] == "false"


@pytest.mark.parametrize("protocol, endpoint, expected", [
    ("smtp", "a@b.c", "Invalid parameter: Amazon SNS does not support this protocol string: smtp"),
    ("sqs", "", "Invalid parameter: Endpoint"),
    ("sqs", "https://sqs.us-east-1.amazonaws.com/123456789012/q", "Invalid parameter: SQS endpoint ARN"),
    ("sqs", Q + "jobs.fifo", "Invalid parameter: Invalid parameter: Endpoint Reason: FIFO SQS Queues can not be"),
    ("lambda", "worker", "Invalid parameter: Lambda endpoint ARN"),
    ("http", "https://example.com", "Invalid parameter: Endpoint Reason: Endpoint must match the specified protocol"),
    ("https", "http://example.com", "Invalid parameter: Endpoint Reason: Endpoint must match the specified protocol"),
    ("email", "not-an-address", "Invalid parameter: Email address"),
    ("sms", "call me", "Invalid parameter: SMS endpoint"),
])
def test_endpoint_rules(sns, topic, protocol, endpoint, expected):
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.subscribe(TopicArn=topic, Protocol=protocol, Endpoint=endpoint)
    assert msg(e).startswith(expected)


def test_fifo_topics_take_sqs_queues_only(sns):
    fifo = sns.create_topic(Name="o.fifo", Attributes={"FifoTopic": "true"})["TopicArn"]
    assert sns.subscribe(TopicArn=fifo, Protocol="sqs", Endpoint=Q + "jobs.fifo")["SubscriptionArn"]
    assert sns.subscribe(TopicArn=fifo, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"]
    with pytest.raises(sns.exceptions.InvalidParameterException, match="Invalid protocol type: lambda"):
        sns.subscribe(TopicArn=fifo, Protocol="lambda", Endpoint=L + "worker")


def test_subscribe_to_a_missing_topic(sns):
    with pytest.raises(sns.exceptions.NotFoundException):
        sns.subscribe(TopicArn="arn:aws:sns:us-east-1:123456789012:missing", Protocol="sqs", Endpoint=Q + "jobs")


def test_subscribe_attributes(sns, topic):
    policy = json.dumps({"kind": ["paid"]})
    arn = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs", Attributes={
        "RawMessageDelivery": "True", "FilterPolicy": policy,
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": Q + "dead"})})["SubscriptionArn"]
    a = sns.get_subscription_attributes(SubscriptionArn=arn)["Attributes"]
    assert a["RawMessageDelivery"] == "true" and a["FilterPolicy"] == policy
    assert a["FilterPolicyScope"] == "MessageAttributes"
    assert sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs",
                         Attributes={"RawMessageDelivery": "true"})["SubscriptionArn"] == arn
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs", Attributes={"RawMessageDelivery": "false"})
    assert msg(e) == "Invalid parameter: Attributes Reason: Subscription already exists with different attributes"


@pytest.mark.parametrize("protocol, endpoint, attributes, expected", [
    ("sqs", Q + "j", {"Colour": "red"}, "Invalid parameter: Attributes Reason: Unknown attribute Colour"),
    ("lambda", L + "w", {"RawMessageDelivery": "true"},
     "Invalid parameter: Delivery protocol [lambda] does not support raw message delivery."),
    ("sqs", Q + "j", {"RawMessageDelivery": "yes"}, "Invalid parameter: Attributes Reason: RawMessageDelivery"),
    ("sqs", Q + "j", {"FilterPolicyScope": "Body"}, "Invalid parameter: Attributes Reason: FilterPolicyScope"),
    ("sqs", Q + "j", {"FilterPolicy": "{"}, "Invalid parameter: FilterPolicy: failed to parse JSON"),
    ("sqs", Q + "j", {"FilterPolicy": '{"a": {"b": ["c"]}}'}, "Invalid parameter: FilterPolicy: Filter policy scope"),
    ("sqs", Q + "j", {"RedrivePolicy": "{"}, "Invalid parameter: RedrivePolicy: failed to parse JSON"),
    ("sqs", Q + "j", {"RedrivePolicy": '{"deadLetterTargetArn": "x"}'}, "Invalid parameter: RedrivePolicy: dead"),
    ("sqs", Q + "j", {"DeliveryPolicy": "{}"}, "Invalid parameter: DeliveryPolicy: Delivery protocol [sqs]"),
    ("https", "https://e.com", {"DeliveryPolicy": "{"}, "Invalid parameter: DeliveryPolicy: failed to parse JSON"),
    ("sqs", Q + "j", {"SubscriptionRoleArn": "arn:aws:iam::123456789012:role/r"}, "Invalid parameter: Attributes"),
])
def test_subscription_attribute_rules(sns, topic, protocol, endpoint, attributes, expected):
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.subscribe(TopicArn=topic, Protocol=protocol, Endpoint=endpoint, Attributes=attributes)
    assert msg(e).startswith(expected)


def test_set_subscription_attributes(sns, topic):
    arn = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"]
    sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName="FilterPolicy",
                                    AttributeValue='{"a": ["c"]}')
    sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName="FilterPolicyScope", AttributeValue="MessageBody")
    sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName="FilterPolicy",
                                    AttributeValue='{"a": {"b": ["c"]}}')
    with pytest.raises(sns.exceptions.InvalidParameterException, match="does not support nested"):
        sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName="FilterPolicyScope",
                                        AttributeValue="MessageAttributes")
    sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName="FilterPolicy", AttributeValue="")
    a = sns.get_subscription_attributes(SubscriptionArn=arn)["Attributes"]
    assert "FilterPolicy" not in a and a["FilterPolicyScope"] == "MessageBody"
    with pytest.raises(sns.exceptions.InvalidParameterException, match="AttributeName"):
        sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName="Protocol", AttributeValue="http")
    from sns_simulator import NotSimulated
    with pytest.raises(NotSimulated, match="ReplayPolicy"):
        sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName="ReplayPolicy", AttributeValue="{}")


def test_unsubscribe(sns, topic):
    arn = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"]
    sns.unsubscribe(SubscriptionArn=arn)
    assert sns.get_topic_attributes(TopicArn=topic)["Attributes"]["SubscriptionsDeleted"] == "1"
    with pytest.raises(sns.exceptions.NotFoundException) as e:
        sns.unsubscribe(SubscriptionArn=arn)
    assert msg(e) == "Subscription does not exist"
    with pytest.raises(sns.exceptions.InvalidParameterException, match="SubscriptionArn"):
        sns.unsubscribe(SubscriptionArn="not-an-arn")


def test_unsubscribing_an_http_endpoint_tells_it(sns, topic):
    sns.subscribe(TopicArn=topic, Protocol="http", Endpoint="http://example.com/hook")
    (arn,) = sns.simulator.confirm_pending()
    sns.unsubscribe(SubscriptionArn=arn)
    (sent,) = sns.simulator.delivered(kind="UnsubscribeConfirmation")
    assert sent.json["Type"] == "UnsubscribeConfirmation" and sent.subscription_arn == arn


def test_list_subscriptions_pages(sns, topic):
    for i in range(150):
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=f"{Q}q{i}")
    first = sns.list_subscriptions()
    assert len(first["Subscriptions"]) == 100 and first["Subscriptions"][0] == {
        "SubscriptionArn": first["Subscriptions"][0]["SubscriptionArn"], "Owner": "123456789012", "Protocol": "sqs",
        "Endpoint": Q + "q0", "TopicArn": topic}
    second = sns.list_subscriptions_by_topic(TopicArn=topic, NextToken=first["NextToken"])
    assert len(second["Subscriptions"]) == 50 and "NextToken" not in second
