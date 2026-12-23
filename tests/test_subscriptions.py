"""Subscriptions: protocols and endpoints, confirmation, attributes, listing, unsubscribing.

Written as stories (mockkit): Given / When / Then."""
import json

import pytest
from mockkit.story import feature

from sns_simulator import NotSimulated

pytestmark = feature("Subscriptions")

Q = "arn:aws:sqs:us-east-1:123456789012:"
L = "arn:aws:lambda:us-east-1:123456789012:function:"


@pytest.fixture()
def topic(sns):
    return sns.create_topic(Name="orders")["TopicArn"]


def attributes(sns, arn) -> dict:
    return sns.get_subscription_attributes(SubscriptionArn=arn)["Attributes"]


def refused(sns, result, start: str) -> bool:
    """InvalidParameter, with a message that starts like this."""
    return result.raised(sns.exceptions.InvalidParameterException) and \
        result.error.response["Error"]["Message"].startswith(start)


def test_sqs_and_lambda_subscriptions_are_confirmed_at_once(story, sns, topic):
    """Queues and functions receive messages right after Subscribe."""
    story.given("a topic")
    with story.when("a queue and a function are subscribed") as subscribed:
        subscribed.value = sqs, lam = [
            sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"],
            sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "worker:live")["SubscriptionArn"]]
    with story.then("each has an ARN of its own under the topic, and both count as confirmed"):
        assert sqs.startswith(topic + ":") and lam != sqs
        assert sns.get_topic_attributes(TopicArn=topic)["Attributes"]["SubscriptionsConfirmed"] == "2"
    with story.then("the queue's subscription has the default attributes"):
        assert attributes(sns, sqs) == {
            "Owner": "123456789012", "RawMessageDelivery": "false", "TopicArn": topic, "Endpoint": Q + "jobs", "Protocol": "sqs",
            "SubscriptionArn": sqs, "PendingConfirmation": "false", "ConfirmationWasAuthenticated": "true"}
    with story.then("subscribing the queue again returns the same subscription"):
        assert sns.subscribe(TopicArn=topic, Protocol="SQS", Endpoint=Q + "jobs")["SubscriptionArn"] == sqs


def test_http_subscription_waits_for_confirmation(story, sns, topic):
    """A web endpoint gets a token first; the subscription starts when it is sent back."""
    story.given("a topic")
    with story.when("a web endpoint is subscribed") as subscribed:
        subscribed.value = sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com/hook")["SubscriptionArn"]
    with story.then("the subscription is pending, in the answer, the list and the count"):
        assert subscribed.value == "pending confirmation"
        assert sns.list_subscriptions_by_topic(TopicArn=topic)["Subscriptions"][0]["SubscriptionArn"] == "PendingConfirmation"
        assert sns.get_topic_attributes(TopicArn=topic)["Attributes"]["SubscriptionsPending"] == "1"
    (sent,) = sns.simulator.delivered(kind="SubscriptionConfirmation")
    doc = sent.json
    with story.then("the endpoint was sent a token and a link that holds it"):
        assert doc["Type"] == "SubscriptionConfirmation" and doc["TopicArn"] == topic
        assert doc["SubscribeURL"].endswith("&Token=" + doc["Token"])
        assert sent.headers["x-amz-sns-message-type"] == "SubscriptionConfirmation"
        assert "x-amz-sns-subscription-arn" not in sent.headers
    with story.when("it is confirmed with another token") as wrong:
        sns.confirm_subscription(TopicArn=topic, Token="nope")
    with story.then("that is refused"):
        assert wrong.raised(sns.exceptions.InvalidParameterException, match="Token")
    with story.when("it is confirmed with the token, twice") as confirmed:
        arn = sns.confirm_subscription(TopicArn=topic, Token=doc["Token"], AuthenticateOnUnsubscribe="true")["SubscriptionArn"]
        confirmed.value = sns.confirm_subscription(TopicArn=topic, Token=doc["Token"])["SubscriptionArn"]
    with story.then("both answers name the same subscription, and it is confirmed"):
        a = attributes(sns, arn)
        assert confirmed.value == arn
        assert a["PendingConfirmation"] == "false" and a["ConfirmationWasAuthenticated"] == "true"
        assert json.loads(a["EffectiveDeliveryPolicy"])["defaultHealthyRetryPolicy"]["numRetries"] == 3


def test_subscribing_again_while_pending_resends_the_confirmation(story, sns, topic):
    """Who lost the confirmation mail subscribes again and gets another."""
    story.given("a mail address that is subscribed and not confirmed")
    sns.subscribe(TopicArn=topic, Protocol="email", Endpoint="ops@example.com")
    with story.when("it is subscribed again, asking for the ARN") as again:
        again.value = arn = sns.subscribe(TopicArn=topic, Protocol="email", Endpoint="ops@example.com",
                                          ReturnSubscriptionArn=True)["SubscriptionArn"]
    with story.then("the ARN is returned and a second confirmation was sent, as text"):
        sent = sns.simulator.delivered(kind="SubscriptionConfirmation")
        assert arn.startswith(topic + ":") and len(sent) == 2
        assert "SubscribeURL" not in sent[0].body and "Token=" in sent[0].body
    with story.when("its attributes are read while it is pending") as read:
        attributes(sns, arn)
    with story.then("they are not found yet"):
        assert read.raised(sns.exceptions.NotFoundException)
    with story.when("the test confirms what is pending") as confirmed:
        confirmed.value = sns.simulator.confirm_pending()
    with story.then("the subscription is confirmed"):
        assert confirmed.value == [arn] and attributes(sns, arn)["PendingConfirmation"] == "false"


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
], ids=["smtp", "no-endpoint", "queue-url", "fifo-queue", "function-name", "http-with-https", "https-with-http", "mail", "phone"])
def test_endpoint_rules(story, sns, topic, protocol, endpoint, expected):
    """An endpoint that does not fit its protocol is refused, with the reason."""
    story.given("a topic")
    with story.when(f"{endpoint!r} is subscribed with the protocol {protocol}") as subscribed:
        sns.subscribe(TopicArn=topic, Protocol=protocol, Endpoint=endpoint)
    with story.then(f"the answer is {expected!r}"):
        assert refused(sns, subscribed, expected)


def test_fifo_topics_take_sqs_queues_only(story, sns):
    """A FIFO topic delivers to queues, of both kinds, and to nothing else."""
    story.given("a FIFO topic")
    fifo = sns.create_topic(Name="o.fifo", Attributes={"FifoTopic": "true"})["TopicArn"]
    with story.then("a FIFO queue and a standard queue can be subscribed"):
        assert sns.subscribe(TopicArn=fifo, Protocol="sqs", Endpoint=Q + "jobs.fifo")["SubscriptionArn"]
        assert sns.subscribe(TopicArn=fifo, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"]
    with story.when("a function is subscribed") as function:
        sns.subscribe(TopicArn=fifo, Protocol="lambda", Endpoint=L + "worker")
    with story.then("it is refused"):
        assert function.raised(sns.exceptions.InvalidParameterException, match="Invalid protocol type: lambda")


def test_subscribe_to_a_missing_topic(story, sns):
    """Subscribing does not create a topic."""
    story.given("no topics")
    with story.when("a queue is subscribed to one") as subscribed:
        sns.subscribe(TopicArn="arn:aws:sns:us-east-1:123456789012:missing", Protocol="sqs", Endpoint=Q + "jobs")
    with story.then("the topic is not found"):
        assert subscribed.raised(sns.exceptions.NotFoundException)


def test_subscribe_attributes(story, sns, topic):
    """Attributes can be given with Subscribe; a second Subscribe never changes them."""
    story.given("a queue subscribed with raw delivery, a filter policy and a dead-letter queue")
    policy = json.dumps({"kind": ["paid"]})
    arn = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs", Attributes={
        "RawMessageDelivery": "True", "FilterPolicy": policy,
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": Q + "dead"})})["SubscriptionArn"]
    with story.then("they are returned, with the default scope of the filter"):
        a = attributes(sns, arn)
        assert a["RawMessageDelivery"] == "true" and a["FilterPolicy"] == policy
        assert a["FilterPolicyScope"] == "MessageAttributes"
    with story.then("subscribing again with one of the same values returns the subscription"):
        assert sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs",
                             Attributes={"RawMessageDelivery": "true"})["SubscriptionArn"] == arn
    with story.when("it is subscribed again with another value") as other:
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs", Attributes={"RawMessageDelivery": "false"})
    with story.then("it is refused"):
        assert other.raised(sns.exceptions.InvalidParameterException,
                            match="Invalid parameter: Attributes Reason: Subscription already exists with different attributes$")


@pytest.mark.parametrize("protocol, endpoint, given, expected", [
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
], ids=["unknown", "raw-lambda", "raw-yes", "scope", "filter-json", "filter-nested", "redrive-json", "redrive-arn",
        "delivery-sqs", "delivery-json", "role"])
def test_subscription_attribute_rules(story, sns, topic, protocol, endpoint, given, expected):
    """An attribute that SNS refuses is refused, with the reason."""
    story.given("a topic")
    with story.when(f"a subscription with the protocol {protocol} is made with {given}") as subscribed:
        sns.subscribe(TopicArn=topic, Protocol=protocol, Endpoint=endpoint, Attributes=given)
    with story.then(f"the answer is {expected!r}"):
        assert refused(sns, subscribed, expected)


def test_set_subscription_attributes(story, sns, topic):
    """A filter policy and its scope can be changed later, as long as they fit each other."""
    story.given("a subscribed queue")
    arn = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"]

    def put(name, value):
        sns.set_subscription_attributes(SubscriptionArn=arn, AttributeName=name, AttributeValue=value)

    with story.when("it gets a filter policy, then the scope MessageBody and a nested policy"):
        put("FilterPolicy", '{"a": ["c"]}')
        put("FilterPolicyScope", "MessageBody")
        put("FilterPolicy", '{"a": {"b": ["c"]}}')
    with story.when("the scope is set back to MessageAttributes") as scope:
        put("FilterPolicyScope", "MessageAttributes")
    with story.then("it is refused: attributes have no nested keys"):
        assert scope.raised(sns.exceptions.InvalidParameterException, match="does not support nested")
    with story.when("the filter policy is set to an empty value"):
        put("FilterPolicy", "")
    with story.then("it is gone and the scope stays"):
        a = attributes(sns, arn)
        assert "FilterPolicy" not in a and a["FilterPolicyScope"] == "MessageBody"
    with story.when("the protocol is set") as protocol:
        put("Protocol", "http")
    with story.then("it is refused"):
        assert protocol.raised(sns.exceptions.InvalidParameterException, match="AttributeName")
    with story.when("a replay policy is set") as replay:
        put("ReplayPolicy", "{}")
    with story.then("NotSimulated is raised"):
        assert replay.raised(NotSimulated, match="ReplayPolicy")


def test_unsubscribe(story, sns, topic):
    """A subscription is removed once."""
    story.given("a subscribed queue")
    arn = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")["SubscriptionArn"]
    with story.when("it is unsubscribed"):
        sns.unsubscribe(SubscriptionArn=arn)
    with story.then("the topic counts a deleted subscription"):
        assert sns.get_topic_attributes(TopicArn=topic)["Attributes"]["SubscriptionsDeleted"] == "1"
    with story.when("it is unsubscribed again") as again:
        sns.unsubscribe(SubscriptionArn=arn)
    with story.then("it does not exist"):
        assert again.raised(sns.exceptions.NotFoundException, match="Subscription does not exist$")
    with story.when("something that is no ARN is unsubscribed") as malformed:
        sns.unsubscribe(SubscriptionArn="not-an-arn")
    with story.then("the parameter is refused"):
        assert malformed.raised(sns.exceptions.InvalidParameterException, match="SubscriptionArn")


def test_unsubscribing_an_http_endpoint_tells_it(story, sns, topic):
    """A web endpoint is told that it was unsubscribed."""
    story.given("a confirmed web endpoint")
    sns.subscribe(TopicArn=topic, Protocol="http", Endpoint="http://example.com/hook")
    (arn,) = sns.simulator.confirm_pending()
    with story.when("it is unsubscribed"):
        sns.unsubscribe(SubscriptionArn=arn)
    with story.then("it was sent an UnsubscribeConfirmation"):
        (sent,) = sns.simulator.delivered(kind="UnsubscribeConfirmation")
        assert sent.json["Type"] == "UnsubscribeConfirmation" and sent.subscription_arn == arn


def test_list_subscriptions_pages(story, sns, topic):
    """Subscriptions are listed 100 at a time, in the order they were made."""
    story.given("a topic with 150 subscriptions")
    for i in range(150):
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=f"{Q}q{i}")
    with story.when("they are listed") as listed:
        listed.value = first = sns.list_subscriptions()
    with story.then("the first page has 100, the oldest first"):
        assert len(first["Subscriptions"]) == 100 and first["Subscriptions"][0] == {
            "SubscriptionArn": first["Subscriptions"][0]["SubscriptionArn"], "Owner": "123456789012", "Protocol": "sqs",
            "Endpoint": Q + "q0", "TopicArn": topic}
    with story.when("the topic's list goes on from the token") as rest:
        rest.value = sns.list_subscriptions_by_topic(TopicArn=topic, NextToken=first["NextToken"])
    with story.then("the last page has 50 and no token"):
        assert len(rest.value["Subscriptions"]) == 50 and "NextToken" not in rest.value
