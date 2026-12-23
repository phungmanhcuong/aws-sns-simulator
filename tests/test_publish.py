"""Publish and PublishBatch: message rules, MessageStructure, FIFO ordering and deduplication.

Written as stories (mockkit): Given / When / Then."""
import json

import pytest
from conftest import attrs
from mockkit.story import feature

from sns_simulator import NotSimulated

pytestmark = feature("Publishing")

Q = "arn:aws:sqs:us-east-1:123456789012:"


@pytest.fixture()
def topic(sns):
    return sns.create_topic(Name="orders")["TopicArn"]


@pytest.fixture()
def fifo(sns):
    return sns.create_topic(Name="orders.fifo", Attributes={"FifoTopic": "true"})["TopicArn"]


def refused(sns, result, start: str) -> bool:
    """InvalidParameter, with a message that starts like this."""
    return result.raised(sns.exceptions.InvalidParameterException) and \
        result.error.response["Error"]["Message"].startswith(start)


def test_publish_keeps_the_message(story, sns, topic):
    """A test can look at what the code under test published."""
    story.given("a topic")
    with story.when("a message with a subject and an attribute is published") as published:
        published.value = out = sns.publish(TopicArn=topic, Message="hello", Subject="Greeting", MessageAttributes=attrs(kind="x"))
    with story.then("the answer is a message id"):
        assert set(out) == {"MessageId", "ResponseMetadata"}
    with story.then("inspect() shows the message"):
        view = sns.simulator.inspect("orders")
        assert view.messages == ["hello"] and view.published[0].subject == "Greeting"
        assert view.published[0].message_id == out["MessageId"]
    with story.then("a message sent to TargetArn gets another id"):
        assert sns.publish(TargetArn=topic, Message="again")["MessageId"] != out["MessageId"]


@pytest.mark.parametrize("params, expected", [
    ({"Message": ""}, "Invalid parameter: Empty message"),
    ({"Message": "x" * 262145}, "Invalid parameter: Message too long"),
    ({"Message": "x" * 262140, "MessageAttributes": attrs(k="vvvvvv")}, "Invalid parameter: Message too long"),
    ({"Message": "x", "Subject": "line\nbreak"}, "Invalid parameter: Subject"),
    ({"Message": "x", "Subject": "s" * 101}, "Invalid parameter: Subject"),
    ({"Message": "x", "MessageStructure": "xml"}, "Invalid parameter: MessageStructure"),
    ({"Message": "not json", "MessageStructure": "json"}, "Invalid parameter: Message Structure - JSON message body"),
    ({"Message": '{"sqs": "x"}', "MessageStructure": "json"}, "Invalid parameter: Message Structure - No default"),
    ({"Message": '{"default": "x", "sqs": {"a": 1}}', "MessageStructure": "json"},
     "Invalid parameter: Message Structure - JSON message body"),
    ({"Message": "x", "MessageDeduplicationId": "d"}, "Invalid parameter: MessageDeduplicationId Reason"),
    ({"Message": "x", "MessageAttributes": attrs(**{"AWS.x": "v"})}, "Invalid parameter: MessageAttributes Reason"),
    ({"Message": "x", "MessageAttributes": attrs(**{"a..b": "v"})}, "Invalid parameter: MessageAttributes Reason"),
], ids=["empty", "too-long", "too-long-with-attributes", "subject-line-break", "long-subject", "structure-xml",
        "structure-no-json", "structure-no-default", "structure-object", "dedup-on-standard", "reserved-name", "two-dots"])
def test_message_rules(story, sns, topic, params, expected):
    """A message that SNS refuses is refused, with the reason."""
    story.given("a topic")
    with story.when("the message is published") as published:
        sns.publish(TopicArn=topic, **params)
    with story.then(f"the answer is {expected!r}"):
        assert refused(sns, published, expected)


@pytest.mark.parametrize("attribute, expected", [
    ({"DataType": "Colour", "StringValue": "red"}, "has an invalid message attribute type"),
    ({"DataType": "String", "StringValue": ""}, "must contain non-empty message attribute value"),
    ({"DataType": "Binary", "BinaryValue": b""}, "must contain non-empty message attribute value"),
    ({"DataType": "Number", "StringValue": "ten"}, "Could not cast message attribute 'a' value to number."),
    ({"DataType": "Number", "StringValue": "1e10"}, "is out of the supported range"),
    ({"DataType": "Number", "StringValue": "1.123456"}, "is out of the supported range"),
    ({"DataType": "String.Array", "StringValue": "[{}]"}, "must be a JSON array"),
    ({"DataType": "String.Array", "StringValue": "nope"}, "must be a JSON array"),
], ids=["type", "empty-text", "empty-binary", "no-number", "large", "digits", "array-of-objects", "no-array"])
def test_attribute_values(story, sns, topic, attribute, expected):
    """A message attribute whose value does not fit its type is refused."""
    story.given(f"the message attribute {attribute}")
    with story.when("a message is published with it") as published:
        sns.publish(TopicArn=topic, Message="x", MessageAttributes={"a": attribute})
    with story.then(f"the answer says that it {expected!r}"):
        assert published.raised(sns.exceptions.InvalidParameterValueException)
        assert expected in published.error.response["Error"]["Message"]


def test_publish_targets(story, sns, topic):
    """A message goes to a topic that exists; phones and app endpoints are not simulated."""
    story.given("a topic orders")
    with story.when("a message is published to nothing") as nowhere:
        sns.publish(Message="x")
    with story.then("a target is asked for"):
        assert nowhere.raised(sns.exceptions.InvalidParameterException,
                              match="Invalid parameter: TopicArn or TargetArn Reason: no value for required parameter$")
    with story.when("it is published to a missing topic") as missing:
        sns.publish(TopicArn=topic + "-missing", Message="x")
    with story.then("the topic is not found"):
        assert missing.raised(sns.exceptions.NotFoundException)
    with story.when("it is published to a name instead of an ARN") as name:
        sns.publish(TargetArn="orders", Message="x")
    with story.then("TargetArn is refused"):
        assert name.raised(sns.exceptions.InvalidParameterException, match="TargetArn")
    with story.when("it is published to a phone number") as phone:
        sns.publish(PhoneNumber="+15555550100", Message="x")
    with story.then("NotSimulated is raised"):
        assert phone.raised(NotSimulated, match="SMS")
    with story.when("it is published to an app on a phone") as app:
        sns.publish(TargetArn="arn:aws:sns:us-east-1:123456789012:endpoint/GCM/app/1", Message="x")
    with story.then("NotSimulated is raised"):
        assert app.raised(NotSimulated, match="platform endpoint")


def test_message_structure_picks_the_protocol_entry(story, wired):
    """With MessageStructure json each protocol gets its own text, or the default."""
    sns, sqs, sim = wired
    story.given("a topic with a queue and a mail address")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")
    sns.subscribe(TopicArn=topic, Protocol="email", Endpoint="ops@example.com")
    sim.confirm_pending()
    with story.when("a message with one text for sqs and a default is published"):
        sns.publish(TopicArn=topic, MessageStructure="json", Message=json.dumps({"default": "plain", "sqs": "for sqs"}))
    with story.then("the queue got its own and the mail address the default"):
        assert [(d.protocol, d.json["Message"] if d.protocol == "sqs" else d.body) for d in sim.delivered()] == \
            [("sqs", "for sqs"), ("email", "plain")]


def test_fifo_needs_a_group_and_a_deduplication_id(story, sns, fifo):
    """What a FIFO topic needs is asked for, one after the other."""
    story.given("a FIFO topic without content-based deduplication")
    for what, params, expected in (
            ("without a group", {}, "Invalid parameter: The MessageGroupId parameter is required for FIFO topics"),
            ("with a group only", {"MessageGroupId": "g"},
             "Invalid parameter: The topic should either have ContentBasedDeduplication enabled"),
            ("with a group of 129 characters", {"MessageGroupId": "g" * 129, "MessageDeduplicationId": "d"},
             "Invalid parameter: MessageGroupId Reason")):
        with story.when(f"a message is published {what}") as published:
            sns.publish(TopicArn=fifo, Message="x", **params)
        with story.then(f"the answer is {expected!r}"):
            assert refused(sns, published, expected)


def test_fifo_deduplicates_for_five_minutes(story, sns, fifo):
    """A deduplication id counts for five minutes; the test moves the clock instead of waiting."""
    story.given("a FIFO topic with a message d1")
    first = sns.publish(TopicArn=fifo, Message="x", MessageGroupId="g", MessageDeduplicationId="d1")
    with story.when("another message d1 is published at once") as again:
        again.value = sns.publish(TopicArn=fifo, Message="y", MessageGroupId="g", MessageDeduplicationId="d1")
    with story.then("the answer repeats the first one"):
        assert (again.value["MessageId"], again.value["SequenceNumber"]) == (first["MessageId"], first["SequenceNumber"])
        assert len(first["SequenceNumber"]) == 20
    with story.when("it is published after 301 seconds") as later:
        sns.simulator.clock.advance(301)
        later.value = sns.publish(TopicArn=fifo, Message="y", MessageGroupId="g", MessageDeduplicationId="d1")
    with story.then("it is a new message with a higher sequence number"):
        assert later.value["MessageId"] != first["MessageId"]
        assert int(later.value["SequenceNumber"]) > int(first["SequenceNumber"])
        assert sns.simulator.inspect("orders.fifo").messages == ["x", "y"]


def test_content_based_deduplication(story, sns):
    """The text itself can be the deduplication id, across groups."""
    story.given("a FIFO topic with content-based deduplication")
    arn = sns.create_topic(Name="o.fifo", Attributes={"FifoTopic": "true", "ContentBasedDeduplication": "true"})["TopicArn"]
    with story.when("the same text is published to two groups") as published:
        published.value = [sns.publish(TopicArn=arn, Message="same", MessageGroupId=g)["MessageId"] for g in ("g", "other")]
    with story.then("it is one message"):
        assert published.value[0] == published.value[1]


def test_publish_batch(story, sns, fifo):
    """One bad entry of a batch does not stop the others."""
    story.given("a FIFO topic, and three entries of which the second has no deduplication id")
    with story.when("they are published as a batch") as published:
        published.value = out = sns.publish_batch(TopicArn=fifo, PublishBatchRequestEntries=[
            {"Id": "a", "Message": "1", "MessageGroupId": "g", "MessageDeduplicationId": "1"},
            {"Id": "b", "Message": "2", "MessageGroupId": "g"},
            {"Id": "c", "Message": "3", "MessageGroupId": "g", "MessageDeduplicationId": "3"}])
    with story.then("the first and the third succeed, with sequence numbers"):
        assert [r["Id"] for r in out["Successful"]] == ["a", "c"]
        assert all(set(r) == {"Id", "MessageId", "SequenceNumber"} for r in out["Successful"])
    with story.then("the second is reported as the sender's fault"):
        assert out["Failed"] == [{"Id": "b", "Code": "InvalidParameter", "SenderFault": True, "Message":
                                  "Invalid parameter: The topic should either have ContentBasedDeduplication enabled or "
                                  "MessageDeduplicationId provided explicitly"}]


@pytest.mark.parametrize("entries, error", [
    ([], "EmptyBatchRequestException"),
    ([{"Id": str(i), "Message": "x"} for i in range(11)], "TooManyEntriesInBatchRequestException"),
    ([{"Id": "a", "Message": "x"}, {"Id": "a", "Message": "y"}], "BatchEntryIdsNotDistinctException"),
    ([{"Id": "a b", "Message": "x"}], "InvalidBatchEntryIdException"),
    ([{"Id": str(i), "Message": "x" * 30000} for i in range(10)], "BatchRequestTooLongException"),
], ids=["no-entries", "eleven", "same-id", "id-with-space", "too-long"])
def test_batch_rules(story, sns, topic, entries, error):
    """A batch that breaks a rule is refused as a whole."""
    story.given(f"a batch of {len(entries)} entries")
    with story.when("it is published") as published:
        sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=entries)
    with story.then(f"the answer is {error}, and nothing was published"):
        assert published.raised(getattr(sns.exceptions, error)) and sns.simulator.inspect("orders").messages == []


def test_batch_on_a_standard_topic_has_no_sequence_numbers(story, sns, topic):
    """Sequence numbers belong to FIFO topics."""
    story.given("a standard topic")
    with story.when("a batch of one is published") as published:
        published.value = sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=[{"Id": "a", "Message": "x"}])
    with story.then("the answer has an id and a message id only"):
        assert set(published.value["Successful"][0]) == {"Id", "MessageId"} and published.value["Failed"] == []
