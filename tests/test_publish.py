"""Publish and PublishBatch: message rules, MessageStructure, FIFO ordering and deduplication."""
import json

import pytest
from conftest import attrs

Q = "arn:aws:sqs:us-east-1:123456789012:"


@pytest.fixture()
def topic(sns):
    return sns.create_topic(Name="orders")["TopicArn"]


@pytest.fixture()
def fifo(sns):
    return sns.create_topic(Name="orders.fifo", Attributes={"FifoTopic": "true"})["TopicArn"]


def msg(info) -> str:
    return info.value.response["Error"]["Message"]


def test_publish_keeps_the_message(sns, topic):
    out = sns.publish(TopicArn=topic, Message="hello", Subject="Greeting", MessageAttributes=attrs(kind="x"))
    assert set(out) == {"MessageId", "ResponseMetadata"}
    view = sns.simulator.inspect("orders")
    assert view.messages == ["hello"] and view.published[0].subject == "Greeting"
    assert view.published[0].message_id == out["MessageId"]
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
])
def test_message_rules(sns, topic, params, expected):
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.publish(TopicArn=topic, **params)
    assert msg(e).startswith(expected)


@pytest.mark.parametrize("attribute, expected", [
    ({"DataType": "Colour", "StringValue": "red"}, "has an invalid message attribute type"),
    ({"DataType": "String", "StringValue": ""}, "must contain non-empty message attribute value"),
    ({"DataType": "Binary", "BinaryValue": b""}, "must contain non-empty message attribute value"),
    ({"DataType": "Number", "StringValue": "ten"}, "Could not cast message attribute 'a' value to number."),
    ({"DataType": "Number", "StringValue": "1e10"}, "is out of the supported range"),
    ({"DataType": "Number", "StringValue": "1.123456"}, "is out of the supported range"),
    ({"DataType": "String.Array", "StringValue": "[{}]"}, "must be a JSON array"),
    ({"DataType": "String.Array", "StringValue": "nope"}, "must be a JSON array"),
])
def test_attribute_values(sns, topic, attribute, expected):
    with pytest.raises(sns.exceptions.InvalidParameterValueException) as e:
        sns.publish(TopicArn=topic, Message="x", MessageAttributes={"a": attribute})
    assert expected in msg(e)


def test_publish_targets(sns, topic):
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.publish(Message="x")
    assert msg(e) == "Invalid parameter: TopicArn or TargetArn Reason: no value for required parameter"
    with pytest.raises(sns.exceptions.NotFoundException):
        sns.publish(TopicArn=topic + "-missing", Message="x")
    with pytest.raises(sns.exceptions.InvalidParameterException, match="TargetArn"):
        sns.publish(TargetArn="orders", Message="x")
    from sns_simulator import NotSimulated
    with pytest.raises(NotSimulated, match="SMS"):
        sns.publish(PhoneNumber="+15555550100", Message="x")
    with pytest.raises(NotSimulated, match="platform endpoint"):
        sns.publish(TargetArn="arn:aws:sns:us-east-1:123456789012:endpoint/GCM/app/1", Message="x")


def test_message_structure_picks_the_protocol_entry(wired):
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=Q + "jobs")
    sns.subscribe(TopicArn=topic, Protocol="email", Endpoint="ops@example.com")
    sim.confirm_pending()
    sns.publish(TopicArn=topic, MessageStructure="json", Message=json.dumps({"default": "plain", "sqs": "for sqs"}))
    assert [(d.protocol, d.json["Message"] if d.protocol == "sqs" else d.body) for d in sim.delivered()] == \
        [("sqs", "for sqs"), ("email", "plain")]


def test_fifo_needs_a_group_and_a_deduplication_id(sns, fifo):
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.publish(TopicArn=fifo, Message="x")
    assert msg(e) == "Invalid parameter: The MessageGroupId parameter is required for FIFO topics"
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.publish(TopicArn=fifo, Message="x", MessageGroupId="g")
    assert msg(e).startswith("Invalid parameter: The topic should either have ContentBasedDeduplication enabled")
    with pytest.raises(sns.exceptions.InvalidParameterException, match="MessageGroupId Reason"):
        sns.publish(TopicArn=fifo, Message="x", MessageGroupId="g" * 129, MessageDeduplicationId="d")


def test_fifo_deduplicates_for_five_minutes(sns, fifo):
    first = sns.publish(TopicArn=fifo, Message="x", MessageGroupId="g", MessageDeduplicationId="d1")
    again = sns.publish(TopicArn=fifo, Message="y", MessageGroupId="g", MessageDeduplicationId="d1")
    assert (again["MessageId"], again["SequenceNumber"]) == (first["MessageId"], first["SequenceNumber"])
    assert len(first["SequenceNumber"]) == 20
    sns.simulator.clock.advance(301)
    later = sns.publish(TopicArn=fifo, Message="y", MessageGroupId="g", MessageDeduplicationId="d1")
    assert later["MessageId"] != first["MessageId"] and int(later["SequenceNumber"]) > int(first["SequenceNumber"])
    assert sns.simulator.inspect("orders.fifo").messages == ["x", "y"]


def test_content_based_deduplication(sns):
    arn = sns.create_topic(Name="o.fifo", Attributes={"FifoTopic": "true", "ContentBasedDeduplication": "true"})["TopicArn"]
    a = sns.publish(TopicArn=arn, Message="same", MessageGroupId="g")
    b = sns.publish(TopicArn=arn, Message="same", MessageGroupId="other")
    assert a["MessageId"] == b["MessageId"]


def test_publish_batch(sns, fifo):
    out = sns.publish_batch(TopicArn=fifo, PublishBatchRequestEntries=[
        {"Id": "a", "Message": "1", "MessageGroupId": "g", "MessageDeduplicationId": "1"},
        {"Id": "b", "Message": "2", "MessageGroupId": "g"},
        {"Id": "c", "Message": "3", "MessageGroupId": "g", "MessageDeduplicationId": "3"}])
    assert [r["Id"] for r in out["Successful"]] == ["a", "c"]
    assert all(set(r) == {"Id", "MessageId", "SequenceNumber"} for r in out["Successful"])
    assert out["Failed"] == [{"Id": "b", "Code": "InvalidParameter", "SenderFault": True, "Message":
                              "Invalid parameter: The topic should either have ContentBasedDeduplication enabled or "
                              "MessageDeduplicationId provided explicitly"}]


@pytest.mark.parametrize("entries, error", [
    ([], "EmptyBatchRequestException"),
    ([{"Id": str(i), "Message": "x"} for i in range(11)], "TooManyEntriesInBatchRequestException"),
    ([{"Id": "a", "Message": "x"}, {"Id": "a", "Message": "y"}], "BatchEntryIdsNotDistinctException"),
    ([{"Id": "a b", "Message": "x"}], "InvalidBatchEntryIdException"),
    ([{"Id": str(i), "Message": "x" * 30000} for i in range(10)], "BatchRequestTooLongException"),
])
def test_batch_rules(sns, topic, entries, error):
    with pytest.raises(getattr(sns.exceptions, error)):
        sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=entries)


def test_batch_on_a_standard_topic_has_no_sequence_numbers(sns, topic):
    out = sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=[{"Id": "a", "Message": "x"}])
    assert set(out["Successful"][0]) == {"Id", "MessageId"} and out["Failed"] == []
