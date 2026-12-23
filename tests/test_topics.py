"""Topics: creation rules, attributes, listing, tags and permissions.

Written as stories (mockkit): Given / When / Then."""
import json

import boto3
import pytest
from conftest import KW
from mockkit.story import feature

from sns_simulator import NotSimulated

pytestmark = feature("Topics")

ARN = "arn:aws:sns:us-east-1:123456789012:"


def attributes(sns, arn) -> dict:
    return sns.get_topic_attributes(TopicArn=arn)["Attributes"]


def test_create_is_idempotent_and_returns_the_arn(story, sns):
    """Code that creates its topic at every start works."""
    story.given("a topic orders")
    first = sns.create_topic(Name="orders")["TopicArn"]
    with story.when("it is created again, with and without a default attribute") as again:
        again.value = [sns.create_topic(Name="orders")["TopicArn"],
                       sns.create_topic(Name="orders", Attributes={"DisplayName": ""})["TopicArn"]]
    with story.then("the same ARN comes back"):
        assert first == ARN + "orders" and again.value == [first, first]


def test_create_with_other_attributes_or_tags_is_refused(story, sns):
    """Creating an existing topic never changes it."""
    story.given("a topic with a display name and a tag")
    sns.create_topic(Name="orders", Attributes={"DisplayName": "Orders"}, Tags=[{"Key": "team", "Value": "a"}])
    with story.when("it is created with another display name") as other:
        sns.create_topic(Name="orders", Attributes={"DisplayName": "Other"})
    with story.then("it is refused, and the reason names the attributes"):
        assert other.raised(sns.exceptions.InvalidParameterException,
                            match="Invalid parameter: Attributes Reason: Topic already exists with different attributes$")
    with story.when("it is created with another tag") as tagged:
        sns.create_topic(Name="orders", Tags=[{"Key": "team", "Value": "b"}])
    with story.then("it is refused, and the reason names the tags"):
        assert tagged.raised(sns.exceptions.InvalidParameterException,
                             match="Invalid parameter: Tags Reason: Topic already exists with different tags$")
    with story.then("saying that it is no FIFO topic is no difference"):
        assert sns.create_topic(Name="orders", Attributes={"FifoTopic": "false"})["TopicArn"] == ARN + "orders"


@pytest.mark.parametrize("name, given, expected", [
    ("bad name", {}, "Invalid parameter: Topic Name"),
    ("x" * 257, {}, "Invalid parameter: Topic Name"),
    ("orders.fifo", {}, "Invalid parameter: Topic Name"),
    ("orders", {"FifoTopic": "true"}, "Invalid parameter: Fifo Topic names must end with .fifo"),
    ("orders", {"FifoTopic": "maybe"}, "Invalid parameter: FifoTopic Reason: Invalid value"),
    ("orders", {"Colour": "red"}, "Invalid parameter: AttributeName"),
    ("orders", {"ContentBasedDeduplication": "true"}, "Invalid parameter: Attributes Reason: ContentBased"),
    ("orders", {"SignatureVersion": "3"}, "Invalid parameter: SignatureVersion"),
    ("orders", {"TracingConfig": "On"}, "Invalid parameter: TracingConfig"),
    ("orders", {"DisplayName": "x" * 101}, "Invalid parameter: DisplayName"),
    ("orders", {"Policy": "{"}, "Invalid parameter: Policy: failed to parse JSON"),
    ("orders", {"Policy": "[]"}, "Invalid parameter: Policy: must be a JSON object"),
    ("orders", {"ArchivePolicy": '{"MessageRetentionPeriod": "30"}'}, "Invalid parameter: ArchivePolicy Reason"),
    ("o.fifo", {"FifoTopic": "true", "ContentBasedDeduplication": "yes"}, "Invalid parameter: ContentBasedDedup"),
    ("o.fifo", {"FifoTopic": "true", "FifoThroughputScope": "Queue"}, "Invalid parameter: FifoThroughputScope"),
], ids=["space", "long-name", "fifo-name", "fifo-without-suffix", "fifo-maybe", "unknown", "dedup-on-standard", "signature",
        "tracing", "display-name", "policy-json", "policy-list", "archive-on-standard", "dedup-yes", "scope"])
def test_create_rules(story, sns, name, given, expected):
    """A name or attribute that SNS refuses is refused, with the reason."""
    story.given(f"the name {name[:20]!r} and the attributes {given}" if len(str(given)) < 80 else "a long display name")
    with story.when("a topic is created with them") as creation:
        sns.create_topic(Name=name, Attributes=given)
    with story.then(f"the answer is {expected!r}"):
        assert creation.raised(sns.exceptions.InvalidParameterException)
        assert creation.error.response["Error"]["Message"].startswith(expected)


def test_a_data_protection_policy_is_not_ignored(story, sns):
    """A policy that would have no effect here stops the test, so nobody relies on it by mistake."""
    story.given("a data protection policy")
    with story.when("a topic is created with it") as creation:
        sns.create_topic(Name="orders", DataProtectionPolicy="{}")
    with story.then("NotSimulated is raised and there is no topic"):
        assert creation.raised(NotSimulated, match="DataProtectionPolicy") and sns.list_topics()["Topics"] == []


def test_default_attributes(story, sns):
    """A new topic has the attributes SNS gives it."""
    story.given("a new topic")
    arn = sns.create_topic(Name="orders")["TopicArn"]
    with story.when("its attributes are read") as read:
        read.value = a = attributes(sns, arn)
    with story.then("they name the owner and the topic, and count no subscriptions"):
        assert a["Owner"] == "123456789012" and a["TopicArn"] == arn and a["DisplayName"] == ""
        assert (a["SubscriptionsPending"], a["SubscriptionsConfirmed"], a["SubscriptionsDeleted"]) == ("0", "0", "0")
    with story.then("the default policy lets the owner's account use the topic"):
        statement = json.loads(a["Policy"])["Statement"][0]
        assert statement["Resource"] == arn
        assert statement["Condition"] == {"StringEquals": {"AWS:SourceOwner": "123456789012"}}
    with story.then("HTTP deliveries are retried 3 times, and nothing says FIFO"):
        assert json.loads(a["EffectiveDeliveryPolicy"])["http"]["defaultHealthyRetryPolicy"]["numRetries"] == 3
        assert "FifoTopic" not in a


def test_fifo_attributes(story, sns):
    """The attributes only FIFO topics have can be set and changed."""
    story.given("a FIFO topic with content-based deduplication and an archive")
    arn = sns.create_topic(Name="orders.fifo", Attributes={"FifoTopic": "true", "ContentBasedDeduplication": "TRUE",
                                                           "ArchivePolicy": '{"MessageRetentionPeriod": "30"}'})["TopicArn"]
    with story.then("it has them, in lower case, and throughput per topic"):
        a = attributes(sns, arn)
        assert (a["FifoTopic"], a["ContentBasedDeduplication"], a["FifoThroughputScope"]) == ("true", "true", "Topic")
    with story.when("the throughput scope is changed and the archive removed"):
        sns.set_topic_attributes(TopicArn=arn, AttributeName="FifoThroughputScope", AttributeValue="MessageGroup")
        sns.set_topic_attributes(TopicArn=arn, AttributeName="ArchivePolicy", AttributeValue="")
    with story.then("the topic shows it"):
        a = attributes(sns, arn)
        assert a["FifoThroughputScope"] == "MessageGroup" and "ArchivePolicy" not in a


def test_set_topic_attributes(story, sns):
    """Attributes can be changed later, except those that are fixed when a topic is created."""
    story.given("a topic")
    arn = sns.create_topic(Name="orders")["TopicArn"]
    with story.when("its display name, key and delivery policy are set"):
        sns.set_topic_attributes(TopicArn=arn, AttributeName="DisplayName", AttributeValue="Orders")
        sns.set_topic_attributes(TopicArn=arn, AttributeName="KmsMasterKeyId", AttributeValue="alias/aws/sns")
        sns.set_topic_attributes(TopicArn=arn, AttributeName="DeliveryPolicy",
                                 AttributeValue='{"http": {"defaultHealthyRetryPolicy": {"numRetries": 5}}}')
    with story.then("they are returned, and the delivery policy is in effect"):
        a = attributes(sns, arn)
        assert a["DisplayName"] == "Orders" and a["KmsMasterKeyId"] == "alias/aws/sns"
        assert json.loads(a["EffectiveDeliveryPolicy"])["http"]["defaultHealthyRetryPolicy"] == {"numRetries": 5}
    with story.when("the key is set to an empty value"):
        sns.set_topic_attributes(TopicArn=arn, AttributeName="KmsMasterKeyId", AttributeValue="")
    with story.then("the attribute is gone"):
        assert "KmsMasterKeyId" not in attributes(sns, arn)
    for name in ("FifoTopic", "Owner"):
        with story.when(f"{name} is set") as fixed:
            sns.set_topic_attributes(TopicArn=arn, AttributeName=name, AttributeValue="true")
        with story.then("it is refused"):
            assert fixed.raised(sns.exceptions.InvalidParameterException, match="AttributeName")
    with story.when("content-based deduplication is set") as dedup:
        sns.set_topic_attributes(TopicArn=arn, AttributeName="ContentBasedDeduplication", AttributeValue="true")
    with story.then("it is refused: this is no FIFO topic"):
        assert dedup.raised(sns.exceptions.InvalidParameterException, match="only be set for FIFO")


def test_missing_and_malformed_topics(story, sns):
    """A topic that does not exist and an ARN that is none give different errors."""
    story.given("no topics")
    with story.when("the attributes of a missing topic are read") as missing:
        sns.get_topic_attributes(TopicArn=ARN + "missing")
    with story.then("the answer is 404, Topic does not exist"):
        assert missing.raised(sns.exceptions.NotFoundException, match="Topic does not exist$")
        assert missing.error.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    for what, call, arn in (("read with a name instead of an ARN", sns.get_topic_attributes, "orders"),
                            ("read with an ARN of another region", sns.get_topic_attributes, "arn:aws:sns:eu-west-1:123456789012:orders"),
                            ("deleted with a name instead of an ARN", sns.delete_topic, "orders")):
        with story.when(f"a topic is {what}") as malformed:
            call(TopicArn=arn)
        with story.then("the parameter TopicArn is refused"):
            assert malformed.raised(sns.exceptions.InvalidParameterException, match="TopicArn")
    with story.when("a missing topic is deleted") as deletion:
        deletion.value = sns.delete_topic(TopicArn=ARN + "missing")
    with story.then("that is no error"):
        assert deletion.value["ResponseMetadata"]["HTTPStatusCode"] == 200


def test_delete_removes_subscriptions(story, sns):
    """Nothing of a deleted topic is left."""
    story.given("a topic with a subscription")
    arn = sns.create_topic(Name="orders")["TopicArn"]
    sub = sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:q")["SubscriptionArn"]
    with story.when("the topic is deleted"):
        sns.delete_topic(TopicArn=arn)
    with story.then("neither is listed"):
        assert sns.list_topics()["Topics"] == [] and sns.list_subscriptions()["Subscriptions"] == []
    with story.when("the subscription is read") as read:
        sns.get_subscription_attributes(SubscriptionArn=sub)
    with story.then("it is not found"):
        assert read.raised(sns.exceptions.NotFoundException)


def test_list_topics_pages_and_regions(story, sns):
    """Topics are listed 100 at a time, those of one region."""
    story.given("205 topics in us-east-1")
    for i in range(205):
        sns.create_topic(Name=f"t{i:03d}")
    with story.when("they are listed") as listed:
        listed.value = sns.list_topics()
    with story.then("the first page has 100 and a token"):
        assert len(listed.value["Topics"]) == 100 and "NextToken" in listed.value
    with story.then("the paginator returns each of the 205 once"):
        seen = [t["TopicArn"] for page in sns.get_paginator("list_topics").paginate() for t in page["Topics"]]
        assert len(seen) == len(set(seen)) == 205
    west = boto3.client("sns", **{**KW, "region_name": "eu-west-1"})
    with story.then("eu-west-1 has none"):
        assert west.list_topics()["Topics"] == []
    with story.when("a topic of the same name is created there"):
        west.create_topic(Name="t000")
    with story.then("it is a topic of its own"):
        assert west.list_topics()["Topics"] == [{"TopicArn": "arn:aws:sns:eu-west-1:123456789012:t000"}]
    with story.when("the list is asked for with a token SNS never gave") as token:
        sns.list_topics(NextToken="!!")
    with story.then("the token is refused"):
        assert token.raised(sns.exceptions.InvalidParameterException, match="NextToken")


def test_tags(story, sns):
    """Tags are added, replaced and removed; at most 50, none that starts with aws:."""
    story.given("a topic with the tag team")
    arn = sns.create_topic(Name="orders", Tags=[{"Key": "team", "Value": "a"}])["TopicArn"]
    with story.when("the tag env is added"):
        sns.tag_resource(ResourceArn=arn, Tags=[{"Key": "env", "Value": "test"}])
    with story.then("it has both"):
        assert {t["Key"]: t["Value"] for t in sns.list_tags_for_resource(ResourceArn=arn)["Tags"]} == {"team": "a", "env": "test"}
    with story.when("team and a tag it does not have are removed"):
        sns.untag_resource(ResourceArn=arn, TagKeys=["team", "absent"])
    with story.then("env is left"):
        assert sns.list_tags_for_resource(ResourceArn=arn)["Tags"] == [{"Key": "env", "Value": "test"}]
    with story.when("the tags of a missing topic are read") as missing:
        sns.list_tags_for_resource(ResourceArn=ARN + "missing")
    with story.then("the answer is Resource does not exist"):
        assert missing.raised(sns.exceptions.ResourceNotFoundException, match="Resource does not exist$")
    with story.when("50 more tags are added") as many:
        sns.tag_resource(ResourceArn=arn, Tags=[{"Key": f"k{i}", "Value": "v"} for i in range(50)])
    with story.then("that is over the limit"):
        assert many.raised(sns.exceptions.TagLimitExceededException)
    with story.when("a tag aws:x is added") as reserved:
        sns.tag_resource(ResourceArn=arn, Tags=[{"Key": "aws:x", "Value": "v"}])
    with story.then("it is refused"):
        assert reserved.raised(sns.exceptions.InvalidParameterException, match="Tags")


def test_permissions(story, sns):
    """AddPermission writes statements into the topic's policy, and RemovePermission takes them out."""
    story.given("a topic")
    arn = sns.create_topic(Name="orders")["TopicArn"]
    with story.when("one account may publish, and two may publish and subscribe"):
        sns.add_permission(TopicArn=arn, Label="partner", AWSAccountId=["111122223333"], ActionName=["Publish"])
        sns.add_permission(TopicArn=arn, Label="two", AWSAccountId=["111122223333", "444455556666"],
                           ActionName=["Publish", "Subscribe"])
    with story.then("the policy says so"):
        statements = json.loads(attributes(sns, arn)["Policy"])["Statement"]
        assert statements[1] == {"Sid": "partner", "Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::111122223333:root"},
                                 "Action": "SNS:Publish", "Resource": arn}
        assert statements[2]["Action"] == ["SNS:Publish", "SNS:Subscribe"] and len(statements[2]["Principal"]["AWS"]) == 2
    with story.when("a label is used again") as again:
        sns.add_permission(TopicArn=arn, Label="partner", AWSAccountId=["111122223333"], ActionName=["Publish"])
    with story.then("it is refused"):
        assert again.raised(sns.exceptions.InvalidParameterException, match="Statement already exists")
    with story.when("the permission is removed twice") as removed:
        sns.remove_permission(TopicArn=arn, Label="partner")
        assert len(json.loads(attributes(sns, arn)["Policy"])["Statement"]) == 2
        sns.remove_permission(TopicArn=arn, Label="partner")
    with story.then("the second time it does not exist"):
        assert removed.raised(sns.exceptions.InvalidParameterException, match="Statement does not exist")


def test_resource_layer(story, sns):
    """boto3's resource objects work as the client does."""
    story.given("a topic made through boto3.resource")
    topic = boto3.resource("sns", **KW).create_topic(Name="orders")
    with story.when("a queue is subscribed and a message published through it") as used:
        sub = topic.subscribe(Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:q")
        used.value = topic.publish(Message="hi")
    with story.then("attributes, message id and subscriptions are there"):
        assert topic.attributes["TopicArn"] == topic.arn and sub.attributes["Protocol"] == "sqs"
        assert used.value["MessageId"] and [s.arn for s in topic.subscriptions.all()] == [sub.arn]
