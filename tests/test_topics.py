"""Topics: creation rules, attributes, listing, tags and permissions."""
import json

import pytest

ARN = "arn:aws:sns:us-east-1:123456789012:"


def code(info) -> str:
    return info.value.response["Error"]["Code"]


def message(info) -> str:
    return info.value.response["Error"]["Message"]


def test_create_is_idempotent_and_returns_the_arn(sns):
    first = sns.create_topic(Name="orders")["TopicArn"]
    assert first == ARN + "orders" == sns.create_topic(Name="orders")["TopicArn"]
    assert sns.create_topic(Name="orders", Attributes={"DisplayName": ""})["TopicArn"] == first


def test_create_with_other_attributes_or_tags_is_refused(sns):
    sns.create_topic(Name="orders", Attributes={"DisplayName": "Orders"}, Tags=[{"Key": "team", "Value": "a"}])
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.create_topic(Name="orders", Attributes={"DisplayName": "Other"})
    assert message(e) == "Invalid parameter: Attributes Reason: Topic already exists with different attributes"
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.create_topic(Name="orders", Tags=[{"Key": "team", "Value": "b"}])
    assert message(e) == "Invalid parameter: Tags Reason: Topic already exists with different tags"
    assert sns.create_topic(Name="orders", Attributes={"FifoTopic": "false"})["TopicArn"] == ARN + "orders"


@pytest.mark.parametrize("name, attributes, expected", [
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
])
def test_create_rules(sns, name, attributes, expected):
    with pytest.raises(sns.exceptions.InvalidParameterException) as e:
        sns.create_topic(Name=name, Attributes=attributes)
    assert message(e).startswith(expected)


def test_default_attributes(sns):
    arn = sns.create_topic(Name="orders")["TopicArn"]
    a = sns.get_topic_attributes(TopicArn=arn)["Attributes"]
    assert a["Owner"] == "123456789012" and a["TopicArn"] == arn and a["DisplayName"] == ""
    assert (a["SubscriptionsPending"], a["SubscriptionsConfirmed"], a["SubscriptionsDeleted"]) == ("0", "0", "0")
    policy = json.loads(a["Policy"])
    assert policy["Statement"][0]["Resource"] == arn
    assert policy["Statement"][0]["Condition"] == {"StringEquals": {"AWS:SourceOwner": "123456789012"}}
    assert json.loads(a["EffectiveDeliveryPolicy"])["http"]["defaultHealthyRetryPolicy"]["numRetries"] == 3
    assert "FifoTopic" not in a


def test_fifo_attributes(sns):
    arn = sns.create_topic(Name="orders.fifo", Attributes={"FifoTopic": "true", "ContentBasedDeduplication": "TRUE",
                                                           "ArchivePolicy": '{"MessageRetentionPeriod": "30"}'})["TopicArn"]
    a = sns.get_topic_attributes(TopicArn=arn)["Attributes"]
    assert (a["FifoTopic"], a["ContentBasedDeduplication"], a["FifoThroughputScope"]) == ("true", "true", "Topic")
    sns.set_topic_attributes(TopicArn=arn, AttributeName="FifoThroughputScope", AttributeValue="MessageGroup")
    sns.set_topic_attributes(TopicArn=arn, AttributeName="ArchivePolicy", AttributeValue="")
    a = sns.get_topic_attributes(TopicArn=arn)["Attributes"]
    assert a["FifoThroughputScope"] == "MessageGroup" and "ArchivePolicy" not in a


def test_set_topic_attributes(sns):
    arn = sns.create_topic(Name="orders")["TopicArn"]
    sns.set_topic_attributes(TopicArn=arn, AttributeName="DisplayName", AttributeValue="Orders")
    sns.set_topic_attributes(TopicArn=arn, AttributeName="KmsMasterKeyId", AttributeValue="alias/aws/sns")
    sns.set_topic_attributes(TopicArn=arn, AttributeName="DeliveryPolicy",
                             AttributeValue='{"http": {"defaultHealthyRetryPolicy": {"numRetries": 5}}}')
    a = sns.get_topic_attributes(TopicArn=arn)["Attributes"]
    assert a["DisplayName"] == "Orders" and a["KmsMasterKeyId"] == "alias/aws/sns"
    assert json.loads(a["EffectiveDeliveryPolicy"])["http"]["defaultHealthyRetryPolicy"] == {"numRetries": 5}
    sns.set_topic_attributes(TopicArn=arn, AttributeName="KmsMasterKeyId", AttributeValue="")
    assert "KmsMasterKeyId" not in sns.get_topic_attributes(TopicArn=arn)["Attributes"]
    for name in ("FifoTopic", "Owner"):
        with pytest.raises(sns.exceptions.InvalidParameterException, match="AttributeName"):
            sns.set_topic_attributes(TopicArn=arn, AttributeName=name, AttributeValue="true")
    with pytest.raises(sns.exceptions.InvalidParameterException, match="only be set for FIFO"):
        sns.set_topic_attributes(TopicArn=arn, AttributeName="ContentBasedDeduplication", AttributeValue="true")


def test_missing_and_malformed_topics(sns):
    with pytest.raises(sns.exceptions.NotFoundException) as e:
        sns.get_topic_attributes(TopicArn=ARN + "missing")
    assert message(e) == "Topic does not exist" and e.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
    with pytest.raises(sns.exceptions.InvalidParameterException, match="TopicArn"):
        sns.get_topic_attributes(TopicArn="orders")
    with pytest.raises(sns.exceptions.InvalidParameterException, match="TopicArn"):
        sns.get_topic_attributes(TopicArn="arn:aws:sns:eu-west-1:123456789012:orders")     # another region
    with pytest.raises(sns.exceptions.InvalidParameterException, match="TopicArn"):
        sns.delete_topic(TopicArn="orders")
    sns.delete_topic(TopicArn=ARN + "missing")              # not an error


def test_delete_removes_subscriptions(sns):
    arn = sns.create_topic(Name="orders")["TopicArn"]
    sub = sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:q")["SubscriptionArn"]
    sns.delete_topic(TopicArn=arn)
    assert sns.list_topics()["Topics"] == [] and sns.list_subscriptions()["Subscriptions"] == []
    with pytest.raises(sns.exceptions.NotFoundException):
        sns.get_subscription_attributes(SubscriptionArn=sub)


def test_list_topics_pages_and_regions(sns):
    import boto3
    for i in range(205):
        sns.create_topic(Name=f"t{i:03d}")
    first = sns.list_topics()
    assert len(first["Topics"]) == 100 and "NextToken" in first
    seen = [t["TopicArn"] for page in sns.get_paginator("list_topics").paginate() for t in page["Topics"]]
    assert len(seen) == len(set(seen)) == 205
    west = boto3.client("sns", region_name="eu-west-1", aws_access_key_id="x", aws_secret_access_key="x")
    assert west.list_topics()["Topics"] == []
    west.create_topic(Name="t000")
    assert west.list_topics()["Topics"] == [{"TopicArn": "arn:aws:sns:eu-west-1:123456789012:t000"}]
    with pytest.raises(sns.exceptions.InvalidParameterException, match="NextToken"):
        sns.list_topics(NextToken="!!")


def test_tags(sns):
    arn = sns.create_topic(Name="orders", Tags=[{"Key": "team", "Value": "a"}])["TopicArn"]
    sns.tag_resource(ResourceArn=arn, Tags=[{"Key": "env", "Value": "test"}])
    assert {t["Key"]: t["Value"] for t in sns.list_tags_for_resource(ResourceArn=arn)["Tags"]} == \
        {"team": "a", "env": "test"}
    sns.untag_resource(ResourceArn=arn, TagKeys=["team", "absent"])
    assert sns.list_tags_for_resource(ResourceArn=arn)["Tags"] == [{"Key": "env", "Value": "test"}]
    with pytest.raises(sns.exceptions.ResourceNotFoundException) as e:
        sns.list_tags_for_resource(ResourceArn=ARN + "missing")
    assert message(e) == "Resource does not exist"
    with pytest.raises(sns.exceptions.TagLimitExceededException):
        sns.tag_resource(ResourceArn=arn, Tags=[{"Key": f"k{i}", "Value": "v"} for i in range(50)])
    with pytest.raises(sns.exceptions.InvalidParameterException, match="Tags"):
        sns.tag_resource(ResourceArn=arn, Tags=[{"Key": "aws:x", "Value": "v"}])


def test_permissions(sns):
    arn = sns.create_topic(Name="orders")["TopicArn"]
    sns.add_permission(TopicArn=arn, Label="partner", AWSAccountId=["111122223333"], ActionName=["Publish"])
    sns.add_permission(TopicArn=arn, Label="two", AWSAccountId=["111122223333", "444455556666"],
                       ActionName=["Publish", "Subscribe"])
    statements = json.loads(sns.get_topic_attributes(TopicArn=arn)["Attributes"]["Policy"])["Statement"]
    assert statements[1] == {"Sid": "partner", "Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::111122223333:root"},
                             "Action": "SNS:Publish", "Resource": arn}
    assert statements[2]["Action"] == ["SNS:Publish", "SNS:Subscribe"] and len(statements[2]["Principal"]["AWS"]) == 2
    with pytest.raises(sns.exceptions.InvalidParameterException, match="Statement already exists"):
        sns.add_permission(TopicArn=arn, Label="partner", AWSAccountId=["111122223333"], ActionName=["Publish"])
    sns.remove_permission(TopicArn=arn, Label="partner")
    with pytest.raises(sns.exceptions.InvalidParameterException, match="Statement does not exist"):
        sns.remove_permission(TopicArn=arn, Label="partner")


def test_resource_layer(sns):
    import boto3
    topic = boto3.resource("sns", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x") \
        .create_topic(Name="orders")
    assert topic.attributes["TopicArn"] == topic.arn
    sub = topic.subscribe(Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:q")
    assert sub.attributes["Protocol"] == "sqs"
    assert topic.publish(Message="hi")["MessageId"]
    assert [s.arn for s in topic.subscriptions.all()] == [sub.arn]
