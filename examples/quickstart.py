import json

import boto3
from sqs_simulator import Simulator as SqsSimulator

from sns_simulator import Simulator

KW = dict(region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")

with SqsSimulator() as queues, Simulator(sqs=queues) as sim:   # SNS delivers into the in-memory SQS
    sns, sqs = boto3.client("sns", **KW), boto3.client("sqs", **KW)
    url = sqs.create_queue(QueueName="big-orders")["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=queue_arn, Attributes={
        "FilterPolicy": json.dumps({"total": [{"numeric": [">=", 100]}]})})

    for total in (250, 20):
        sns.publish(TopicArn=topic, Message=f"order worth {total}",
                    MessageAttributes={"total": {"DataType": "Number", "StringValue": str(total)}})

    for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]:
        print("queue got:", json.loads(m["Body"])["Message"])
    print("topic accepted:", sim.inspect("orders").messages)
    try:
        sns.publish(TopicArn=topic, Message="")
    except sns.exceptions.InvalidParameterException as e:
        print(e.response["Error"]["Code"], "-", e.response["Error"]["Message"])
