"""Delivery: the payloads each protocol gets, and the targets (aws-sqs-simulator, aws-lambda-simulator, Python
functions, an HTTP callable), retries and dead-letter queues."""
import io
import json
import zipfile

import boto3
import pytest
from conftest import KW, attrs, queue

from sns_simulator import Simulator

L = "arn:aws:lambda:us-east-1:123456789012:function:"


def received(sqs, url: str) -> list:
    return sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, MessageAttributeNames=["All"],
                               AttributeNames=["All"]).get("Messages", [])


def test_sqs_gets_the_notification_document(wired):
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders")["TopicArn"]
    url, arn = queue(sqs, "jobs")
    sub = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)["SubscriptionArn"]
    out = sns.publish(TopicArn=topic, Message="order 7", Subject="New order",
                      MessageAttributes={**attrs(kind="paid", total=12.5, tags=["a"]), **attrs(blob=b"\x01")})
    (m,) = received(sqs, url)
    assert m["Body"].startswith('{\n  "Type" : "Notification",\n  "MessageId" : ')
    doc = json.loads(m["Body"])
    assert list(doc) == ["Type", "MessageId", "TopicArn", "Subject", "Message", "Timestamp", "SignatureVersion",
                         "Signature", "SigningCertURL", "UnsubscribeURL", "MessageAttributes"]
    assert (doc["MessageId"], doc["TopicArn"], doc["Subject"], doc["Message"]) == (out["MessageId"], topic,
                                                                                  "New order", "order 7")
    assert doc["UnsubscribeURL"].endswith("SubscriptionArn=" + sub)
    assert doc["MessageAttributes"] == {"kind": {"Type": "String", "Value": "paid"},
                                        "total": {"Type": "Number", "Value": "12.5"},
                                        "tags": {"Type": "String.Array", "Value": '["a"]'},
                                        "blob": {"Type": "Binary", "Value": "AQ=="}}
    assert "MessageAttributes" not in m                       # not raw: the attributes are inside the body
    (d,) = sim.delivered(endpoint=arn)
    assert d.status == "delivered" and d.subscription_arn == sub


def test_raw_delivery_to_sqs(wired):
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders")["TopicArn"]
    url, arn = queue(sqs, "jobs")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    sns.publish(TopicArn=topic, Message="order 7", MessageAttributes={**attrs(kind="paid"), **attrs(blob=b"\x01")})
    (m,) = received(sqs, url)
    assert m["Body"] == "order 7"
    assert m["MessageAttributes"]["kind"] == {"StringValue": "paid", "DataType": "String"}
    assert m["MessageAttributes"]["blob"]["BinaryValue"] == b"\x01"


def test_raw_delivery_with_more_than_ten_attributes_fails_into_the_dead_letter_queue(wired):
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders")["TopicArn"]
    url, arn = queue(sqs, "jobs")
    dead_url, dead = queue(sqs, "jobs-dead")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={
        "RawMessageDelivery": "true", "RedrivePolicy": json.dumps({"deadLetterTargetArn": dead})})
    sns.publish(TopicArn=topic, Message="many", MessageAttributes=attrs(**{f"a{i}": "x" for i in range(11)}))
    assert received(sqs, url) == []
    (m,) = received(sqs, dead_url)
    assert m["Body"] == "many" and len(m["MessageAttributes"]) == 10
    assert sim.deliveries[-1].status == "dead-lettered"


def test_fifo_topic_to_fifo_queue_keeps_order_and_group(wired):
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders.fifo", Attributes={"FifoTopic": "true",
                                                             "ContentBasedDeduplication": "true"})["TopicArn"]
    url, arn = queue(sqs, "jobs.fifo", FifoQueue="true")
    plain_url, plain = queue(sqs, "audit")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=plain)
    for n in range(3):
        sns.publish(TopicArn=topic, Message=f"step {n}", MessageGroupId="order-7")
    sns.publish(TopicArn=topic, Message="step 0", MessageGroupId="order-7")          # a duplicate: not delivered
    got = received(sqs, url)
    docs = [json.loads(m["Body"]) for m in got]
    assert [d["Message"] for d in docs] == ["step 0", "step 1", "step 2"]
    assert {m["Attributes"]["MessageGroupId"] for m in got} == {"order-7"}
    assert "Signature" not in docs[0] and len(docs[0]["SequenceNumber"]) == 20
    assert len(received(sqs, plain_url)) == 3


def test_a_missing_queue_fails_the_delivery(wired):
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:gone")
    sns.publish(TopicArn=topic, Message="x")
    (d,) = sim.deliveries
    assert d.status == "failed" and "NonExistentQueue" in d.error


def test_a_missing_dead_letter_queue_is_reported(wired):
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:gone", Attributes={
        "RedrivePolicy": json.dumps({"deadLetterTargetArn": "arn:aws:sqs:us-east-1:123456789012:gone-too"})})
    sns.publish(TopicArn=topic, Message="x")
    assert sim.deliveries[0].status == "failed" and "dead-letter queue" in sim.deliveries[0].error


def test_queue_in_another_region(wired):
    sns, sqs, sim = wired
    west = boto3.client("sqs", **{**KW, "region_name": "eu-west-1"})
    url, arn = queue(west, "jobs")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
    sns.publish(TopicArn=topic, Message="far")
    assert json.loads(received(west, url)[0]["Body"])["Message"] == "far"


def test_a_plain_sqs_client_as_target():
    from sqs_simulator import Simulator as Sqs
    with Sqs():
        sqs = boto3.client("sqs", **KW)
        url, arn = queue(sqs, "jobs")
        with Simulator(sqs=sqs):
            sns = boto3.client("sns", **KW)
            topic = sns.create_topic(Name="orders")["TopicArn"]
            sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
            sns.publish(TopicArn=topic, Message="via client")
        assert json.loads(received(sqs, url)[0]["Body"])["Message"] == "via client"


def test_a_client_target_in_another_region_and_a_fifo_dead_letter_queue():
    from sqs_simulator import Simulator as Sqs
    with Sqs():
        sqs = boto3.client("sqs", **{**KW, "region_name": "eu-west-1"})
        dead_url, dead = queue(sqs, "dead.fifo", FifoQueue="true")
        with Simulator(sqs=sqs) as sim:                # a us-east-1 topic, an eu-west-1 client as target
            sns = boto3.client("sns", **KW)
            topic = sns.create_topic(Name="orders")["TopicArn"]
            sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:gone",
                          Attributes={"RedrivePolicy": json.dumps({"deadLetterTargetArn": dead})})
            sns.publish(TopicArn=topic, Message="lost")
            assert sim.deliveries[0].status == "dead-lettered"
        (m,) = received(sqs, dead_url)
        assert json.loads(m["Body"])["Message"] == "lost" and m["Attributes"]["MessageGroupId"] == "sns-dlq"


def test_lambda_functions_as_python_callables():
    seen = []
    with Simulator(lambda_={"worker": lambda event, context: seen.append(event),
                            L + "broken": lambda event, context: 1 / 0}) as sim:
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        sub = sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "worker")["SubscriptionArn"]
        sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "broken")
        sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "absent")
        sns.publish(TopicArn=topic, Message="hello", MessageAttributes=attrs(kind="x"))
    (event,) = seen
    record = event["Records"][0]
    assert (record["EventSource"], record["EventVersion"], record["EventSubscriptionArn"]) == ("aws:sns", "1.0", sub)
    assert list(record["Sns"]) == ["Type", "MessageId", "TopicArn", "Subject", "Message", "Timestamp",
                                   "SignatureVersion", "Signature", "SigningCertUrl", "UnsubscribeUrl",
                                   "MessageAttributes"]
    assert record["Sns"]["Subject"] is None and record["Sns"]["MessageAttributes"] == {"kind": {"Type": "String",
                                                                                              "Value": "x"}}
    ok, broken, absent = sim.deliveries
    assert ok.status == "delivered" and ok.error is None
    assert broken.status == "delivered" and "ZeroDivisionError" in broken.error      # async: the function's problem
    assert absent.status == "failed" and "Function not found" in absent.error


def test_aws_lambda_simulator_as_target():
    from lambda_simulator import Simulator as Lam
    package = io.BytesIO()
    with zipfile.ZipFile(package, "w") as z:
        z.writestr("app.py", "def handler(event, context):\n    return event['Records'][0]['Sns']['Message']\n")
    with Lam() as lam_sim, Simulator(lambda_=lam_sim) as sim:
        lam = boto3.client("lambda", **KW)
        lam.create_function(FunctionName="worker", Runtime="python3.12", Handler="app.handler",
                            Role="arn:aws:iam::123456789012:role/r", Code={"ZipFile": package.getvalue()})
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "worker")
        sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "missing")
        sns.publish(TopicArn=topic, Message="to lambda")
        (run,) = lam_sim.engine.invocations
        assert run["InvocationType"] == "Event" and json.loads(run["payload"]) == "to lambda"
        assert [d.status for d in sim.deliveries] == ["delivered", "failed"]


def test_http_delivery_retries_then_dead_letters(wired):
    sns, sqs, _ = wired
    calls = []

    def endpoint(url, headers, body):
        calls.append((url, headers, body))
        return 500 if "flaky" in url else 200

    from sqs_simulator import Simulator as Sqs
    with Sqs() as queues, Simulator(sqs=queues, http=endpoint) as sim:
        sns = boto3.client("sns", **KW)
        sqs = boto3.client("sqs", **KW)
        dead_url, dead = queue(sqs, "dead")
        topic = sns.create_topic(Name="orders")["TopicArn"]
        sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://ok.example.com/hook")
        sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://flaky.example.com/hook",
                      Attributes={"RedrivePolicy": json.dumps({"deadLetterTargetArn": dead})})
        sim.confirm_pending()
        sns.publish(TopicArn=topic, Message="ping")
        assert len(calls) == 2 + 1 + 4                       # 2 confirmations, 1 ok, 1 + 3 retries
        url, headers, body = calls[2]
        assert headers["x-amz-sns-message-type"] == "Notification" and json.loads(body)["Message"] == "ping"
        ok, flaky = sim.delivered()
        assert (ok.status, flaky.status, flaky.attempts, flaky.error) == ("delivered", "dead-lettered", 4, "HTTP 500")
        assert json.loads(received(sqs, dead_url)[0]["Body"])["Message"] == "ping"


def test_http_client_errors_are_not_retried_and_policies_set_the_retries():
    calls = []

    def endpoint(url, headers, body):
        calls.append(url)
        if "down" in url:
            raise ConnectionError("refused")
        return 403 if "forbidden" in url else 503

    with Simulator(http=endpoint) as sim:
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        for host in ("forbidden", "down", "busy"):
            sns.subscribe(TopicArn=topic, Protocol="http", Endpoint=f"http://{host}.example.com",
                          Attributes={"DeliveryPolicy": json.dumps({"healthyRetryPolicy": {"numRetries": 1}})}
                          if host == "busy" else {})
        sim.confirm_pending()
        calls.clear()
        sns.publish(TopicArn=topic, Message="x")
        forbidden, down, busy = sim.delivered()
        assert (forbidden.attempts, forbidden.status, forbidden.error) == (1, "failed", "HTTP 403")
        assert down.attempts == 4 and "ConnectionError: refused" in down.error
        assert busy.attempts == 2 and busy.error == "HTTP 503"


def test_raw_http_delivery_and_failing_confirmation():
    def endpoint(url, headers, body):
        if headers["x-amz-sns-message-type"] == "SubscriptionConfirmation":
            raise TimeoutError("slow")
        return 200

    with Simulator(http=endpoint) as sim:
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        sns.subscribe(TopicArn=topic, Protocol="http", Endpoint="http://e.example.com",
                      Attributes={"RawMessageDelivery": "true"})
        (confirmation,) = sim.delivered(kind="SubscriptionConfirmation")
        assert confirmation.status == "failed" and "TimeoutError" in confirmation.error
        sim.confirm_pending()
        sns.publish(TopicArn=topic, Message="raw body")
        (d,) = sim.delivered()
        assert d.body == "raw body" and d.headers["x-amz-sns-rawdelivery"] == "true"
        with pytest.raises(ValueError):
            d.json


def test_email_sms_and_email_json(sns):
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="email", Endpoint="a@example.com")
    sns.subscribe(TopicArn=topic, Protocol="email-json", Endpoint="b@example.com")
    sns.subscribe(TopicArn=topic, Protocol="sms", Endpoint="+15555550100")
    sns.simulator.confirm_pending()
    sns.publish(TopicArn=topic, Message="hello", Subject="Hi")
    email, email_json, sms = sns.simulator.delivered()
    assert (email.body, sms.body, email_json.json["Subject"]) == ("hello", "hello", "Hi")


def test_without_targets_nothing_leaves_the_process(sns):
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:q")
    sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "w")
    sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com")
    sns.simulator.confirm_pending()
    sns.publish(TopicArn=topic, Message="x")
    assert [(d.protocol, d.status) for d in sns.simulator.delivered()] == [
        ("sqs", "delivered"), ("lambda", "delivered"), ("https", "delivered")]


def test_pending_subscriptions_get_nothing(sns):
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com")
    sns.publish(TopicArn=topic, Message="x")
    assert sns.simulator.delivered() == []
