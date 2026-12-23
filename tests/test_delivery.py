"""Delivery: the payloads each protocol gets, and the targets (aws-sqs-simulator, aws-lambda-simulator, Python
functions, an HTTP callable), retries and dead-letter queues.

Written as stories (mockkit): Given / When / Then."""
import io
import json
import zipfile

import boto3
from conftest import KW, attrs, queue
from lambda_simulator import Simulator as Lam
from mockkit.story import feature
from sqs_simulator import Simulator as Sqs

from sns_simulator import Simulator

pytestmark = feature("Delivery")

L = "arn:aws:lambda:us-east-1:123456789012:function:"
GONE = "arn:aws:sqs:us-east-1:123456789012:gone"


def received(sqs, url: str) -> list:
    return sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, MessageAttributeNames=["All"],
                               AttributeNames=["All"]).get("Messages", [])


def redrive(arn: str) -> dict:
    return {"RedrivePolicy": json.dumps({"deadLetterTargetArn": arn})}


# ------------------------------------------------------------------------------------------------------ queues
def test_sqs_gets_the_notification_document(story, wired):
    """A queue receives SNS's JSON document around the message."""
    sns, sqs, sim = wired
    story.given("a queue subscribed to a topic")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    url, arn = queue(sqs, "jobs")
    sub = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)["SubscriptionArn"]
    with story.when("a message with a subject and attributes of every type is published") as published:
        published.value = out = sns.publish(TopicArn=topic, Message="order 7", Subject="New order",
                                            MessageAttributes=attrs(kind="paid", total=12.5, tags=["a"], blob=b"\x01"))
    (m,) = received(sqs, url)
    doc = json.loads(m["Body"])
    with story.then("the body has SNS's fields, in its order and layout"):
        assert m["Body"].startswith('{\n  "Type" : "Notification",\n  "MessageId" : ')
        assert list(doc) == ["Type", "MessageId", "TopicArn", "Subject", "Message", "Timestamp", "SignatureVersion",
                             "Signature", "SigningCertURL", "UnsubscribeURL", "MessageAttributes"]
        assert (doc["MessageId"], doc["TopicArn"], doc["Subject"], doc["Message"]) == (out["MessageId"], topic, "New order",
                                                                                      "order 7")
        assert doc["UnsubscribeURL"].endswith("SubscriptionArn=" + sub)
    with story.then("the attributes are inside the body, not on the SQS message"):
        assert doc["MessageAttributes"] == {"kind": {"Type": "String", "Value": "paid"},
                                            "total": {"Type": "Number", "Value": "12.5"},
                                            "tags": {"Type": "String.Array", "Value": '["a"]'},
                                            "blob": {"Type": "Binary", "Value": "AQ=="}}
        assert "MessageAttributes" not in m
    with story.then("the simulator kept the delivery"):
        (d,) = sim.delivered(endpoint=arn)
        assert d.status == "delivered" and d.subscription_arn == sub


def test_raw_delivery_to_sqs(story, wired):
    """With raw delivery the queue gets the message itself."""
    sns, sqs, sim = wired
    story.given("a queue subscribed with RawMessageDelivery")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    url, arn = queue(sqs, "jobs")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    with story.when("a message with a text and a binary attribute is published"):
        sns.publish(TopicArn=topic, Message="order 7", MessageAttributes=attrs(kind="paid", blob=b"\x01"))
    with story.then("body and attributes arrive as they were"):
        (m,) = received(sqs, url)
        assert m["Body"] == "order 7"
        assert m["MessageAttributes"]["kind"] == {"StringValue": "paid", "DataType": "String"}
        assert m["MessageAttributes"]["blob"]["BinaryValue"] == b"\x01"


def test_raw_delivery_with_more_than_ten_attributes_fails_into_the_dead_letter_queue(story, wired):
    """SQS takes 10 attributes. A raw message with 11 is not lost when there is a dead-letter queue."""
    sns, sqs, sim = wired
    story.given("a queue with raw delivery and a dead-letter queue")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    url, arn = queue(sqs, "jobs")
    dead_url, dead = queue(sqs, "jobs-dead")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true", **redrive(dead)})
    with story.when("a message with 11 attributes is published"):
        sns.publish(TopicArn=topic, Message="many", MessageAttributes=attrs(**{f"a{i}": "x" for i in range(11)}))
    with story.then("the queue is empty and the dead-letter queue has the message, with 10 attributes"):
        assert received(sqs, url) == [] and sim.deliveries[-1].status == "dead-lettered"
        (m,) = received(sqs, dead_url)
        assert m["Body"] == "many" and len(m["MessageAttributes"]) == 10


def test_fifo_topic_to_fifo_queue_keeps_order_and_group(story, wired):
    """Order, group and deduplication reach the queue."""
    sns, sqs, sim = wired
    story.given("a FIFO topic with a FIFO queue and a standard queue")
    topic = sns.create_topic(Name="orders.fifo", Attributes={"FifoTopic": "true", "ContentBasedDeduplication": "true"})["TopicArn"]
    url, arn = queue(sqs, "jobs.fifo", FifoQueue="true")
    plain_url, plain = queue(sqs, "audit")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=plain)
    with story.when("three messages of one group are published, and the first one again"):
        for n in (0, 1, 2, 0):
            sns.publish(TopicArn=topic, Message=f"step {n}", MessageGroupId="order-7")
    with story.then("the FIFO queue has three, in order, with their group"):
        got = received(sqs, url)
        docs = [json.loads(m["Body"]) for m in got]
        assert [d["Message"] for d in docs] == ["step 0", "step 1", "step 2"]
        assert {m["Attributes"]["MessageGroupId"] for m in got} == {"order-7"}
    with story.then("the documents have a sequence number and no signature"):
        assert "Signature" not in docs[0] and len(docs[0]["SequenceNumber"]) == 20
    with story.then("the standard queue has three as well"):
        assert len(received(sqs, plain_url)) == 3


def test_a_missing_queue_fails_the_delivery(story, wired):
    """Publish succeeds although a queue is gone, as with real SNS; the test sees the failed delivery."""
    sns, sqs, sim = wired
    story.given("a subscription of a queue that does not exist")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=GONE)
    with story.when("a message is published") as published:
        published.value = sns.publish(TopicArn=topic, Message="x")
    with story.then("the publisher gets a message id"):
        assert published.value["MessageId"]
    with story.then("the delivery failed, with the queue's error"):
        (d,) = sim.deliveries
        assert d.status == "failed" and "NonExistentQueue" in d.error


def test_a_missing_dead_letter_queue_is_reported(story, wired):
    """When the dead-letter queue is gone too, the delivery says so."""
    sns, sqs, sim = wired
    story.given("a subscription whose queue and dead-letter queue do not exist")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=GONE, Attributes=redrive(GONE + "-too"))
    with story.when("a message is published"):
        sns.publish(TopicArn=topic, Message="x")
    with story.then("the delivery failed, and the error names the dead-letter queue"):
        assert sim.deliveries[0].status == "failed" and "dead-letter queue" in sim.deliveries[0].error


def test_queue_in_another_region(story, wired):
    """A topic delivers to queues of other regions."""
    sns, sqs, sim = wired
    story.given("a topic in us-east-1 and a queue in eu-west-1")
    west = boto3.client("sqs", **{**KW, "region_name": "eu-west-1"})
    url, arn = queue(west, "jobs")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
    with story.when("a message is published"):
        sns.publish(TopicArn=topic, Message="far")
    with story.then("the queue has it"):
        assert json.loads(received(west, url)[0]["Body"])["Message"] == "far"


def test_a_plain_sqs_client_as_target(story):
    """Any boto3 SQS client can be the target, for example one of another emulator."""
    with Sqs():
        story.given("a simulator that was given a boto3 client")
        sqs = boto3.client("sqs", **KW)
        url, arn = queue(sqs, "jobs")
        with Simulator(sqs=sqs):
            sns = boto3.client("sns", **KW)
            topic = sns.create_topic(Name="orders")["TopicArn"]
            sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn)
            with story.when("a message is published"):
                sns.publish(TopicArn=topic, Message="via client")
        with story.then("it was sent through that client"):
            assert json.loads(received(sqs, url)[0]["Body"])["Message"] == "via client"


def test_a_client_target_in_another_region_and_a_fifo_dead_letter_queue(story):
    """The queue's region counts, not the client's; a FIFO dead-letter queue gets a group."""
    with Sqs():
        story.given("a client for eu-west-1 as target, a FIFO dead-letter queue there, and a missing queue in us-east-1")
        sqs = boto3.client("sqs", **{**KW, "region_name": "eu-west-1"})
        dead_url, dead = queue(sqs, "dead.fifo", FifoQueue="true")
        with Simulator(sqs=sqs) as sim:
            sns = boto3.client("sns", **KW)
            topic = sns.create_topic(Name="orders")["TopicArn"]
            sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=GONE, Attributes=redrive(dead))
            with story.when("a message is published"):
                sns.publish(TopicArn=topic, Message="lost")
        with story.then("it is in the dead-letter queue, with a message group"):
            (m,) = received(sqs, dead_url)
            assert sim.deliveries[0].status == "dead-lettered"
            assert json.loads(m["Body"])["Message"] == "lost" and m["Attributes"]["MessageGroupId"] == "sns-dlq"


# ------------------------------------------------------------------------------------------------------ functions
def test_lambda_functions_as_python_callables(story):
    """A handler can be tested as a plain Python function; what it raises is its own problem, as on Lambda."""
    seen = []
    with Simulator(lambda_={"worker": lambda event, context: seen.append(event),
                            L + "broken": lambda event, context: 1 / 0}) as sim:
        story.given("a function that works, one that raises, and one that does not exist")
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        sub, *_ = [sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + name)["SubscriptionArn"]
                   for name in ("worker", "broken", "absent")]
        with story.when("a message is published"):
            sns.publish(TopicArn=topic, Message="hello", MessageAttributes=attrs(kind="x"))
    with story.then("the function got the Lambda event of SNS"):
        (event,) = seen
        record = event["Records"][0]
        assert (record["EventSource"], record["EventVersion"], record["EventSubscriptionArn"]) == ("aws:sns", "1.0", sub)
        assert list(record["Sns"]) == ["Type", "MessageId", "TopicArn", "Subject", "Message", "Timestamp", "SignatureVersion",
                                       "Signature", "SigningCertUrl", "UnsubscribeUrl", "MessageAttributes"]
        assert record["Sns"]["Subject"] is None
        assert record["Sns"]["MessageAttributes"] == {"kind": {"Type": "String", "Value": "x"}}
    ok, broken, absent = sim.deliveries
    with story.then("the delivery to the function that raises counts as made, with the error kept"):
        assert ok.status == "delivered" and ok.error is None
        assert broken.status == "delivered" and "ZeroDivisionError" in broken.error
    with story.then("the one to the missing function failed"):
        assert absent.status == "failed" and "Function not found" in absent.error


def test_aws_lambda_simulator_as_target(story):
    """A topic invokes the functions of aws-lambda-simulator."""
    package = io.BytesIO()
    with zipfile.ZipFile(package, "w") as z:
        z.writestr("app.py", "def handler(event, context):\n    return event['Records'][0]['Sns']['Message']\n")
    with Lam() as lam_sim, Simulator(lambda_=lam_sim) as sim:
        story.given("a function in the Lambda simulator, subscribed beside one that is missing")
        boto3.client("lambda", **KW).create_function(
            FunctionName="worker", Runtime="python3.12", Handler="app.handler", Role="arn:aws:iam::123456789012:role/r",
            Code={"ZipFile": package.getvalue()})
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        for name in ("worker", "missing"):
            sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + name)
        with story.when("a message is published"):
            sns.publish(TopicArn=topic, Message="to lambda")
        with story.then("the function ran once, invoked asynchronously"):
            (run,) = lam_sim.engine.invocations
            assert run["InvocationType"] == "Event" and json.loads(run["payload"]) == "to lambda"
        with story.then("the delivery to the missing one failed"):
            assert [d.status for d in sim.deliveries] == ["delivered", "failed"]


# ------------------------------------------------------------------------------------------------------ web endpoints
def test_http_delivery_retries_then_dead_letters(story):
    """A web endpoint that answers 500 is tried 4 times, then the message goes to the dead-letter queue."""
    calls = []

    def endpoint(url, headers, body):
        calls.append((url, headers, body))
        return 500 if "flaky" in url else 200

    with Sqs() as queues, Simulator(sqs=queues, http=endpoint) as sim:
        story.given("an endpoint that works, and one that answers 500 and has a dead-letter queue")
        sns = boto3.client("sns", **KW)
        sqs = boto3.client("sqs", **KW)
        dead_url, dead = queue(sqs, "dead")
        topic = sns.create_topic(Name="orders")["TopicArn"]
        sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://ok.example.com/hook")
        sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://flaky.example.com/hook", Attributes=redrive(dead))
        sim.confirm_pending()
        assert len(calls) == 2                               # the two confirmations
        with story.when("a message is published"):
            sns.publish(TopicArn=topic, Message="ping")
        with story.then("the first endpoint was called once and the other 4 times"):
            assert len(calls) == 2 + 1 + 4
            url, headers, body = calls[2]
            assert headers["x-amz-sns-message-type"] == "Notification" and json.loads(body)["Message"] == "ping"
        with story.then("the second delivery ended in the dead-letter queue"):
            ok, flaky = sim.delivered()
            assert (ok.status, flaky.status, flaky.attempts, flaky.error) == ("delivered", "dead-lettered", 4, "HTTP 500")
            assert json.loads(received(sqs, dead_url)[0]["Body"])["Message"] == "ping"


def test_http_client_errors_are_not_retried_and_policies_set_the_retries(story):
    """403 is final, a refused connection is retried, and a delivery policy says how often."""
    calls = []

    def endpoint(url, headers, body):
        calls.append(url)
        if "down" in url:
            raise ConnectionError("refused")
        return 403 if "forbidden" in url else 503

    with Simulator(http=endpoint) as sim:
        story.given("endpoints that answer 403, refuse the connection, and answer 503 with a policy of one retry")
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        for host in ("forbidden", "down", "busy"):
            sns.subscribe(TopicArn=topic, Protocol="http", Endpoint=f"http://{host}.example.com",
                          Attributes={"DeliveryPolicy": json.dumps({"healthyRetryPolicy": {"numRetries": 1}})}
                          if host == "busy" else {})
        sim.confirm_pending()
        calls.clear()
        with story.when("a message is published"):
            sns.publish(TopicArn=topic, Message="x")
        forbidden, down, busy = sim.delivered()
        with story.then("403 is tried once"):
            assert (forbidden.attempts, forbidden.status, forbidden.error) == (1, "failed", "HTTP 403")
        with story.then("the refused connection is tried 4 times"):
            assert down.attempts == 4 and "ConnectionError: refused" in down.error
        with story.then("503 is tried twice, as its policy says"):
            assert busy.attempts == 2 and busy.error == "HTTP 503"
        with story.then("the endpoints saw those calls"):
            assert len(calls) == 1 + 4 + 2


def test_raw_http_delivery_and_failing_confirmation(story):
    """Raw delivery sends the message itself, and a confirmation that fails is kept."""
    def endpoint(url, headers, body):
        if headers["x-amz-sns-message-type"] == "SubscriptionConfirmation":
            raise TimeoutError("slow")
        return 200

    with Simulator(http=endpoint) as sim:
        story.given("an endpoint with raw delivery that times out on the confirmation")
        sns = boto3.client("sns", **KW)
        topic = sns.create_topic(Name="orders")["TopicArn"]
        sns.subscribe(TopicArn=topic, Protocol="http", Endpoint="http://e.example.com", Attributes={"RawMessageDelivery": "true"})
        with story.then("the confirmation failed, with the error"):
            (confirmation,) = sim.delivered(kind="SubscriptionConfirmation")
            assert confirmation.status == "failed" and "TimeoutError" in confirmation.error
        with story.when("it is confirmed by the test and a message published"):
            sim.confirm_pending()
            sns.publish(TopicArn=topic, Message="raw body")
        (d,) = sim.delivered()
        with story.then("the body is the message, and a header says raw"):
            assert d.body == "raw body" and d.headers["x-amz-sns-rawdelivery"] == "true"
        with story.when("the test reads the body as JSON") as read:
            read.value = d.json
        with story.then("it is a ValueError"):
            assert read.raised(ValueError)


# ------------------------------------------------------------------------------------------------------ the rest
def test_email_sms_and_email_json(story, sns):
    """Mail and SMS are kept for the test to read."""
    story.given("a mail address, one that takes JSON, and a phone number")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    for protocol, endpoint in (("email", "a@example.com"), ("email-json", "b@example.com"), ("sms", "+15555550100")):
        sns.subscribe(TopicArn=topic, Protocol=protocol, Endpoint=endpoint)
    sns.simulator.confirm_pending()
    with story.when("a message with a subject is published"):
        sns.publish(TopicArn=topic, Message="hello", Subject="Hi")
    with story.then("mail and SMS have the text, and the JSON mail the document"):
        email, email_json, sms = sns.simulator.delivered()
        assert (email.body, sms.body, email_json.json["Subject"]) == ("hello", "hello", "Hi")


def test_without_targets_nothing_leaves_the_process(story, sns):
    """Without targets every delivery is kept and counts as made."""
    story.given("a simulator without targets; a queue, a function and a web endpoint are subscribed")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:123456789012:q")
    sns.subscribe(TopicArn=topic, Protocol="lambda", Endpoint=L + "w")
    sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com")
    sns.simulator.confirm_pending()
    with story.when("a message is published"):
        sns.publish(TopicArn=topic, Message="x")
    with story.then("there are three deliveries"):
        assert [(d.protocol, d.status) for d in sns.simulator.delivered()] == [
            ("sqs", "delivered"), ("lambda", "delivered"), ("https", "delivered")]


def test_pending_subscriptions_get_nothing(story, sns):
    """Nothing is delivered before a subscription is confirmed."""
    story.given("a web endpoint that is not confirmed")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="https", Endpoint="https://example.com")
    with story.when("a message is published"):
        sns.publish(TopicArn=topic, Message="x")
    with story.then("there is no delivery"):
        assert sns.simulator.delivered() == []
