"""What a subscription receives, and where it goes.

Payload formats follow the Amazon SNS developer guide: the JSON notification document SQS, HTTP/S and email-json
subscribers receive, the Lambda event, raw message delivery, the HTTP headers, and the subscription confirmation.
Signatures are placeholders: nothing here can be verified with an SNS signing certificate.
"""
from __future__ import annotations

import base64
import hashlib
import json
import uuid
from dataclasses import dataclass, field
from typing import Callable, Optional

from .engine import ACCOUNT, LAMBDA_ARN, SQS_ARN, Published, Subscription, Topic, iso

HTTP_RETRIES = 3                  # the default healthy retry policy: 3 retries after the first attempt
MAX_RAW_SQS_ATTRIBUTES = 10       # SQS takes at most 10 message attributes


@dataclass
class Delivery:
    """One payload SNS sent (or tried to send) to one endpoint. `status` is "delivered", "failed" or
    "dead-lettered"; `kind` is "Notification", "SubscriptionConfirmation" or "UnsubscribeConfirmation"."""
    protocol: str
    endpoint: str
    topic_arn: str
    subscription_arn: Optional[str]
    kind: str
    body: str
    message_id: str
    attributes: dict = field(default_factory=dict)     # SQS message attributes (raw delivery to SQS)
    headers: dict = field(default_factory=dict)        # HTTP/S headers
    status: str = "delivered"
    attempts: int = 1
    error: Optional[str] = None

    @property
    def json(self):
        """The body parsed as JSON (a notification document, a Lambda event); raises ValueError for a raw body."""
        return json.loads(self.body)


def signature(*parts: str) -> str:
    return base64.b64encode(hashlib.sha256("\n".join(parts).encode()).digest() * 8).decode()


def cert_url(region: str) -> str:
    return f"https://sns.{region}.amazonaws.com/SimpleNotificationService-0000000000000000000000.pem"


def unsubscribe_url(region: str, sub_arn: str) -> str:
    return f"https://sns.{region}.amazonaws.com/?Action=Unsubscribe&SubscriptionArn={sub_arn}"


def message_for(protocol: str, published: Published) -> str:
    """The text a protocol gets: with MessageStructure "json", its own entry or "default"."""
    if published.structure != "json":
        return published.message
    doc = json.loads(published.message)
    return doc.get(protocol, doc["default"])


def envelope_attributes(attributes: dict) -> dict:
    out = {}
    for name, a in attributes.items():
        value = a.get("StringValue")
        if a.get("DataType") == "Binary":
            raw = a.get("BinaryValue", b"")
            value = base64.b64encode(raw if isinstance(raw, bytes) else str(raw).encode()).decode()
        out[name] = {"Type": a.get("DataType"), "Value": value}
    return out


def dumps(doc: dict) -> str:
    """The layout of the documents SNS sends: two-space indent, " : " between key and value."""
    return json.dumps(doc, indent=2, separators=(",", " : "), ensure_ascii=False)


def notification(sub: Subscription, topic: Topic, published: Published) -> dict:
    text = message_for(sub.protocol, published)
    doc = {"Type": "Notification", "MessageId": published.message_id}
    if topic.fifo:
        doc["SequenceNumber"] = published.sequence
    doc["TopicArn"] = topic.arn
    if published.subject is not None:
        doc["Subject"] = published.subject
    doc["Message"] = text
    doc["Timestamp"] = iso(published.timestamp)
    if not topic.fifo:
        doc["SignatureVersion"] = topic.attrs.get("SignatureVersion", "1")
        doc["Signature"] = signature(published.message_id, topic.arn, text)
        doc["SigningCertURL"] = cert_url(topic.region)
    doc["UnsubscribeURL"] = unsubscribe_url(topic.region, sub.arn)
    if published.attributes:
        doc["MessageAttributes"] = envelope_attributes(published.attributes)
    return doc


def lambda_event(sub: Subscription, topic: Topic, published: Published) -> dict:
    text = message_for("lambda", published)
    return {"Records": [{"EventSource": "aws:sns", "EventVersion": "1.0", "EventSubscriptionArn": sub.arn, "Sns": {
        "Type": "Notification", "MessageId": published.message_id, "TopicArn": topic.arn,
        "Subject": published.subject, "Message": text, "Timestamp": iso(published.timestamp),
        "SignatureVersion": topic.attrs.get("SignatureVersion", "1"),
        "Signature": signature(published.message_id, topic.arn, text), "SigningCertUrl": cert_url(topic.region),
        "UnsubscribeUrl": unsubscribe_url(topic.region, sub.arn),
        "MessageAttributes": envelope_attributes(published.attributes)}}]}


def confirmation(sub: Subscription, topic: Topic, now: float, kind: str = "SubscriptionConfirmation") -> dict:
    url = (f"https://sns.{topic.region}.amazonaws.com/?Action=ConfirmSubscription&TopicArn={topic.arn}"
           f"&Token={sub.token}")
    verb = "subscribe to" if kind == "SubscriptionConfirmation" else "unsubscribe from"
    text = (f"You have chosen to {verb} the topic {topic.arn}.\n"
            "To confirm the subscription, visit the SubscribeURL included in this message.")
    if kind != "SubscriptionConfirmation":
        text = (f"You have chosen to deactivate subscription {sub.arn}.\n"
                "To cancel this operation and restore the subscription, visit the SubscribeURL included in this "
                "message.")
    message_id = str(uuid.uuid4())
    return {"Type": kind, "MessageId": message_id, "Token": sub.token, "TopicArn": topic.arn, "Message": text,
            "SubscribeURL": url, "Timestamp": iso(now), "SignatureVersion": topic.attrs.get("SignatureVersion", "1"),
            "Signature": signature(message_id, topic.arn, text), "SigningCertURL": cert_url(topic.region)}


def _client(target, service: str, region: str):
    """A boto3 client for a target: a client as given (its region switched if needed), or a new client with dummy
    credentials when the target is a simulator object (it answers every client of its service while started)."""
    import boto3
    if hasattr(target, "meta") and getattr(target.meta, "service_model", None) is not None:
        if target.meta.region_name == region:
            return target
        creds = target._request_signer._credentials
        kw = {} if creds is None else {"aws_access_key_id": creds.access_key, "aws_secret_access_key": creds.secret_key,
                                        "aws_session_token": creds.token}
        return boto3.session.Session().client(service, region_name=region, endpoint_url=target.meta.endpoint_url
                                              if "amazonaws.com" not in target.meta.endpoint_url else None, **kw)
    return boto3.session.Session().client(service, region_name=region, aws_access_key_id="testing",
                                          aws_secret_access_key="testing")


class Router:
    """Sends deliveries to the configured targets and keeps every one in `log`.

    sqs: a boto3 SQS client, or a started aws-sqs-simulator Simulator, or None (deliveries are only logged).
    lambda_: a boto3 Lambda client, a started aws-lambda-simulator Simulator, a dict {function name or ARN:
             callable(event, context)}, or None.
    http: callable(url, headers, body) -> HTTP status code, or None (logged and answered 200).
    """

    def __init__(self, sqs=None, lambda_=None, http: Optional[Callable] = None, clock=None):
        self.sqs, self.lambda_, self.http, self.clock = sqs, lambda_, http, clock
        self.log: list = []

    # -- engine callbacks
    def deliver(self, sub: Subscription, topic: Topic, published: Published):
        if sub.protocol == "sqs":
            item = self._sqs_item(sub, topic, published)
        elif sub.protocol == "lambda":
            item = Delivery("lambda", sub.endpoint, topic.arn, sub.arn, "Notification",
                            json.dumps(lambda_event(sub, topic, published)), published.message_id)
        elif sub.protocol in ("http", "https"):
            item = self._http_item(sub, topic, published)
        elif sub.protocol == "email":
            item = Delivery("email", sub.endpoint, topic.arn, sub.arn, "Notification",
                            message_for("email", published), published.message_id)
        elif sub.protocol == "email-json":
            item = Delivery("email-json", sub.endpoint, topic.arn, sub.arn, "Notification",
                            dumps(notification(sub, topic, published)), published.message_id)
        else:                                            # sms
            item = Delivery("sms", sub.endpoint, topic.arn, sub.arn, "Notification", message_for("sms", published),
                            published.message_id)
        self._send(item, sub, published)
        self.log.append(item)

    def confirm(self, sub: Subscription, topic: Topic, kind: str = "SubscriptionConfirmation"):
        doc = confirmation(sub, topic, self.clock.now() if self.clock else 0.0, kind)
        body = dumps(doc)
        if sub.protocol == "email":
            body = doc["Message"].split("\n")[0] + "\n" + doc["SubscribeURL"]
        item = Delivery(sub.protocol, sub.endpoint, topic.arn, None if kind == "SubscriptionConfirmation" else sub.arn,
                        kind, body, doc["MessageId"])
        if sub.protocol in ("http", "https"):
            item.headers = self._headers(kind, doc["MessageId"], topic.arn, None, raw=False)
            if self.http is not None:
                try:
                    self.http(sub.endpoint, dict(item.headers), body)
                except Exception as e:  # noqa: BLE001  (an endpoint that fails is a result)
                    item.status, item.error = "failed", f"{type(e).__name__}: {e}"
        self.log.append(item)

    def unsubscribed(self, sub: Subscription, topic: Topic):
        if sub.protocol in ("http", "https"):
            self.confirm(sub, topic, "UnsubscribeConfirmation")

    # -- payloads
    def _sqs_item(self, sub, topic, published) -> Delivery:
        if sub.raw:
            item = Delivery("sqs", sub.endpoint, topic.arn, sub.arn, "Notification", message_for("sqs", published),
                            published.message_id, attributes=dict(published.attributes))
        else:
            item = Delivery("sqs", sub.endpoint, topic.arn, sub.arn, "Notification",
                            dumps(notification(sub, topic, published)), published.message_id)
        return item

    def _headers(self, kind: str, message_id: str, topic_arn: str, sub_arn, raw: bool) -> dict:
        h = {"x-amz-sns-message-type": kind, "x-amz-sns-message-id": message_id, "x-amz-sns-topic-arn": topic_arn}
        if sub_arn:
            h["x-amz-sns-subscription-arn"] = sub_arn
        if raw:
            h["x-amz-sns-rawdelivery"] = "true"
        h["Content-Type"] = "text/plain; charset=UTF-8"
        h["User-Agent"] = "Amazon Simple Notification Service Agent"
        return h

    def _http_item(self, sub, topic, published) -> Delivery:
        body = message_for(sub.protocol, published) if sub.raw else dumps(notification(sub, topic, published))
        item = Delivery(sub.protocol, sub.endpoint, topic.arn, sub.arn, "Notification", body, published.message_id)
        item.headers = self._headers("Notification", published.message_id, topic.arn, sub.arn, sub.raw)
        return item

    # -- sending
    def _send(self, item: Delivery, sub: Subscription, published: Published):
        try:
            if item.protocol == "sqs":
                self._to_sqs(item, published)
            elif item.protocol == "lambda":
                self._to_lambda(item)
            elif item.protocol in ("http", "https"):
                self._to_http(item, sub)
        except DeliveryFailed as e:
            item.status, item.error = "failed", str(e)
            target = _dead_letter_target(sub)
            if target:
                self._dead_letter(item, target)

    def _to_sqs(self, item: Delivery, published: Published):
        if item.attributes and len(item.attributes) > MAX_RAW_SQS_ATTRIBUTES:
            raise DeliveryFailed(f"raw delivery to SQS carries at most {MAX_RAW_SQS_ATTRIBUTES} message attributes")
        if self.sqs is None:
            return
        extra = {}
        if item.attributes:
            extra["MessageAttributes"] = {
                k: {"DataType": a["DataType"], **({"BinaryValue": a["BinaryValue"]} if a["DataType"] == "Binary"
                                                  else {"StringValue": a["StringValue"]})}
                for k, a in item.attributes.items()}
        if SQS_ARN.fullmatch(item.endpoint).group(3).endswith(".fifo"):
            extra["MessageGroupId"] = published.group
            extra["MessageDeduplicationId"] = hashlib.sha256(
                (published.dedup or published.message_id).encode()).hexdigest()
        self._sqs_send(item.endpoint, item.body, extra)

    def _sqs_send(self, queue_arn: str, body: str, extra: dict):
        import botocore.exceptions
        region, account, name = SQS_ARN.fullmatch(queue_arn).groups()
        client = _client(self.sqs, "sqs", region)
        try:
            url = client.get_queue_url(QueueName=name, QueueOwnerAWSAccountId=account)["QueueUrl"]
            client.send_message(QueueUrl=url, MessageBody=body, **extra)
        except botocore.exceptions.ClientError as e:
            raise DeliveryFailed(f"SQS {e.response['Error'].get('Code')}: {e.response['Error'].get('Message')}") \
                from None

    def _to_lambda(self, item: Delivery):
        if self.lambda_ is None:
            return
        region, account, name, qualifier = LAMBDA_ARN.fullmatch(item.endpoint).groups()
        if isinstance(self.lambda_, dict):
            fn = self.lambda_.get(item.endpoint) or self.lambda_.get(name)
            if fn is None:
                raise DeliveryFailed(f"Lambda ResourceNotFoundException: Function not found: {item.endpoint}")
            try:                    # SNS invokes asynchronously: an error inside the function is not a failed delivery
                fn(item.json, None)
            except Exception as e:  # noqa: BLE001
                item.error = f"function error {type(e).__name__}: {e}"
            return
        import botocore.exceptions
        client = _client(self.lambda_, "lambda", region)
        try:
            client.invoke(FunctionName=item.endpoint, InvocationType="Event", Payload=item.body.encode())
        except botocore.exceptions.ClientError as e:
            raise DeliveryFailed(f"Lambda {e.response['Error'].get('Code')}: {e.response['Error'].get('Message')}") \
                from None

    def _to_http(self, item: Delivery, sub: Subscription):
        if self.http is None:
            return
        retries = _retries(sub)
        error = "HTTP error"
        for attempt in range(1, retries + 2):
            item.attempts = attempt
            try:
                status = int(self.http(item.endpoint, dict(item.headers), item.body))
                error = f"HTTP {status}"
            except Exception as e:  # noqa: BLE001  (an endpoint that cannot be reached is a failed attempt)
                status, error = 0, f"{type(e).__name__}: {e}"
            if 200 <= status < 300:
                return
            if 400 <= status < 500 and status not in (404, 429):
                break                          # a client error is not retried
        raise DeliveryFailed(error)

    def _dead_letter(self, item: Delivery, queue_arn: str):
        if self.sqs is not None:
            extra = {}
            if item.attributes:
                extra["MessageAttributes"] = {
                    k: {"DataType": a["DataType"], **({"BinaryValue": a["BinaryValue"]} if a["DataType"] == "Binary"
                                                      else {"StringValue": a["StringValue"]})}
                    for k, a in list(item.attributes.items())[:MAX_RAW_SQS_ATTRIBUTES]}
            if queue_arn.endswith(".fifo"):
                extra["MessageGroupId"] = "sns-dlq"
                extra["MessageDeduplicationId"] = item.message_id
            try:
                self._sqs_send(queue_arn, item.body, extra)
            except DeliveryFailed as e:
                item.error = f"{item.error}; dead-letter queue: {e}"
                return
        item.status = "dead-lettered"


class DeliveryFailed(Exception):
    pass


def _dead_letter_target(sub: Subscription) -> Optional[str]:
    text = sub.attrs.get("RedrivePolicy")
    return json.loads(text).get("deadLetterTargetArn") if text else None


def _retries(sub: Subscription) -> int:
    text = sub.attrs.get("DeliveryPolicy")
    if text:
        policy = json.loads(text).get("healthyRetryPolicy") or {}
        if "numRetries" in policy:
            return int(policy["numRetries"])
    return HTTP_RETRIES


__all__ = ["Delivery", "Router", "ACCOUNT"]
