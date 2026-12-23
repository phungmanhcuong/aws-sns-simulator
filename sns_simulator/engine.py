"""The SNS engine: topics, subscriptions and publishing in memory, on a clock that can be moved.

Response shapes come from the botocore model of SNS (API 2010-03-31); error codes, messages and limits from the
Amazon SNS API reference and developer guide. They have not yet been checked against recordings of the real service:
docs/limits.md says what that means.
"""
from __future__ import annotations

import base64
import hashlib
import json
import re
import secrets
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Optional

from . import filters

ACCOUNT = "123456789012"
MAX_MESSAGE_BYTES = 262144                 # message, subject and attributes together
MAX_BATCH = 10
DEDUP_WINDOW = 300.0                       # FIFO deduplication interval, seconds
PAGE = 100                                 # ListTopics / ListSubscriptions page size
MAX_TAGS = 50
PENDING = "pending confirmation"
PROTOCOLS = ("http", "https", "email", "email-json", "sms", "sqs", "application", "lambda", "firehose")
NOT_SIMULATED_PROTOCOLS = ("application", "firehose")
CONFIRM_NEEDED = ("http", "https", "email", "email-json")
RAW_PROTOCOLS = ("sqs", "http", "https", "firehose")
TOPIC_NAME = re.compile(r"[A-Za-z0-9_-]{1,256}")
FIFO_NAME = re.compile(r"[A-Za-z0-9_-]{1,251}\.fifo")
TOPIC_ARN = re.compile(r"arn:aws:sns:([a-z0-9-]+):(\d{12}):([A-Za-z0-9_.-]{1,256})")
SQS_ARN = re.compile(r"arn:aws:sqs:([a-z0-9-]+):(\d{12}):([A-Za-z0-9_.-]{1,80})")
LAMBDA_ARN = re.compile(r"arn:aws:lambda:([a-z0-9-]+):(\d{12}):function:([A-Za-z0-9_-]{1,64})(?::([A-Za-z0-9$_-]+))?")
ENTRY_ID = re.compile(r"[A-Za-z0-9_-]{1,80}")
ATTRIBUTE_NAME = re.compile(r"[A-Za-z0-9_.-]{1,256}")
SUBJECT = re.compile(r"[\x20-\x7e]{1,100}")
TOPIC_SETTABLE = ("DeliveryPolicy", "DisplayName", "Policy", "SignatureVersion", "TracingConfig", "KmsMasterKeyId",
                  "ContentBasedDeduplication", "ArchivePolicy", "FifoThroughputScope", "HTTPSuccessFeedbackRoleArn",
                  "HTTPFailureFeedbackRoleArn", "HTTPSuccessFeedbackSampleRate", "LambdaSuccessFeedbackRoleArn",
                  "LambdaFailureFeedbackRoleArn", "LambdaSuccessFeedbackSampleRate", "SQSSuccessFeedbackRoleArn",
                  "SQSFailureFeedbackRoleArn", "SQSSuccessFeedbackSampleRate")
TOPIC_CREATE = TOPIC_SETTABLE + ("FifoTopic",)
SUBSCRIPTION_SETTABLE = ("DeliveryPolicy", "FilterPolicy", "FilterPolicyScope", "RawMessageDelivery", "RedrivePolicy",
                         "SubscriptionRoleArn", "ReplayPolicy")
DEFAULT_DELIVERY_POLICY = {"http": {"defaultHealthyRetryPolicy": {
    "minDelayTarget": 20, "maxDelayTarget": 20, "numRetries": 3, "numMaxDelayRetries": 0, "numNoDelayRetries": 0,
    "numMinDelayRetries": 0, "backoffFunction": "linear"}, "disableSubscriptionOverrides": False,
    "defaultRequestPolicy": {"headerContentType": "text/plain; charset=UTF-8"}}}
STRUCTURE_KEYS = ("default", "sqs", "lambda", "http", "https", "email", "email-json", "sms", "application", "firehose")


class SnsError(Exception):
    def __init__(self, code: str, message: str, status: int = 400):
        super().__init__(f"{code}: {message}")
        self.code, self.message, self.status = code, message, status


class NotSimulated(NotImplementedError):
    """The operation or option is outside what this simulator covers (see docs/limits.md)."""


def invalid(what: str) -> SnsError:
    return SnsError("InvalidParameter", f"Invalid parameter: {what}")


def value_invalid(message: str) -> SnsError:
    return SnsError("ParameterValueInvalid", message)


NO_TOPIC = ("NotFound", "Topic does not exist", 404)
NO_SUBSCRIPTION = ("NotFound", "Subscription does not exist", 404)


class Clock:
    """Wall-clock time plus whatever you add: `advance(300)` ends a FIFO deduplication interval without sleeping."""

    def __init__(self):
        self.offset = 0.0

    def now(self) -> float:
        return time.time() + self.offset

    def advance(self, seconds: float):
        self.offset += float(seconds)


def iso(t: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + f".{int(t * 1000) % 1000:03d}Z"


@dataclass
class Subscription:
    arn: str
    topic_arn: str
    protocol: str
    endpoint: str
    attrs: dict
    pending: bool
    token: str
    authenticated: bool = False
    policy: dict = field(default_factory=dict)       # the parsed FilterPolicy

    @property
    def raw(self) -> bool:
        return self.attrs.get("RawMessageDelivery") == "true"

    @property
    def shown_arn(self) -> str:
        return "PendingConfirmation" if self.pending else self.arn


@dataclass
class Topic:
    name: str
    arn: str
    region: str
    attrs: dict
    fifo: bool
    tags: dict = field(default_factory=dict)
    subscriptions: list = field(default_factory=list)   # subscription ARNs, in creation order
    deleted: int = 0
    dedup: dict = field(default_factory=dict)            # dedup id -> (message id, sequence number, until)
    sequence: int = field(default_factory=lambda: 10000000000000000000 + secrets.randbelow(10 ** 6) * 1000)
    published: list = field(default_factory=list)       # Published, in order


@dataclass
class Published:
    """One message SNS accepted, as the topic keeps it for `inspect()`."""
    message_id: str
    message: str
    subject: Optional[str]
    attributes: dict
    structure: Optional[str]
    group: Optional[str]
    dedup: Optional[str]
    sequence: Optional[str]
    timestamp: float


def default_policy(arn: str, owner: str) -> str:
    return json.dumps({"Version": "2008-10-17", "Id": "__default_policy_ID", "Statement": [{
        "Sid": "__default_statement_ID", "Effect": "Allow", "Principal": {"AWS": "*"},
        "Action": ["SNS:GetTopicAttributes", "SNS:SetTopicAttributes", "SNS:AddPermission", "SNS:RemovePermission",
                   "SNS:DeleteTopic", "SNS:Subscribe", "SNS:ListSubscriptionsByTopic", "SNS:Publish"],
        "Resource": arn, "Condition": {"StringEquals": {"AWS:SourceOwner": owner}}}]}, separators=(",", ":"))


def attributes_size(attributes: dict) -> int:
    total = 0
    for name, a in attributes.items():
        value = a.get("StringValue") if a.get("StringValue") is not None else a.get("BinaryValue", b"")
        total += len(name.encode()) + len(a.get("DataType", "").encode())
        total += len(value) if isinstance(value, bytes) else len(str(value).encode())
    return total


def check_attributes(attributes: dict):
    """Message attributes as SNS checks them on Publish."""
    for name, a in attributes.items():
        if not ATTRIBUTE_NAME.fullmatch(name) or name.startswith((".", "AWS.", "Amazon.")) or name.endswith(".") \
                or ".." in name:
            raise invalid(f"MessageAttributes Reason: Message attribute name '{name}' is invalid")
        kind = a.get("DataType", "")
        if kind not in ("String", "Number", "Binary", "String.Array"):
            raise value_invalid(f"The message attribute '{name}' has an invalid message attribute type, the set of "
                                "supported type prefixes is Binary, Number, and String.")
        if kind == "Binary":
            if not a.get("BinaryValue"):
                raise value_invalid(f"The message attribute '{name}' must contain non-empty message attribute value "
                                    "for message attribute type 'Binary'.")
            continue
        value = a.get("StringValue")
        if value is None or value == "":
            raise value_invalid(f"The message attribute '{name}' must contain non-empty message attribute value for "
                                f"message attribute type '{kind}'.")
        if kind == "Number":
            try:
                n = float(value)
            except ValueError:
                raise value_invalid(f"Could not cast message attribute '{name}' value to number.") from None
            if not -1e9 <= n <= 1e9 or len(value.split(".")[-1]) > 5 and "." in value:
                raise value_invalid(f"Value of message attribute '{name}' is out of the supported range: numbers "
                                    "go from -10^9 to 10^9 with 5 digits of precision after the decimal point.")
        if kind == "String.Array":
            try:
                items = json.loads(value)
            except ValueError:
                items = None
            if not isinstance(items, list) or any(isinstance(x, (dict, list)) for x in items):
                raise value_invalid(f"The message attribute '{name}' with type 'String.Array' must be a JSON array "
                                    "of strings, numbers, true, false or null.")


class Engine:
    """SNS operations on in-memory state. `deliver(subscription, topic, published)` is called for every confirmed
    subscription a published message passes the filter policy of; `confirm(subscription, topic)` when a subscription
    needs confirming. The Simulator wires both to the delivery targets (sns_simulator.delivery)."""

    def __init__(self, clock: Optional[Clock] = None, deliver: Optional[Callable] = None,
                 confirm: Optional[Callable] = None, unsubscribed: Optional[Callable] = None):
        self.clock = clock or Clock()
        self.topics: dict = {}            # arn -> Topic
        self.subscriptions: dict = {}     # arn -> Subscription
        self.deliver = deliver or (lambda sub, topic, msg: None)
        self.confirm = confirm or (lambda sub, topic: None)
        self.unsubscribed = unsubscribed or (lambda sub, topic: None)
        self.region = "us-east-1"

    # -- entry
    def call(self, op: str, params: dict, ctx: dict) -> dict:
        handler = getattr(self, "op_" + op, None)
        if handler is None:
            raise NotSimulated(f"SNS operation {op} is not simulated (see docs/limits.md)")
        self.region = ctx.get("region") or "us-east-1"
        return handler(params)

    # -- lookups
    def _topic(self, arn, what: str = "TopicArn") -> Topic:
        m = TOPIC_ARN.fullmatch(str(arn or ""))
        if not m:
            raise invalid(what)
        if m.group(1) != self.region:
            raise invalid(what)
        topic = self.topics.get(arn)
        if topic is None:
            raise SnsError(*NO_TOPIC)
        return topic

    def _subscription(self, arn) -> Subscription:
        arn = str(arn or "")
        parts = arn.rsplit(":", 1)
        if len(parts) != 2 or not TOPIC_ARN.fullmatch(parts[0]):
            raise invalid("SubscriptionArn")
        sub = self.subscriptions.get(arn)
        if sub is None or sub.pending:
            raise SnsError(*NO_SUBSCRIPTION)
        return sub

    def topic_by_name(self, name: str, region: Optional[str] = None) -> Topic:
        for t in self.topics.values():
            if t.name == name and (region is None or t.region == region):
                return t
        raise KeyError(f"no topic named {name!r}")

    # -- topics
    def op_CreateTopic(self, p: dict) -> dict:
        name = p["Name"]
        if p.get("DataProtectionPolicy"):
            raise NotSimulated("DataProtectionPolicy of CreateTopic is not simulated (see docs/limits.md)")
        attrs = dict(p.get("Attributes") or {})
        for key in attrs:
            if key not in TOPIC_CREATE:
                raise invalid("AttributeName")
        fifo_flag = str(attrs.get("FifoTopic", "false")).lower()
        if fifo_flag not in ("true", "false"):
            raise invalid("FifoTopic Reason: Invalid value. Valid values are true and false")
        fifo = fifo_flag == "true"
        if fifo and not FIFO_NAME.fullmatch(name):
            raise invalid("Fifo Topic names must end with .fifo and must be made up of only uppercase and lowercase "
                          "ASCII letters, numbers, underscores, and hyphens, and must be between 1 and 256 characters "
                          "long.")
        if not fifo and not TOPIC_NAME.fullmatch(name):
            raise invalid("Topic Name")
        if not fifo and ("ContentBasedDeduplication" in attrs or "FifoThroughputScope" in attrs):
            raise invalid("Attributes Reason: ContentBasedDeduplication and FifoThroughputScope can only be set "
                          "for FIFO topics")
        arn = f"arn:aws:sns:{self.region}:{ACCOUNT}:{name}"
        values = {k: self._topic_value(k, str(v), fifo) for k, v in attrs.items()}
        tags = {t["Key"]: t["Value"] for t in p.get("Tags") or []}
        existing = self.topics.get(arn)
        if existing is not None:
            for k, v in values.items():
                if existing.attrs.get(k, self._topic_default(k, existing)) != v:
                    raise invalid("Attributes Reason: Topic already exists with different attributes")
            if tags and tags != existing.tags:
                raise invalid("Tags Reason: Topic already exists with different tags")
            return {"TopicArn": arn}
        self._check_tags(tags, {})
        base = {"Policy": default_policy(arn, ACCOUNT), "DisplayName": "",
                "EffectiveDeliveryPolicy": json.dumps(DEFAULT_DELIVERY_POLICY, separators=(",", ":"))}
        if fifo:
            base.update({"FifoTopic": "true", "ContentBasedDeduplication": "false", "FifoThroughputScope": "Topic"})
        base.update({k: v for k, v in values.items() if k != "FifoTopic"})
        self.topics[arn] = Topic(name, arn, self.region, base, fifo, tags)
        return {"TopicArn": arn}

    @staticmethod
    def _topic_default(key: str, topic: Topic) -> str:
        return {"FifoTopic": "true" if topic.fifo else "false"}.get(key, "")

    def _topic_value(self, key: str, value: str, fifo: bool) -> str:
        if key == "SignatureVersion" and value not in ("1", "2"):
            raise invalid("SignatureVersion")
        if key == "TracingConfig" and value not in ("PassThrough", "Active"):
            raise invalid("TracingConfig")
        if key == "DisplayName" and len(value) > 100:
            raise invalid("DisplayName")
        if key == "ContentBasedDeduplication" and value.lower() not in ("true", "false"):
            raise invalid("ContentBasedDeduplication Reason: Invalid value. Valid values are true and false")
        if key == "FifoThroughputScope" and value not in ("Topic", "MessageGroup"):
            raise invalid("FifoThroughputScope")
        if key in ("Policy", "DeliveryPolicy", "ArchivePolicy"):
            try:
                doc = json.loads(value)
            except ValueError:
                raise invalid(f"{key}: failed to parse JSON") from None
            if not isinstance(doc, dict):
                raise invalid(f"{key}: must be a JSON object")
            if key == "ArchivePolicy" and not fifo:
                raise invalid("ArchivePolicy Reason: Message archiving is supported for FIFO topics only")
        if key in ("ContentBasedDeduplication",):
            return value.lower()
        return value

    def op_DeleteTopic(self, p: dict) -> dict:
        arn = p["TopicArn"]
        if not TOPIC_ARN.fullmatch(arn):
            raise invalid("TopicArn")
        topic = self.topics.pop(arn, None)
        if topic is not None:                        # deleting a topic that does not exist is not an error
            for sub_arn in topic.subscriptions:
                self.subscriptions.pop(sub_arn, None)
        return {}

    def op_GetTopicAttributes(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        subs = [self.subscriptions[a] for a in topic.subscriptions]
        out = {"Policy": topic.attrs["Policy"], "Owner": ACCOUNT,
               "SubscriptionsPending": str(sum(s.pending for s in subs)), "TopicArn": topic.arn,
               "EffectiveDeliveryPolicy": topic.attrs["EffectiveDeliveryPolicy"],
               "SubscriptionsConfirmed": str(sum(not s.pending for s in subs)),
               "DisplayName": topic.attrs["DisplayName"], "SubscriptionsDeleted": str(topic.deleted)}
        out.update({k: v for k, v in topic.attrs.items() if k not in out})
        return {"Attributes": out}

    def op_SetTopicAttributes(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        key, value = p["AttributeName"], p.get("AttributeValue", "")
        if key not in TOPIC_SETTABLE:
            raise invalid("AttributeName")
        if not topic.fifo and key in ("ContentBasedDeduplication", "FifoThroughputScope"):
            raise invalid(f"AttributeName Reason: {key} can only be set for FIFO topics")
        if key == "DeliveryPolicy":
            self._topic_value(key, value, topic.fifo)
            merged = json.loads(topic.attrs["EffectiveDeliveryPolicy"])
            merged.update(json.loads(value))
            topic.attrs["EffectiveDeliveryPolicy"] = json.dumps(merged, separators=(",", ":"))
            topic.attrs[key] = value
            return {}
        if value == "" and key in ("KmsMasterKeyId", "ArchivePolicy"):
            topic.attrs.pop(key, None)
            return {}
        topic.attrs[key] = self._topic_value(key, value, topic.fifo)
        return {}

    def op_ListTopics(self, p: dict) -> dict:
        arns = sorted(a for a, t in self.topics.items() if t.region == self.region)
        return self._page(arns, p.get("NextToken"), lambda a: {"TopicArn": a}, "Topics")

    def _page(self, items: list, token, render, key: str) -> dict:
        start = 0
        if token:
            try:
                start = int(base64.b64decode(token).decode())
            except (ValueError, UnicodeDecodeError):
                raise invalid("NextToken") from None
        out = {key: [render(x) for x in items[start:start + PAGE]]}
        if start + PAGE < len(items):
            out["NextToken"] = base64.b64encode(str(start + PAGE).encode()).decode()
        return out

    # -- tags
    def _check_tags(self, new: dict, old: dict):
        for k, v in new.items():
            if not 1 <= len(k) <= 128 or len(v) > 256 or k.startswith("aws:"):
                raise invalid("Tags Reason: Tag key or value is not valid")
        if len({**old, **new}) > MAX_TAGS:
            raise SnsError("TagLimitExceeded", "Could not complete request: tag quota of per resource exceeded")

    def _tagged(self, arn) -> Topic:
        topic = self.topics.get(arn)
        if topic is None or topic.region != self.region:
            raise SnsError("ResourceNotFound", "Resource does not exist", 404)
        return topic

    def op_TagResource(self, p: dict) -> dict:
        topic = self._tagged(p["ResourceArn"])
        new = {t["Key"]: t["Value"] for t in p["Tags"]}
        self._check_tags(new, topic.tags)
        topic.tags.update(new)
        return {}

    def op_UntagResource(self, p: dict) -> dict:
        topic = self._tagged(p["ResourceArn"])
        for k in p["TagKeys"]:
            topic.tags.pop(k, None)
        return {}

    def op_ListTagsForResource(self, p: dict) -> dict:
        topic = self._tagged(p["ResourceArn"])
        return {"Tags": [{"Key": k, "Value": v} for k, v in topic.tags.items()]}

    # -- permissions
    def op_AddPermission(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        policy = json.loads(topic.attrs["Policy"])
        label = p["Label"]
        if any(s.get("Sid") == label for s in policy.get("Statement", [])):
            raise invalid("Statement already exists")
        accounts = [f"arn:aws:iam::{a}:root" for a in p["AWSAccountId"]]
        actions = [f"SNS:{a}" for a in p["ActionName"]]
        policy.setdefault("Statement", []).append({
            "Sid": label, "Effect": "Allow", "Principal": {"AWS": accounts[0] if len(accounts) == 1 else accounts},
            "Action": actions[0] if len(actions) == 1 else actions, "Resource": topic.arn})
        topic.attrs["Policy"] = json.dumps(policy, separators=(",", ":"))
        return {}

    def op_RemovePermission(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        policy = json.loads(topic.attrs["Policy"])
        kept = [s for s in policy.get("Statement", []) if s.get("Sid") != p["Label"]]
        if len(kept) == len(policy.get("Statement", [])):
            raise invalid("Statement does not exist")
        policy["Statement"] = kept
        topic.attrs["Policy"] = json.dumps(policy, separators=(",", ":"))
        return {}

    # -- subscriptions
    def op_Subscribe(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        protocol = p["Protocol"].lower()
        if protocol not in PROTOCOLS:
            raise invalid(f"Amazon SNS does not support this protocol string: {p['Protocol']}")
        if protocol in NOT_SIMULATED_PROTOCOLS:
            raise NotSimulated(f"the {protocol} protocol is not simulated (see docs/limits.md)")
        endpoint = p.get("Endpoint") or ""
        self._check_endpoint(protocol, endpoint, topic)
        attrs = dict(p.get("Attributes") or {})
        values = {}
        for key, value in attrs.items():
            if key not in SUBSCRIPTION_SETTABLE:
                raise invalid("Attributes Reason: Unknown attribute " + key)
        scope = attrs.get("FilterPolicyScope", "MessageAttributes")
        for key, value in sorted(attrs.items(), key=lambda kv: kv[0] != "FilterPolicyScope"):
            values[key] = self._subscription_value(key, str(value), protocol, scope)
        for arn in topic.subscriptions:                # the same endpoint again: the same subscription
            sub = self.subscriptions[arn]
            if sub.protocol == protocol and sub.endpoint == endpoint:
                if any(sub.attrs.get(k) != v for k, v in values.items()):
                    raise invalid("Attributes Reason: Subscription already exists with different attributes")
                if sub.pending:
                    self.confirm(sub, topic)
                    return {"SubscriptionArn": sub.arn if p.get("ReturnSubscriptionArn") else PENDING}
                return {"SubscriptionArn": sub.arn}
        arn = f"{topic.arn}:{uuid.uuid4()}"
        base = {"Owner": ACCOUNT, "RawMessageDelivery": "false", "TopicArn": topic.arn, "Endpoint": endpoint,
                "Protocol": protocol, "SubscriptionArn": arn}
        if protocol in ("http", "https"):
            base["EffectiveDeliveryPolicy"] = json.dumps(
                json.loads(topic.attrs["EffectiveDeliveryPolicy"])["http"], separators=(",", ":"))
        base.update(values)
        pending = protocol in CONFIRM_NEEDED
        sub = Subscription(arn, topic.arn, protocol, endpoint, base, pending, secrets.token_hex(64),
                           authenticated=not pending)
        sub.policy = filters.parse(base["FilterPolicy"], scope) if base.get("FilterPolicy") else {}
        self.subscriptions[arn] = sub
        topic.subscriptions.append(arn)
        if pending:
            self.confirm(sub, topic)
            return {"SubscriptionArn": arn if p.get("ReturnSubscriptionArn") else PENDING}
        return {"SubscriptionArn": arn}

    def _check_endpoint(self, protocol: str, endpoint: str, topic: Topic):
        if not endpoint:
            raise invalid("Endpoint")
        if protocol == "sqs":
            m = SQS_ARN.fullmatch(endpoint)
            if not m:
                raise invalid("SQS endpoint ARN")
            if m.group(3).endswith(".fifo") and not topic.fifo:
                raise invalid("Invalid parameter: Endpoint Reason: FIFO SQS Queues can not be subscribed to "
                              "standard SNS topics")
        elif topic.fifo:
            raise invalid(f"Invalid protocol type: {protocol}")
        elif protocol == "lambda" and not LAMBDA_ARN.fullmatch(endpoint):
            raise invalid("Lambda endpoint ARN")
        elif protocol in ("http", "https") and not endpoint.lower().startswith(protocol + "://"):
            raise invalid("Endpoint Reason: Endpoint must match the specified protocol")
        elif protocol in ("email", "email-json") and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", endpoint):
            raise invalid("Email address")
        elif protocol == "sms" and not re.fullmatch(r"\+?[0-9]{7,15}", endpoint.replace("-", "")):
            raise invalid("SMS endpoint")

    def _subscription_value(self, key: str, value: str, protocol: str, scope: str) -> str:
        if key == "RawMessageDelivery":
            if value.lower() not in ("true", "false"):
                raise invalid("Attributes Reason: RawMessageDelivery: Invalid value [" + value + "]. Must be true "
                              "or false.")
            if protocol not in RAW_PROTOCOLS:
                raise invalid(f"Delivery protocol [{protocol}] does not support raw message delivery.")
            return value.lower()
        if key == "FilterPolicyScope":
            if value not in ("MessageAttributes", "MessageBody"):
                raise invalid(f"Attributes Reason: FilterPolicyScope: Invalid value [{value}]. Please use either "
                              "MessageBody or MessageAttributes")
            return value
        if key == "FilterPolicy":
            if value:
                try:
                    filters.parse(value, scope)
                except filters.FilterPolicyError as e:
                    raise invalid(f"FilterPolicy: {e}") from None
            return value
        if key == "RedrivePolicy":
            if value:
                try:
                    doc = json.loads(value)
                except ValueError:
                    raise invalid("RedrivePolicy: failed to parse JSON") from None
                target = doc.get("deadLetterTargetArn") if isinstance(doc, dict) else None
                if not target or not SQS_ARN.fullmatch(str(target)):
                    raise invalid("RedrivePolicy: deadLetterTargetArn is an invalid arn")
            return value
        if key == "DeliveryPolicy":
            if protocol not in ("http", "https"):
                raise invalid(f"DeliveryPolicy: Delivery protocol [{protocol}] does not support delivery policies")
            try:
                json.loads(value)
            except ValueError:
                raise invalid("DeliveryPolicy: failed to parse JSON") from None
            return value
        if key == "SubscriptionRoleArn":
            raise invalid("Attributes Reason: SubscriptionRoleArn is only valid for the firehose protocol")
        raise NotSimulated(f"subscription attribute {key} is not simulated (see docs/limits.md)")

    def op_ConfirmSubscription(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        for arn in topic.subscriptions:
            sub = self.subscriptions[arn]
            if sub.token == p["Token"]:
                if sub.pending:
                    sub.pending = False
                    sub.authenticated = str(p.get("AuthenticateOnUnsubscribe", "false")).lower() == "true"
                    sub.attrs["ConfirmationWasAuthenticated"] = "true" if sub.authenticated else "false"
                return {"SubscriptionArn": sub.arn}
        raise invalid("Token")

    def op_Unsubscribe(self, p: dict) -> dict:
        sub = self._subscription(p["SubscriptionArn"])
        topic = self.topics.get(sub.topic_arn)
        del self.subscriptions[sub.arn]
        if topic is not None:
            topic.subscriptions.remove(sub.arn)
            topic.deleted += 1
            self.unsubscribed(sub, topic)
        return {}

    def op_GetSubscriptionAttributes(self, p: dict) -> dict:
        sub = self._subscription(p["SubscriptionArn"])
        out = dict(sub.attrs)
        out["PendingConfirmation"] = "true" if sub.pending else "false"
        out["ConfirmationWasAuthenticated"] = "true" if sub.authenticated else "false"
        if out.get("FilterPolicy") and "FilterPolicyScope" not in out:
            out["FilterPolicyScope"] = "MessageAttributes"
        return {"Attributes": out}

    def op_SetSubscriptionAttributes(self, p: dict) -> dict:
        sub = self._subscription(p["SubscriptionArn"])
        key, value = p["AttributeName"], p.get("AttributeValue", "")
        if key not in SUBSCRIPTION_SETTABLE:
            raise invalid("AttributeName")
        scope = value if key == "FilterPolicyScope" else sub.attrs.get("FilterPolicyScope", "MessageAttributes")
        value = self._subscription_value(key, value, sub.protocol, scope)
        if key == "FilterPolicyScope" and sub.attrs.get("FilterPolicy"):
            try:                                       # the policy must also hold in the new scope
                filters.parse(sub.attrs["FilterPolicy"], value)
            except filters.FilterPolicyError as e:
                raise invalid(f"FilterPolicy: {e}") from None
        if value == "" and key in ("FilterPolicy", "RedrivePolicy", "DeliveryPolicy"):
            sub.attrs.pop(key, None)
        else:
            sub.attrs[key] = value
        policy = sub.attrs.get("FilterPolicy")
        sub.policy = filters.parse(policy, sub.attrs.get("FilterPolicyScope", "MessageAttributes")) if policy else {}
        return {}

    def _subscription_row(self, sub: Subscription) -> dict:
        return {"SubscriptionArn": sub.shown_arn, "Owner": ACCOUNT, "Protocol": sub.protocol,
                "Endpoint": sub.endpoint, "TopicArn": sub.topic_arn}

    def op_ListSubscriptions(self, p: dict) -> dict:
        subs = [s for s in self.subscriptions.values() if s.topic_arn.split(":")[3] == self.region]
        return self._page(subs, p.get("NextToken"), self._subscription_row, "Subscriptions")

    def op_ListSubscriptionsByTopic(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        subs = [self.subscriptions[a] for a in topic.subscriptions]
        return self._page(subs, p.get("NextToken"), self._subscription_row, "Subscriptions")

    # -- publishing
    def op_Publish(self, p: dict) -> dict:
        if p.get("PhoneNumber"):
            raise NotSimulated("Publish to a phone number (SMS) is not simulated (see docs/limits.md)")
        arn = p.get("TopicArn") or p.get("TargetArn")
        if not arn:
            raise invalid("TopicArn or TargetArn Reason: no value for required parameter")
        if ":endpoint/" in str(arn):
            raise NotSimulated("Publish to a platform endpoint is not simulated (see docs/limits.md)")
        topic = self._topic(arn, "TopicArn" if p.get("TopicArn") else "TargetArn")
        published = self._accept(topic, p)
        out = {"MessageId": published.message_id}
        if topic.fifo:
            out["SequenceNumber"] = published.sequence
        return out

    def _accept(self, topic: Topic, p: dict) -> Published:
        """Validate one message, deduplicate (FIFO) and deliver; returns what the topic kept."""
        message = p.get("Message")
        if message is None or message == "":
            raise invalid("Empty message")
        subject = p.get("Subject")
        if subject is not None and not SUBJECT.fullmatch(subject):
            raise invalid("Subject")
        attributes = dict(p.get("MessageAttributes") or {})
        check_attributes(attributes)
        size = len(message.encode()) + attributes_size(attributes) + len((subject or "").encode())
        if size > MAX_MESSAGE_BYTES:
            raise invalid("Message too long")
        structure = p.get("MessageStructure")
        if structure is not None:
            if structure != "json":
                raise invalid("MessageStructure")
            try:
                doc = json.loads(message)
            except ValueError:
                raise invalid("Message Structure - JSON message body failed to parse") from None
            if not isinstance(doc, dict) or not isinstance(doc.get("default"), str):
                raise invalid("Message Structure - No default entry in JSON message body")
            if any(not isinstance(v, str) for v in doc.values()):
                raise invalid("Message Structure - JSON message body failed to parse")
        group, dedup = p.get("MessageGroupId"), p.get("MessageDeduplicationId")
        if topic.fifo:
            if not group:
                raise invalid("The MessageGroupId parameter is required for FIFO topics")
            if not dedup:
                if topic.attrs.get("ContentBasedDeduplication") != "true":
                    raise invalid("The topic should either have ContentBasedDeduplication enabled or "
                                  "MessageDeduplicationId provided explicitly")
                dedup = hashlib.sha256(message.encode()).hexdigest()
            for value, name in ((group, "MessageGroupId"), (dedup, "MessageDeduplicationId")):
                if len(value) > 128 or not re.fullmatch(r"[!-~]+", value):
                    raise invalid(f"{name} Reason: {name} can only include alphanumeric and punctuation "
                                  "characters. 1 to 128 in length.")
        elif dedup is not None:
            raise invalid("MessageDeduplicationId Reason: The request includes MessageDeduplicationId parameter "
                          "that is not valid for this topic type")
        now = self.clock.now()
        if topic.fifo:
            topic.dedup = {k: v for k, v in topic.dedup.items() if v[2] > now}
            seen = topic.dedup.get(dedup)
            if seen is not None:                       # a duplicate inside the interval: accepted, not delivered
                return Published(seen[0], message, subject, attributes, structure, group, dedup, seen[1], now)
        sequence = None
        if topic.fifo:
            topic.sequence += 1000 + secrets.randbelow(1000)
            sequence = str(topic.sequence)
        published = Published(str(uuid.uuid4()), message, subject, attributes, structure, group, dedup, sequence, now)
        if topic.fifo:
            topic.dedup[dedup] = (published.message_id, sequence, now + DEDUP_WINDOW)
        topic.published.append(published)
        for arn in list(topic.subscriptions):
            sub = self.subscriptions[arn]
            if sub.pending:
                continue
            scope = sub.attrs.get("FilterPolicyScope", "MessageAttributes")
            if filters.matches(sub.policy, scope, attributes, message):
                self.deliver(sub, topic, published)
        return published

    def op_PublishBatch(self, p: dict) -> dict:
        topic = self._topic(p["TopicArn"])
        entries = p.get("PublishBatchRequestEntries") or []
        if not entries:
            raise SnsError("EmptyBatchRequest", "The batch request doesn't contain any entries.")
        if len(entries) > MAX_BATCH:
            raise SnsError("TooManyEntriesInBatchRequest", "The batch request contains more entries than permissible.")
        ids = [e["Id"] for e in entries]
        if len(set(ids)) != len(ids):
            raise SnsError("BatchEntryIdsNotDistinct", "Two or more batch entries in the request have the same Id.")
        if any(not ENTRY_ID.fullmatch(i) for i in ids):
            raise SnsError("InvalidBatchEntryId",
                           "The Id of a batch entry in a batch request doesn't abide by the specification.")
        total = sum(len(str(e.get("Message", "")).encode()) + attributes_size(e.get("MessageAttributes") or {})
                    for e in entries)
        if total > MAX_MESSAGE_BYTES:
            raise SnsError("BatchRequestTooLong", "The length of all the messages put together is more than the limit.")
        ok, failed = [], []
        for e in entries:
            try:
                published = self._accept(topic, e)
            except SnsError as err:
                failed.append({"Id": e["Id"], "Code": err.code, "Message": err.message, "SenderFault": True})
                continue
            row = {"Id": e["Id"], "MessageId": published.message_id}
            if topic.fifo:
                row["SequenceNumber"] = published.sequence
            ok.append(row)
        return {"Successful": ok, "Failed": failed}
