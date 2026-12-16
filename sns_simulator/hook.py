"""Answer boto3 SNS calls from the in-memory engine.

botocore emits `before-call` after it has validated and serialized a request; a handler that returns
(http response, parsed response) is used instead of sending the request. Everything else in botocore still runs:
parameter validation, the resource layer, modeled exceptions.
"""
from __future__ import annotations

import functools
import threading
import uuid
import weakref
from dataclasses import dataclass
from typing import Callable, Optional

import botocore.awsrequest
import botocore.client

from .delivery import Delivery, Router
from .engine import Clock, Engine, Published, SnsError

_ID = "aws-sns-simulator"


@dataclass
class SubscriptionView:
    arn: str
    protocol: str
    endpoint: str
    pending: bool
    attributes: dict
    token: str


@dataclass
class TopicView:
    """A read-only view of a topic: its attributes, subscriptions, and every message it accepted, in order."""
    arn: str
    fifo: bool
    attributes: dict
    tags: dict
    subscriptions: list
    published: list

    @property
    def messages(self) -> list:
        return [p.message for p in self.published]


class Simulator:
    """In-memory SNS for every boto3 / botocore SNS client in the process.

        with Simulator() as sim:
            boto3.client("sns").create_topic(Name="orders")

    sqs, lambda_, http: where deliveries go (see docs/delivery.md). Without them every delivery is kept in
    `sim.deliveries` and nothing leaves the process.
    """

    def __init__(self, sqs=None, lambda_=None, http: Optional[Callable] = None, clock: Optional[Clock] = None):
        self.clock = clock or getattr(sqs, "clock", None) or Clock()
        self._targets = (sqs, lambda_, http)
        self.calls: list = []
        self._failures: list = []
        self._lock = threading.RLock()
        self._clients: list = []
        self._original = None
        self._build()

    def _build(self):
        self.router = Router(*self._targets, clock=self.clock)
        self.engine = Engine(clock=self.clock, deliver=self.router.deliver, confirm=self.router.confirm,
                             unsubscribed=self.router.unsubscribed)

    # -- life cycle
    def start(self) -> "Simulator":
        if self._original is not None:
            return self
        original = botocore.client.BaseClient._make_api_call
        sim = self

        def make_api_call(client, operation_name, api_params):
            if client.meta.service_model.service_name == "sns":
                sim._attach(client)
            return original(client, operation_name, api_params)

        self._original = original
        botocore.client.BaseClient._make_api_call = make_api_call
        return self

    def stop(self):
        if self._original is None:
            return
        botocore.client.BaseClient._make_api_call = self._original
        self._original = None
        for ref in self._clients:
            client = ref()
            if client is not None:
                client.meta.events.unregister("before-parameter-build.sns", unique_id=_ID + "-params")
                client.meta.events.unregister("before-call.sns", unique_id=_ID + "-call")
                client.__dict__.pop("_sns_simulator", None)
        self._clients = []

    __enter__ = start

    def __exit__(self, *exc):
        self.stop()

    # -- for tests
    @property
    def deliveries(self) -> list:
        """Every payload sent so far, in order: notifications, subscription and unsubscribe confirmations."""
        return self.router.log

    def delivered(self, endpoint: Optional[str] = None, protocol: Optional[str] = None,
                  kind: str = "Notification") -> list:
        """The deliveries of one kind, optionally to one endpoint or protocol."""
        return [d for d in self.router.log if d.kind == kind and (endpoint is None or d.endpoint == endpoint)
                and (protocol is None or d.protocol == protocol)]

    def confirm_pending(self) -> list:
        """Confirm every pending subscription (as if each endpoint had visited its SubscribeURL); returns their
        ARNs."""
        done = []
        for sub in self.engine.subscriptions.values():
            if sub.pending:
                sub.pending = False
                sub.attrs["ConfirmationWasAuthenticated"] = "false"
                done.append(sub.arn)
        return done

    def fail_next(self, operation: str = "*", code: str = "Throttled", message: str = "Rate exceeded",
                  status: int = 429, times: int = 1):
        """Make the next call (of this operation, or any with "*") fail with this error, to test retries and error
        paths. The call does not reach the engine."""
        self._failures += [(operation, SnsError(code, message, status))] * times

    def reset(self):
        """Drop every topic, subscription, delivery and recorded call; the clock and the targets stay."""
        self._build()
        self.calls.clear()
        self._failures.clear()

    def inspect(self, name: str, region: Optional[str] = None) -> TopicView:
        """A read-only view of a topic by name (or ARN)."""
        topic = self.engine.topics.get(name) or self.engine.topic_by_name(name, region)
        subs = [self.engine.subscriptions[a] for a in topic.subscriptions]
        return TopicView(topic.arn, topic.fifo, dict(topic.attrs), dict(topic.tags),
                         [SubscriptionView(s.arn, s.protocol, s.endpoint, s.pending, dict(s.attrs), s.token)
                          for s in subs], list(topic.published))

    def _attach(self, client):
        if client.__dict__.get("_sns_simulator") is self:
            return
        client.__dict__["_sns_simulator"] = self
        client.meta.events.register_last("before-parameter-build.sns", self._keep_params, unique_id=_ID + "-params")
        client.meta.events.register_first("before-call.sns", functools.partial(self._answer, client),
                                          unique_id=_ID + "-call")
        self._clients.append(weakref.ref(client))

    # -- handlers
    @staticmethod
    def _keep_params(params, context, **kwargs):
        context["sns_simulator_params"] = params

    def _answer(self, client, model, params, context, **kwargs):
        """Answer one call. A failed answer goes through the client's own retry decision (botocore's needs-retry
        handler, legacy, standard or adaptive mode), so a retried call is answered again, as on the wire; the delay
        botocore would sleep is not slept."""
        attempts = 1
        while True:
            with self._lock:
                http, parsed = self._answer_locked(model, params, context)
            if http.status_code < 300:
                break
            parsed["ResponseMetadata"]["RetryAttempts"] = attempts - 1
            _, delay = client.meta.events.emit_until_response(
                f"needs-retry.sns.{model.name}", response=(http, parsed), endpoint=None, operation=model,
                attempts=attempts, caught_exception=None, request_dict=params)
            if delay is None:
                if attempts > 1:
                    parsed["ResponseMetadata"]["MaxAttemptsReached"] = True
                break
            attempts += 1
        parsed["ResponseMetadata"]["RetryAttempts"] = attempts - 1
        return http, parsed

    def _answer_locked(self, model, params, context):
        api = dict(context.get("sns_simulator_params") or {})
        self.calls.append((model.name, api))
        request_id = str(uuid.uuid4())
        status = 200
        try:
            failure = next((f for f in self._failures if f[0] in ("*", model.name)), None)
            if failure is not None:
                self._failures.remove(failure)
                raise failure[1]
            parsed = self.engine.call(model.name, api, {"region": context.get("client_region") or "us-east-1"})
        except SnsError as e:
            status, parsed = e.status, {"Error": {"Message": e.message, "Code": e.code, "Type": "Sender"}}
        parsed["ResponseMetadata"] = {"RequestId": request_id, "HTTPStatusCode": status, "HTTPHeaders": {},
                                      "RetryAttempts": 0}
        http = botocore.awsrequest.AWSResponse(params.get("url", ""), status, {"x-amzn-requestid": request_id}, None)
        return http, parsed

__all__ = ["Simulator", "TopicView", "SubscriptionView", "Delivery", "Published"]
