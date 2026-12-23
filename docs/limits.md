# Limits

## Not checked against real SNS

The sibling simulators record scenarios on the real service and replay them in their tests. This one does not yet:
every behaviour follows botocore's model of SNS and the SNS documentation. In particular these have not been compared
with real SNS:

- the wording of error messages (the error codes are botocore's);
- the order and set of attributes `GetTopicAttributes` and `GetSubscriptionAttributes` return (for example real SNS
  may add `SubscriptionPrincipal`);
- the exact layout of notification documents and Lambda events (field order, the FIFO document without signature
  fields, JSON escaping);
- which protocols FIFO topics accept, and whether standard topics pass `MessageGroupId` on to SQS;
- the limits on message attribute values and filter policies, and the reasons given when a policy is refused.

Reports of differences are welcome ([contributing](../CONTRIBUTING.md)).

## Not simulated

Any operation outside the [reference](reference.md) raises `NotSimulated`: platform applications and endpoints
(mobile push), SMS settings, sandbox and opt-outs, data protection policies (also `DataProtectionPolicy` of `CreateTopic`). So do the `application` and `firehose`
protocols, `Publish` to a phone number or a platform endpoint, and the `ReplayPolicy` subscription attribute.

## Simulated with a difference

| Topic | Difference |
|---|---|
| Delivery | at once, exactly once, in subscription order, on the caller's thread. Real SNS delivers asynchronously, at least once, without order for standard topics |
| HTTP retries | the attempts are made at once; real SNS spaces them by the delivery policy. Only `numRetries` is read |
| Lambda | invoked with `InvocationType="Event"`; for Python functions the function runs inside `Publish` |
| Email, SMS | kept in `sim.deliveries`; nothing is sent |
| Signatures | placeholders that do not verify |
| `Policy`, KMS, tracing, feedback attributes | stored and returned, not enforced |
| Identifiers | the account is `123456789012`; message ids and subscription ids are UUIDs; tokens are random |
| Throughput and quotas | none, except the 50 tags; `fail_next` simulates throttling |
| Async clients | aiobotocore / aioboto3 clients are not answered |
