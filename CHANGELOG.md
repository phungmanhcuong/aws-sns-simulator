# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-23

### Added
- Topics: `CreateTopic` (standard and FIFO, idempotent, attribute and tag conflicts), `DeleteTopic`,
  `GetTopicAttributes`, `SetTopicAttributes`, `ListTopics` (pages of 100), tags, `AddPermission`,
  `RemovePermission`.
- Subscriptions: `Subscribe` for sqs, lambda, http, https, email, email-json and sms with endpoint checks,
  `ConfirmSubscription`, `Unsubscribe`, subscription attributes (`RawMessageDelivery`, `FilterPolicy`,
  `FilterPolicyScope`, `RedrivePolicy`, `DeliveryPolicy`), both list operations.
- Publishing: `Publish` and `PublishBatch` with SNS's message, subject, attribute and size rules,
  `MessageStructure` "json", FIFO groups, deduplication (by id or content, five minutes of the clock) and sequence
  numbers.
- Filter policies in both scopes: exact values, `prefix`, `suffix`, `equals-ignore-case`, `anything-but`, `numeric`,
  `exists`, `cidr`, `$or`; key and combination limits.
- Delivery to aws-sqs-simulator (or any SQS client), aws-lambda-simulator (or any Lambda client, or Python
  functions) and an HTTP callable; notification documents, Lambda events, raw delivery, HTTP headers, subscription
  and unsubscribe confirmations, HTTP retries per delivery policy, dead-letter queues.
- `Simulator.deliveries`, `delivered()`, `confirm_pending()`, `inspect()`, `fail_next()` (through botocore's own
  retry decision), `reset()`; pytest fixtures `sns_simulator` and `sns_client`.
- `DataProtectionPolicy` of `CreateTopic` raises `NotSimulated`; it was accepted without effect. No other input of the
  simulated operations goes unread, and 5,290 requests altered at random end in an answer, never in a Python error.
- Tests written as stories (Given / When / Then), collected in [docs/stories.md](docs/stories.md).
- Docs to the standard of the sibling simulators; every Python block in the guides runs in the tests.

### Not yet
- No recordings of real Amazon SNS: behaviour follows the documentation and botocore's model
  ([limits](docs/limits.md)).

[0.1.0]: https://github.com/phungmanhcuong/aws-sns-simulator/releases/tag/v0.1.0
