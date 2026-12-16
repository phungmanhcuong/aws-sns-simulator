# FAQ

**Does it work with aioboto3 / aiobotocore?** No. Async clients do not go through the hook the simulator uses
(as with the sibling simulators); their calls go to AWS.

**Is it thread-safe?** Calls are answered one at a time (a lock), so clients in several threads can publish at once.
Deliveries happen inside the `Publish` call, on the caller's thread.

**Does time pass?** The clock is wall-clock time plus what you add with `sim.clock.advance()`. It only matters for
FIFO deduplication. HTTP retries do not wait, and the retry delays botocore computes for `fail_next` are not slept.

**Can my code verify the signatures?** No. `Signature` and `SigningCertURL` are placeholders.

**Do messages arrive late, twice or out of order?** Not here. Real SNS delivers standard topics at least once and
without order. The simulator delivers each message once, at once, in subscription order. Write consumers that are
idempotent anyway.

**Is it accurate?** It follows the documentation, not yet recordings of real SNS. See [limits](limits.md).

**pytest-xdist?** Each worker is a process with its own simulator; fixtures are per test.
