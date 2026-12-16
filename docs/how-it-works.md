# How it works

## The hook

While a `Simulator` is started, botocore's `BaseClient._make_api_call` is wrapped. The first time an SNS client makes
a call, two handlers are registered on that client: one keeps the request parameters (`before-parameter-build`), and
one answers the call (`before-call`). botocore treats a response returned from `before-call` as the response from the
wire, so parameter validation, serialization, the resource layer, paginators and the modeled exceptions all still
run. `stop()` restores the original method and unregisters the handlers.

## Retries

When the engine answers with an error, the hook asks the client's own retry handler (the `needs-retry` event, in the
client's legacy, standard or adaptive mode) whether botocore would retry, and answers again if so. A client in
standard mode with 3 attempts therefore sees nothing of one `fail_next()` failure, and sees three of them as one
exception with `RetryAttempts` 2 and `MaxAttemptsReached`. The delay botocore would sleep is not slept.

## The engine

`sns_simulator/engine.py` holds topics and subscriptions per region, checks every parameter, and on `Publish` runs
each confirmed subscription's filter policy (`sns_simulator/filters.py`). For every match it calls the router.

## The router

`sns_simulator/delivery.py` builds what the protocol receives (notification document, Lambda event, raw message,
HTTP headers) and sends it to the target: an SQS client (`GetQueueUrl`, `SendMessage`), a Lambda client
(`Invoke`, `InvocationType="Event"`) or Python function, or an HTTP callable. A failed delivery goes to the
subscription's dead-letter queue. Everything is kept in `sim.deliveries`.

## Where the behaviour comes from

Shapes and error codes from botocore's model of SNS (API version 2010-03-31). Messages, limits and payload formats
from the SNS API reference and developer guide. The sibling simulators replay recordings of their real services in
their test suites; this one has no recordings yet ([limits](limits.md)).
