# Security

## What the simulator does with your calls

Inside `with Simulator():` SNS calls are answered in the process and nothing is sent to AWS. Deliveries go only to
the targets you pass: an SQS or Lambda client you give it sends to wherever that client points, and an HTTP callable
does whatever it does. Without targets nothing leaves the process. Other services are not touched: an SQS or S3 call
made inside the block still goes to AWS with whatever credentials are configured, unless something else (such as
aws-sqs-simulator) answers it. Use fake credentials in tests so that a call that escapes cannot reach a real
account.

After `stop()`, or outside the block, SNS calls go to AWS again.

## Signatures

Notification signatures are placeholders. Code that verifies SNS signatures must not accept them; test such code
with its verification switched off or pointed at a test certificate.

## Reporting a vulnerability

Please do not put exploit details in a public issue. Open an issue titled "Security contact" with no details, and
the maintainer will reply with a private channel. Then send the version or commit, what you observed, and how to
reproduce it.
