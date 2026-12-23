# Contributing

Thanks for helping. The most useful report is a call that real Amazon SNS answers differently from the simulator:
the call, what SNS returned, and what the simulator returned.

## Set up

```bash
git clone https://github.com/phungmanhcuong/aws-sns-simulator && cd aws-sns-simulator
python -m venv .venv && . .venv/bin/activate
pip install -e ".[test]" ruff
```

The test extra installs aws-sqs-simulator and aws-lambda-simulator, which the delivery tests use as targets.

## Check your change

```bash
ruff check .
pytest              # no AWS account needed
```

CI runs the same on Python 3.10, 3.13 and 3.14.

## Rules for changes

- **Say where a behaviour comes from.** A new response, error message or limit cites the SNS API reference or
  developer guide in the test that checks it, or, better, a recording of real SNS.
- **Outside the scope, refuse.** An unsupported operation, protocol or attribute raises `NotSimulated`; it never
  returns a guess.
- **Tests are stories.** Each test tells what a user can rely on, with mockkit's `story` fixture: a one-line docstring, then
  Given, When and Then. After a change write the document again: `pytest --mockkit-stories=docs/stories.md`.
- **Every branch is tested.** The suite covers every line of the package; keep it that way.
- **Docs run.** Every Python block in the guides runs in `tests/test_docs.py`, and the reference lists exactly the
  operations the engine has.

## Docs

`tests/test_docs.py` fails when a link is broken, the README example no longer prints what the README shows, a
Python block in a guide fails, or the reference and the engine list different operations.
