# Errors

Errors are raised as botocore's modeled exceptions, so `client.exceptions.<Name>` and `ClientError` both work.

| Situation | Exception (`Code`) | Message |
|---|---|---|
| Topic not found | `NotFoundException` (`NotFound`, 404) | `Topic does not exist` |
| Subscription not found, or still pending | `NotFoundException` (`NotFound`, 404) | `Subscription does not exist` |
| Tags of a missing topic | `ResourceNotFoundException` (`ResourceNotFound`, 404) | `Resource does not exist` |
| Any invalid parameter | `InvalidParameterException` (`InvalidParameter`) | `Invalid parameter: <what>` |
| Message attribute value or type | `InvalidParameterValueException` (`ParameterValueInvalid`) | e.g. `Could not cast message attribute 'a' value to number.` |
| More than 50 tags | `TagLimitExceededException` | `Could not complete request: tag quota of per resource exceeded` |
| Batch: no entries, more than 10, same ids, bad id, over 256 KB | `EmptyBatchRequestException`, `TooManyEntriesInBatchRequestException`, `BatchEntryIdsNotDistinctException`, `InvalidBatchEntryIdException`, `BatchRequestTooLongException` | |
| Outside the scope | `sns_simulator.NotSimulated` (a `NotImplementedError`, not a botocore error) | names the operation or option |

```python
import boto3
from sns_simulator import NotSimulated, Simulator

with Simulator():
    sns = boto3.client("sns", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
    try:
        sns.publish(TopicArn="arn:aws:sns:us-east-1:123456789012:missing", Message="x")
    except sns.exceptions.NotFoundException as e:
        assert e.response["Error"]["Message"] == "Topic does not exist"
    try:
        sns.create_platform_application(Name="app", Platform="GCM", Attributes={})
    except NotSimulated as e:
        assert "CreatePlatformApplication" in str(e)
```

## Batches

An entry that breaks a message rule does not fail the call: it is listed in `Failed` with its code and message, and
the other entries are published.

```python
with Simulator():
    sns = boto3.client("sns", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
    topic = sns.create_topic(Name="orders")["TopicArn"]
    out = sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=[
        {"Id": "ok", "Message": "x"}, {"Id": "empty", "Message": ""}])
    assert [r["Id"] for r in out["Successful"]] == ["ok"]
    assert out["Failed"] == [{"Id": "empty", "Code": "InvalidParameter", "Message": "Invalid parameter: Empty message",
                              "SenderFault": True}]
```

Error codes are those of botocore's model of SNS. The messages follow the SNS documentation and have not been checked
against real SNS ([limits](limits.md)): match on the exception class or the code rather than on the full message.
