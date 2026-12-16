# Filter policies

A subscription with a `FilterPolicy` gets only the messages the policy matches. The rules here follow the "Amazon SNS
message filtering" chapter of the SNS developer guide. `sns_simulator.filter_matches(policy, scope, attributes, body)`
runs the matcher on its own; the examples below use it through `check`:

```python
import json

from sns_simulator import filter_matches
from sns_simulator.filters import parse


def check(policy, attributes=None, body="", scope="MessageAttributes"):
    return filter_matches(parse(json.dumps(policy), scope), scope, attributes or {}, body)


def number(n):
    return {"DataType": "Number", "StringValue": str(n)}


def string(s):
    return {"DataType": "String", "StringValue": s}
```

## The two scopes

`FilterPolicyScope` "MessageAttributes" (the default) matches the message attributes, and only flat keys are allowed.
"MessageBody" matches the JSON body, and keys may be nested; a body that is not a JSON object matches nothing.

```python
assert check({"kind": ["paid"]}, {"kind": string("paid")})
assert check({"order": {"total": [{"numeric": [">", 100]}]}}, body='{"order": {"total": 250}}', scope="MessageBody")
assert not check({"order": {"total": [{"numeric": [">", 100]}]}}, body="not json", scope="MessageBody")
```

Keys are ANDed; the values listed for one key are ORed; `$or` joins alternative policies:

```python
policy = {"kind": ["paid", "trial"], "$or": [{"total": [{"numeric": [">=", 100]}]}, {"vip": ["yes"]}]}
assert check(policy, {"kind": string("trial"), "vip": string("yes")})
assert not check(policy, {"kind": string("paid"), "total": number(5)})
```

## Operators

| Operator | Example | Matches |
|---|---|---|
| exact string | `["paid"]` | a String attribute (or body string) equal to it |
| exact number | `[10]` | a Number attribute (or body number) numerically equal |
| `prefix` / `suffix` | `[{"prefix": "eu-"}]` | strings that start / end with it |
| `equals-ignore-case` | `[{"equals-ignore-case": "PAID"}]` | strings equal without regard to case |
| `anything-but` | `[{"anything-but": ["free", 0]}]`, `{"anything-but": {"prefix": "test-"}}` | present values that are none of these |
| `numeric` | `[{"numeric": [">", 0, "<=", 150]}]` | numbers in the range (`=`, `<`, `<=`, `>`, `>=`) |
| `exists` | `[{"exists": false}]` | the key is absent (`true`: present) |
| `cidr` | `[{"cidr": "10.0.0.0/24"}]` | strings that are an IP address in the network |
| `null`, `true`, `false` | `[null]` | those JSON values (body scope) |

```python
assert check({"region": [{"prefix": "eu-"}]}, {"region": string("eu-west-1")})
assert check({"total": [{"numeric": [">", 0, "<=", 150]}]}, {"total": number(150)})
assert not check({"total": [10]}, {"total": string("10")})            # a String attribute is not a number
assert check({"coupon": [{"exists": False}]}, {})
assert not check({"kind": [{"anything-but": "free"}]}, {})             # anything-but needs the key
assert check({"ip": [{"cidr": "10.0.0.0/24"}]}, {"ip": string("10.0.0.7")})
```

Attribute types: a `Number` attribute matches numbers and `numeric`; a `String.Array` attribute matches when one of
its elements does; a `Binary` attribute is seen only by `exists`.

```python
tags = {"tags": {"DataType": "String.Array", "StringValue": '["red", "blue"]'}}
assert check({"tags": ["blue"]}, tags)
```

## Limits and errors

A policy SNS would refuse is refused when it is set, with `InvalidParameterException` and the message
`Invalid parameter: FilterPolicy: <reason>`:

| Rule | Reason |
|---|---|
| at most 5 keys (attribute names, or body leaf paths) | `Filter policy can not have more than 5 keys` |
| at most 150 combinations (the product of the value counts, summed over `$or` branches) | `Filter policy is too complex` |
| at most 256 KB | `Filter policy is too large` |
| numbers between -1e9 and 1e9 | `Value ... is out of the range -1.0E9 to 1.0E9` |
| nested keys only in the body scope | `Filter policy scope MessageAttributes does not support nested filter policy` |
| values are arrays, operators known | `Match value of key ... must be an array`, `Unrecognized match type ...` |

```python
import pytest
from sns_simulator import FilterPolicyError

with pytest.raises(FilterPolicyError, match="more than 5 keys"):
    parse(json.dumps({k: ["x"] for k in "abcdef"}))
```

The exact wording of these reasons has not been checked against real SNS ([limits](limits.md)).
