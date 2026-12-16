"""Filter policies: validation and matching, one operator at a time, then through a subscription."""
import json

import pytest
from conftest import attrs

from sns_simulator import filter_matches
from sns_simulator.filters import FilterPolicyError, parse


def match_attrs(policy: dict, **values) -> bool:
    return filter_matches(parse(json.dumps(policy)), "MessageAttributes", attrs(**values), "")


def match_body(policy: dict, body) -> bool:
    return filter_matches(parse(json.dumps(policy), "MessageBody"), "MessageBody", {},
                          body if isinstance(body, str) else json.dumps(body))


@pytest.mark.parametrize("policy, values, expected", [
    ({"kind": ["paid"]}, {"kind": "paid"}, True),
    ({"kind": ["paid"]}, {"kind": "free"}, False),
    ({"kind": ["paid"]}, {}, False),
    ({"kind": ["paid", "free"]}, {"kind": "free"}, True),
    ({"kind": ["paid"], "region": ["eu"]}, {"kind": "paid"}, False),
    ({"kind": ["paid"], "region": ["eu"]}, {"kind": "paid", "region": "eu"}, True),
    ({"price": [10]}, {"price": 10.0}, True),
    ({"price": [10]}, {"price": "10"}, False),                # a String attribute is not a number
    ({"kind": ["10"]}, {"kind": 10}, False),
    ({"kind": [{"prefix": "pa"}]}, {"kind": "paid"}, True),
    ({"kind": [{"suffix": "id"}]}, {"kind": "paid"}, True),
    ({"kind": [{"suffix": "id"}]}, {"kind": "free"}, False),
    ({"kind": [{"equals-ignore-case": "PAID"}]}, {"kind": "Paid"}, True),
    ({"kind": [{"anything-but": ["paid", "free"]}]}, {"kind": "trial"}, True),
    ({"kind": [{"anything-but": ["paid", "free"]}]}, {"kind": "paid"}, False),
    ({"kind": [{"anything-but": "paid"}]}, {}, False),           # anything-but needs the attribute
    ({"kind": [{"anything-but": {"prefix": "pa"}}]}, {"kind": "paid"}, False),
    ({"kind": [{"anything-but": {"suffix": "ee"}}]}, {"kind": "paid"}, True),
    ({"kind": [{"anything-but": {"suffix": "ee"}}]}, {"kind": 3}, False),
    ({"kind": [{"prefix": "1"}]}, {"kind": 1}, False),              # prefix and suffix look at strings only
    ({"kind": [{"anything-but": ["x"]}]}, {"kind": b"x"}, False),
    ({"kind": [{"anything-but": ["x"]}]}, {"kind": [True]}, False),
    ({"price": [{"anything-but": [100]}]}, {"price": 5}, True),
    ({"price": [{"anything-but": [100]}]}, {"price": 100}, False),
    ({"price": [{"numeric": [">", 0, "<=", 150]}]}, {"price": 150}, True),
    ({"price": [{"numeric": [">", 0, "<=", 150]}]}, {"price": 151}, False),
    ({"price": [{"numeric": ["=", 7.5]}]}, {"price": 7.5}, True),
    ({"price": [{"numeric": [">=", 10]}]}, {"price": 9}, False),
    ({"price": [{"numeric": ["<", 10]}]}, {"price": "5"}, False),
    ({"coupon": [{"exists": True}]}, {"coupon": "x"}, True),
    ({"coupon": [{"exists": True}]}, {}, False),
    ({"coupon": [{"exists": False}]}, {}, True),
    ({"coupon": [{"exists": False}]}, {"coupon": "x"}, False),
    ({"coupon": [{"exists": True}]}, {"coupon": b"\x00"}, True),
    ({"coupon": ["x"]}, {"coupon": b"x"}, False),                 # Binary attributes are not compared
    ({"ip": [{"cidr": "10.0.0.0/24"}]}, {"ip": "10.0.0.7"}, True),
    ({"ip": [{"cidr": "10.0.0.0/24"}]}, {"ip": "10.0.1.7"}, False),
    ({"ip": [{"cidr": "10.0.0.0/24"}]}, {"ip": "not an ip"}, False),
    ({"tags": ["red"]}, {"tags": ["blue", "red"]}, True),
    ({"tags": ["red"]}, {"tags": ["blue"]}, False),
    ({"tags": [5]}, {"tags": [5, "x"]}, True),
    ({"tags": [True]}, {"tags": [True]}, True),
    ({"tags": [None]}, {"tags": [None]}, True),
    ({"$or": [{"kind": ["paid"]}, {"price": [{"numeric": [">", 100]}]}]}, {"price": 500}, True),
    ({"$or": [{"kind": ["paid"]}, {"price": [{"numeric": [">", 100]}]}]}, {"price": 5}, False),
    ({}, {}, True),
])
def test_attribute_matching(policy, values, expected):
    assert match_attrs(policy, **values) is expected


def test_attribute_values_that_cannot_be_read_match_nothing():
    policy = parse('{"a": [{"exists": true}], "b": [1]}')
    broken = {"a": {"DataType": "String.Array", "StringValue": "{not json"}, "b": {"DataType": "Number",
                                                                                   "StringValue": "x"}}
    assert not filter_matches(policy, "MessageAttributes", broken, "")
    odd = {"a": {"DataType": "String.Array", "StringValue": '{"x": 1}'}}
    assert filter_matches(parse('{"a": [{"exists": true}]}'), "MessageAttributes", odd, "")


@pytest.mark.parametrize("policy, body, expected", [
    ({"order": {"kind": ["paid"]}}, {"order": {"kind": "paid"}}, True),
    ({"order": {"kind": ["paid"]}}, {"order": {"kind": "free"}}, False),
    ({"order": {"kind": ["paid"]}}, {"order": "paid"}, False),
    ({"order": {"kind": ["paid"]}}, {"order": [{"kind": "free"}, {"kind": "paid"}]}, True),
    ({"items": ["a"]}, {"items": ["b", "a"]}, True),
    ({"price": [{"numeric": [">", 10]}]}, {"price": 11}, True),
    ({"price": [{"numeric": [">", 10]}]}, {"price": "11"}, False),
    ({"gift": [None]}, {"gift": None}, True),
    ({"gift": [True]}, {"gift": True}, True),
    ({"gift": [{"exists": False}]}, {"other": 1}, True),
    ({"gift": [{"exists": False}]}, {"gift": None}, False),
    ({"a": {"b": [{"exists": False}]}}, {"a": 1}, True),
    ({"kind": ["paid"]}, "not json", False),
    ({"kind": ["paid"]}, "[1, 2]", False),
])
def test_body_matching(policy, body, expected):
    assert match_body(policy, body) is expected


@pytest.mark.parametrize("text, scope, error", [
    ("{", "MessageAttributes", "failed to parse JSON"),
    ("[]", "MessageAttributes", "must be a JSON object"),
    ('{"a": "x"}', "MessageAttributes", "Match value of key a must be an array"),
    ('{"a": {"b": ["x"]}}', "MessageAttributes", "does not support nested"),
    ('{"a": []}', "MessageAttributes", "Empty arrays are not allowed"),
    ('{"a": [[1]]}', "MessageAttributes", "Match value must be String"),
    ('{"a": [{"wildcard": "x*"}]}', "MessageAttributes", "Unrecognized match type wildcard"),
    ('{"a": [{"prefix": 1}]}', "MessageAttributes", "prefix match pattern must be a string"),
    ('{"a": [{"exists": "yes"}]}', "MessageAttributes", "exists match pattern must be either true or false"),
    ('{"a": [{"cidr": "10.0.0.0/99"}]}', "MessageAttributes", "Malformed CIDR"),
    ('{"a": [{"numeric": [">"]}]}', "MessageAttributes", "Value of numeric must be an array"),
    ('{"a": [{"numeric": ["~", 1]}]}', "MessageAttributes", "Unrecognized numeric range operator"),
    ('{"a": [{"numeric": [">", "1"]}]}', "MessageAttributes", "Value of numeric must be a number"),
    ('{"a": [{"numeric": ["<", 1, ">", 0]}]}', "MessageAttributes", "Bad numeric range operator"),
    ('{"a": [{"numeric": [">", 5, "<", 1]}]}', "MessageAttributes", "Bottom must be less than top"),
    ('{"a": [2000000000]}', "MessageAttributes", "out of the range"),
    ('{"a": [{"anything-but": {"exists": true}}]}', "MessageAttributes", "Unsupported anything-but pattern"),
    ('{"a": [{"anything-but": {"prefix": 1}}]}', "MessageAttributes", "must be strings"),
    ('{"a": [{"anything-but": []}]}', "MessageAttributes", "Empty arrays are not allowed in anything-but"),
    ('{"a": [{"anything-but": [true]}]}', "MessageAttributes", "only strings and numbers"),
    ('{"$or": [{"a": ["x"]}]}', "MessageAttributes", "$or must be an array of at least two objects"),
    (json.dumps({k: ["x"] for k in "abcdef"}), "MessageAttributes", "can not have more than 5 keys"),
    (json.dumps({k: [str(i) for i in range(4)] for k in "abcd"}), "MessageAttributes", "too complex"),
    (json.dumps({"a": ["x" * 300000]}), "MessageAttributes", "too large"),
])
def test_policy_rules(text, scope, error):
    with pytest.raises(FilterPolicyError, match=error.replace("$", r"\$")):
        parse(text, scope)


def test_or_counts_keys_and_combinations_across_branches():
    parse(json.dumps({"a": ["x"], "$or": [{"b": ["1"]}, {"c": ["2"]}]}))
    assert parse("{}") == {}


def test_filtering_through_a_subscription(wired):
    from conftest import queue
    sns, sqs, sim = wired
    topic = sns.create_topic(Name="orders")["TopicArn"]
    paid_url, paid = queue(sqs, "paid")
    body_url, body = queue(sqs, "big")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=paid, Attributes={"FilterPolicy": '{"kind": ["paid"]}'})
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=body, Attributes={
        "FilterPolicyScope": "MessageBody", "FilterPolicy": '{"total": [{"numeric": [">=", 100]}]}'})
    sns.publish(TopicArn=topic, Message='{"total": 250}', MessageAttributes=attrs(kind="paid"))
    sns.publish(TopicArn=topic, Message='{"total": 5}', MessageAttributes=attrs(kind="free"))
    got = lambda url: [json.loads(m["Body"])["Message"] for m in sqs.receive_message(
        QueueUrl=url, MaxNumberOfMessages=10).get("Messages", [])]
    assert got(paid_url) == ['{"total": 250}'] and got(body_url) == ['{"total": 250}']
