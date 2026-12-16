"""Subscription filter policies: validation when a policy is set, matching when a message is published.

The rules follow the Amazon SNS developer guide ("Amazon SNS message filtering"): keys are ANDed, the values of one
key are ORed, `$or` joins alternative policies, and the operators are exact strings and numbers, `prefix`, `suffix`,
`equals-ignore-case`, `anything-but`, `numeric`, `exists` and `cidr`. With the scope `MessageAttributes` a policy is
matched against the message attributes (flat keys only); with `MessageBody` against the JSON body (nested keys).
"""
from __future__ import annotations

import ipaddress
import json
from decimal import Decimal, InvalidOperation

MAX_KEYS = 5                 # attribute names (or body leaf keys) in one policy
MAX_COMBINATIONS = 150       # product of the value counts, summed over the $or branches
MAX_POLICY_BYTES = 256 * 1024
NUMERIC_LIMIT = Decimal("1000000000")      # numeric matching covers -1e9 .. 1e9
OPERATORS = ("prefix", "suffix", "equals-ignore-case", "anything-but", "numeric", "exists", "cidr")
NUMERIC_OPS = ("=", "<", "<=", ">", ">=")


class FilterPolicyError(ValueError):
    """A filter policy SNS refuses. The message is what follows "Invalid parameter: FilterPolicy: "."""


# --------------------------------------------------------------------------------------------- validation
def parse(text: str, scope: str = "MessageAttributes") -> dict:
    """The policy as data, after the checks SNS makes when it is set. Raises FilterPolicyError."""
    if len(text.encode()) > MAX_POLICY_BYTES:
        raise FilterPolicyError("Filter policy is too large")
    try:
        policy = json.loads(text)
    except ValueError:
        raise FilterPolicyError("failed to parse JSON") from None
    if not isinstance(policy, dict):
        raise FilterPolicyError("Filter policy must be a JSON object")
    if not policy:
        return policy                     # an empty policy matches every message
    branches = _branches(policy)
    keys = set()
    combinations = 0
    for branch in branches:
        leaves = list(_leaves(branch, scope, ()))
        keys |= {path for path, _ in leaves}
        product = 1
        for path, values in leaves:
            _check_values(path, values)
            product *= len(values)
        combinations += product
    if len(keys) > MAX_KEYS:
        raise FilterPolicyError(f"Filter policy can not have more than {MAX_KEYS} keys")
    if combinations > MAX_COMBINATIONS:
        raise FilterPolicyError("Filter policy is too complex")
    return policy


def _branches(policy: dict) -> list:
    """The $or-free policies a policy stands for."""
    out = [{}]
    for key, value in policy.items():
        if key == "$or":
            if not isinstance(value, list) or len(value) < 2 or not all(isinstance(v, dict) for v in value):
                raise FilterPolicyError("$or must be an array of at least two objects")
            out = [{**a, **b} for a in out for v in value for b in _branches(v)]
        else:
            out = [{**a, key: value} for a in out]
    return out


def _leaves(policy: dict, scope: str, prefix: tuple):
    for key, value in policy.items():
        if isinstance(value, dict):
            if scope != "MessageBody":
                raise FilterPolicyError("Filter policy scope MessageAttributes does not support nested filter policy")
            yield from _leaves(value, scope, prefix + (key,))
        elif isinstance(value, list):
            yield prefix + (key,), value
        else:
            raise FilterPolicyError(f"Match value of key {key} must be an array")


def _number(value) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise FilterPolicyError("Value of numeric must be a number")
    n = Decimal(str(value))
    if abs(n) > NUMERIC_LIMIT:
        raise FilterPolicyError(f"Value {value} is out of the range -1.0E9 to 1.0E9")
    return n


def _check_values(path: tuple, values: list):
    if not values:
        raise FilterPolicyError(f"Empty arrays are not allowed (key {'.'.join(path)})")
    for v in values:
        if v is None or isinstance(v, (str, bool, int, float)):
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                _number(v)
            continue
        if not isinstance(v, dict) or len(v) != 1:
            raise FilterPolicyError("Match value must be String, number, true, false, or null")
        (op, arg), = v.items()
        if op not in OPERATORS:
            raise FilterPolicyError(f"Unrecognized match type {op}")
        if op in ("prefix", "suffix", "equals-ignore-case"):
            if not isinstance(arg, str):
                raise FilterPolicyError(f"{op} match pattern must be a string")
        elif op == "exists":
            if not isinstance(arg, bool):
                raise FilterPolicyError("exists match pattern must be either true or false.")
        elif op == "cidr":
            try:
                ipaddress.ip_network(arg, strict=False)
            except (TypeError, ValueError):
                raise FilterPolicyError(f"Malformed CIDR, {arg!r}") from None
        elif op == "numeric":
            _check_numeric(arg)
        else:
            _check_anything_but(arg)


def _check_numeric(arg):
    if not isinstance(arg, list) or len(arg) not in (2, 4):
        raise FilterPolicyError("Value of numeric must be an array of one or two operator and number pairs")
    pairs = [(arg[i], arg[i + 1]) for i in range(0, len(arg), 2)]
    for op, n in pairs:
        if op not in NUMERIC_OPS:
            raise FilterPolicyError(f"Unrecognized numeric range operator: {op}")
        _number(n)
    if len(pairs) == 2:
        (o1, n1), (o2, n2) = pairs
        if o1 not in (">", ">=") or o2 not in ("<", "<="):
            raise FilterPolicyError("Bad numeric range operator")
        if _number(n1) >= _number(n2):
            raise FilterPolicyError("Bottom must be less than top")


def _check_anything_but(arg):
    if isinstance(arg, dict):
        if len(arg) != 1 or next(iter(arg)) not in ("prefix", "suffix"):
            raise FilterPolicyError("Unsupported anything-but pattern")
        if not isinstance(next(iter(arg.values())), str):
            raise FilterPolicyError("anything-but prefix and suffix must be strings")
        return
    items = arg if isinstance(arg, list) else [arg]
    if not items:
        raise FilterPolicyError("Empty arrays are not allowed in anything-but")
    for v in items:
        if isinstance(v, bool) or not isinstance(v, (str, int, float)):
            raise FilterPolicyError("Inside anything-but list, only strings and numbers are allowed")
        if not isinstance(v, str):
            _number(v)


# --------------------------------------------------------------------------------------------- matching
def attribute_values(attributes: dict) -> dict:
    """Message attributes as the matcher sees them: name -> list of (kind, value), kind "s" or "n".
    A Number attribute matches numbers; a String.Array attribute matches when one element does; Binary attributes
    take no part in filtering (only `exists` sees them)."""
    out = {}
    for name, a in attributes.items():
        kind = a.get("DataType", "String").split(".")[0] if a.get("DataType") != "String.Array" else "String.Array"
        value = a.get("StringValue")
        if kind == "Number":
            try:
                out[name] = [("n", Decimal(value))]
            except (InvalidOperation, TypeError):
                out[name] = []
        elif kind == "String.Array":
            try:
                items = json.loads(value)
            except (TypeError, ValueError):
                items = []
            out[name] = [_typed(v) for v in items] if isinstance(items, list) else []
        elif kind == "Binary":
            out[name] = [("b", None)]
        else:
            out[name] = [("s", value)]
    return out


def _typed(v):
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, (int, float)):
        return ("n", Decimal(str(v)))
    if v is None:
        return ("null", None)
    return ("s", str(v))


def body_values(body: dict, path: tuple):
    """The values at a path of a JSON body (arrays on the way are flattened); None when the path is absent."""
    current = [body]
    for key in path:
        nxt = []
        for c in current:
            if isinstance(c, list):
                c = [x for x in c if isinstance(x, dict)]
                nxt += [x[key] for x in c if key in x]
            elif isinstance(c, dict) and key in c:
                nxt.append(c[key])
        if not nxt:
            return None
        current = nxt
    flat = []
    for v in current:
        flat += v if isinstance(v, list) else [v]
    return [_typed(v) for v in flat if not isinstance(v, dict)]


def matches(policy: dict, scope: str, attributes: dict, body: str) -> bool:
    """Whether a published message passes a subscription's (already parsed) filter policy."""
    if not policy:
        return True
    if scope == "MessageBody":
        try:
            doc = json.loads(body)
        except (TypeError, ValueError):
            return False
        if not isinstance(doc, dict):
            return False
        lookup = lambda path: body_values(doc, path)
    else:
        values = attribute_values(attributes)
        lookup = lambda path: values.get(path[0])
    return any(all(_key_matches(conds, lookup(path)) for path, conds in _leaves(b, scope, ()))
               for b in _branches(policy))


def _key_matches(conditions: list, present) -> bool:
    for c in conditions:
        if isinstance(c, dict) and "exists" in c:
            if c["exists"] == (present is not None):
                return True
            continue
        if present is None:
            continue
        if any(_value_matches(c, kind, v) for kind, v in present):
            return True
    return False


def _value_matches(cond, kind: str, value) -> bool:
    if cond is None:
        return kind == "null"
    if isinstance(cond, bool):
        return kind == "bool" and value is cond
    if isinstance(cond, (int, float)):
        return kind == "n" and value == Decimal(str(cond))
    if isinstance(cond, str):
        return kind == "s" and value == cond
    (op, arg), = cond.items()
    if op == "numeric":
        return kind == "n" and _numeric(arg, value)
    if op == "anything-but":
        return _anything_but(arg, kind, value)
    if kind != "s":
        return False
    if op == "prefix":
        return value.startswith(arg)
    if op == "suffix":
        return value.endswith(arg)
    if op == "equals-ignore-case":
        return value.lower() == arg.lower()
    try:                                   # cidr
        return ipaddress.ip_address(value) in ipaddress.ip_network(arg, strict=False)
    except ValueError:
        return False


def _numeric(arg: list, value: Decimal) -> bool:
    for i in range(0, len(arg), 2):
        op, n = arg[i], Decimal(str(arg[i + 1]))
        ok = {"=": value == n, "<": value < n, "<=": value <= n, ">": value > n, ">=": value >= n}[op]
        if not ok:
            return False
    return True


def _anything_but(arg, kind: str, value) -> bool:
    if kind in ("b", "null", "bool"):
        return False
    if isinstance(arg, dict):
        (op, text), = arg.items()
        if kind != "s":
            return False
        return not (value.startswith(text) if op == "prefix" else value.endswith(text))
    items = arg if isinstance(arg, list) else [arg]
    for v in items:
        if isinstance(v, str) and kind == "s" and value == v:
            return False
        if not isinstance(v, str) and kind == "n" and value == Decimal(str(v)):
            return False
    return True
