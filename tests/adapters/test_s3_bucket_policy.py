# Copyright (c) 2026 agent-coherence contributors.
# The Coherence Protocol for AI Agents

"""The S3 bucket policy the CoherentObject binding emits, pinned and modeled.

Each statement ``conditional_write_bucket_policy`` emits is pinned exactly. Request
shapes then run through a small model of AWS's documented condition rules, which
says for each one whether a statement refuses it. The model encodes this project's
reading of AWS's documentation; it is not a live bucket. No boto3, no real S3.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import pytest

from ccs.adapters.coherent_object import (
    CREATE_IF_ABSENT,
    CoherentObject,
    VersionedCasWritten,
    conditional_write_bucket_policy,
)
from ccs.adapters.substrate import CasWritten
from ccs.testing.s3_local import LocalS3Client

_BUCKET = "b"
_PREFIX = "coh/*"
_CONDITIONAL = "CoherenceRequireConditionalWrite"
_FORM = "CoherenceRefuseFormUpload"

# Condition key types, from the Service Authorization Reference for Amazon S3
# (https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html),
# retrieved 2026-12-22.
_KEY_TYPES: Mapping[str, str] = {
    "s3:ObjectCreationOperation": "Bool",
    "s3:if-match": "String",
    "s3:if-none-match": "String",
    "s3:authType": "String",
}

# The key type each operator compares; Null tests presence and fits every type.
_OPERATOR_KEY_TYPE: Mapping[str, str | None] = {
    "Null": None,
    "Bool": "Bool",
    "StringEquals": "String",
}

_EXPECTED_STATEMENTS: list[dict[str, Any]] = [
    {
        "Sid": _CONDITIONAL,
        "Effect": "Deny",
        "Principal": "*",
        "Action": "s3:PutObject",
        "Resource": "arn:aws:s3:::b/coh/*",
        "Condition": {
            "Null": {"s3:if-match": "true", "s3:if-none-match": "true"},
            "Bool": {"s3:ObjectCreationOperation": "true"},
        },
    },
    {
        "Sid": _FORM,
        "Effect": "Deny",
        "Principal": "*",
        "Action": "s3:PutObject",
        "Resource": "arn:aws:s3:::b/coh/*",
        "Condition": {"StringEquals": {"s3:authType": "POST"}},
    },
]


# --- the model of AWS's condition rules ----------------------------------------


class _UnmodeledPolicy(ValueError):
    """The policy uses a form the model does not evaluate, so it cannot judge it."""


@dataclass(frozen=True)
class _Request:
    """One request as a bucket policy sees it: action, object ARN, context keys."""

    action: str
    resource: str
    context: Mapping[str, str] = field(default_factory=dict)


def _request(context: Mapping[str, str], key: str = "coh/x", action: str = "s3:PutObject") -> _Request:
    return _Request(action, f"arn:aws:s3:::{_BUCKET}/{key}", dict(context))


def _as_list(value: str | list[str]) -> list[str]:
    return value if isinstance(value, list) else [value]


def _glob_matches(pattern: str, value: str) -> bool:
    """AWS's Action/Resource wildcards: ``*`` spans any characters, ``/`` included."""
    regex = "".join(".*" if ch == "*" else "." if ch == "?" else re.escape(ch) for ch in pattern)
    return re.fullmatch(regex, value, flags=re.DOTALL) is not None


def _key_matches(operator: str, actual: str | None, wanted: list[str]) -> bool:
    if operator == "Null":
        # "true" matches an absent key, "false" a present one.
        return any((actual is None) == (value == "true") for value in wanted)
    if actual is None:
        return False  # an absent key never matches Bool or StringEquals
    if operator == "Bool":
        return actual.lower() in {value.lower() for value in wanted}
    return actual in wanted


def _operator_matches(operator: str, block: Mapping[str, Any], context: Mapping[str, str]) -> bool:
    """Every key in one operator block must match (keys are ANDed)."""
    if operator not in _OPERATOR_KEY_TYPE:
        raise _UnmodeledPolicy(f"condition operator {operator!r} is not modeled")
    return all(
        _key_matches(operator, context.get(key), _as_list(wanted)) for key, wanted in block.items()
    )


def _statement_refuses(statement: Mapping[str, Any], request: _Request) -> bool:
    if statement.get("Principal") != "*":
        raise _UnmodeledPolicy("only a Principal of '*' is modeled")
    if statement["Effect"] != "Deny":
        return False  # the bucket policy grants nothing; only its denies refuse
    if not any(_glob_matches(a.lower(), request.action.lower()) for a in _as_list(statement["Action"])):
        return False
    if not any(_glob_matches(r, request.resource) for r in _as_list(statement["Resource"])):
        return False
    conditions = statement.get("Condition", {})
    return all(_operator_matches(op, block, request.context) for op, block in conditions.items())


def _refusing_sids(policy: Mapping[str, Any], request: _Request) -> set[str]:
    return {s["Sid"] for s in policy["Statement"] if _statement_refuses(s, request)}


def _policy() -> dict[str, Any]:
    return conditional_write_bucket_policy(_BUCKET, _PREFIX)


# --- the exact pin and the operator/type check ---------------------------------


def test_bucket_policy_statements_are_pinned_exactly() -> None:
    assert _policy() == {"Version": "2012-10-17", "Statement": _EXPECTED_STATEMENTS}


def test_every_condition_operator_fits_its_key_type() -> None:
    for statement in _policy()["Statement"]:
        for operator, block in statement.get("Condition", {}).items():
            assert operator in _OPERATOR_KEY_TYPE, f"{operator} has no pinned key type"
            for key in block:
                assert key in _KEY_TYPES, f"{key} has no pinned type"
                expected_type = _OPERATOR_KEY_TYPE[operator]
                assert expected_type in (None, _KEY_TYPES[key]), f"{operator} on {key}"


# --- the writes the binding itself makes ---------------------------------------


def _request_from_put_call(call: Mapping[str, Any]) -> _Request:
    """The request a captured ``put_object`` call makes, as the bucket policy sees it."""
    context = {"s3:ObjectCreationOperation": "true", "s3:authType": "REST-HEADER"}
    for argument, key in (("IfMatch", "s3:if-match"), ("IfNoneMatch", "s3:if-none-match")):
        if call[argument] is not None:
            context[key] = call[argument]
    return _Request("s3:PutObject", f"arn:aws:s3:::{call['Bucket']}/{call['Key']}", context)


def _binding_put_requests() -> list[_Request]:
    """A create, an overwrite and both versioned restore puts, run through the binding.

    A restore puts with ``If-Match`` over a live object and with
    ``If-None-Match`` where the object is absent.
    """
    client = LocalS3Client()
    client.create_bucket(_BUCKET, versioned=True)
    obj = CoherentObject(_BUCKET, client=client)
    created = obj.cas_write("coh/x", expected_token=CREATE_IF_ABSENT, new_bytes=b"v1")
    assert isinstance(created, CasWritten)
    assert isinstance(obj.cas_write("coh/x", expected_token=created.token, new_bytes=b"v2"), CasWritten)
    current = obj.read_versioned("coh/x")
    restored = obj.cas_write_versioned("coh/x", expected_token=current.etag, new_bytes=b"v1")
    assert isinstance(restored, VersionedCasWritten)
    recreated = obj.cas_write_versioned("coh/y", expected_token=CREATE_IF_ABSENT, new_bytes=b"v1")
    assert isinstance(recreated, VersionedCasWritten)
    return [_request_from_put_call(call) for call in client.put_calls]


def test_the_writes_the_binding_makes_are_not_refused() -> None:
    requests = _binding_put_requests()
    assert [sorted(k for k in r.context if k.startswith("s3:if-")) for r in requests] == [
        ["s3:if-none-match"],
        ["s3:if-match"],
        ["s3:if-match"],
        ["s3:if-none-match"],
    ]
    for request in requests:
        assert _refusing_sids(_policy(), request) == set(), request


# --- request shapes under the bucket policy ------------------------------------

_HEADER_PUT = {"s3:ObjectCreationOperation": "true", "s3:authType": "REST-HEADER"}
_PRESIGNED_PUT = {"s3:ObjectCreationOperation": "true", "s3:authType": "REST-QUERY-STRING"}
_FORM_UPLOAD = {"s3:ObjectCreationOperation": "true", "s3:authType": "POST"}
_PART_REQUEST = {"s3:ObjectCreationOperation": "false", "s3:authType": "REST-HEADER"}
_IF_NONE_MATCH = {"s3:if-none-match": "*"}
_IF_MATCH = {"s3:if-match": '"e1"'}

_REQUEST_ROWS = [
    pytest.param(_request({**_HEADER_PUT, **_IF_NONE_MATCH}), set(), id="put-with-if-none-match-not-refused"),
    pytest.param(_request({**_HEADER_PUT, **_IF_MATCH}), set(), id="put-with-if-match-not-refused"),
    pytest.param(_request(_HEADER_PUT), {_CONDITIONAL}, id="put-without-header-refused"),
    pytest.param(_request(_HEADER_PUT, key="other/x"), set(), id="put-outside-the-scope-not-refused"),
    pytest.param(_request(_PRESIGNED_PUT), {_CONDITIONAL}, id="presigned-put-without-header-refused"),
    pytest.param(
        _request({**_PRESIGNED_PUT, **_IF_NONE_MATCH}), set(), id="presigned-put-with-if-none-match-not-refused"
    ),
    pytest.param(_request(_HEADER_PUT), {_CONDITIONAL}, id="complete-multipart-without-header-refused"),
    pytest.param(
        _request({**_HEADER_PUT, **_IF_NONE_MATCH}), set(), id="complete-multipart-with-if-none-match-not-refused"
    ),
    pytest.param(_request({**_HEADER_PUT, **_IF_MATCH}), set(), id="complete-multipart-with-if-match-not-refused"),
    pytest.param(_request(_HEADER_PUT), {_CONDITIONAL}, id="copy-destination-without-header-refused"),
    pytest.param(_request(_PART_REQUEST), set(), id="upload-part-not-refused"),
    pytest.param(_request(_PART_REQUEST), set(), id="create-multipart-upload-not-refused"),
    pytest.param(_request({**_FORM_UPLOAD, **_IF_NONE_MATCH}), {_FORM}, id="form-upload-with-header-refused"),
    pytest.param(_request(_FORM_UPLOAD), {_CONDITIONAL, _FORM}, id="form-upload-without-header-refused"),
    pytest.param(
        _request({"s3:authType": "REST-HEADER"}), set(), id="request-without-the-creation-key-not-refused"
    ),
    pytest.param(
        _request({"s3:authType": "REST-HEADER"}, action="s3:PutObjectLegalHold"), set(), id="legal-hold-not-refused"
    ),
    pytest.param(_request({"s3:authType": "REST-HEADER"}, action="s3:DeleteObject"), set(), id="delete-not-refused"),
]


@pytest.mark.parametrize(("request_shape", "refused_by"), _REQUEST_ROWS)
def test_request_outcomes_under_the_bucket_policy(request_shape: _Request, refused_by: set[str]) -> None:
    assert _refusing_sids(_policy(), request_shape) == refused_by


# --- the model itself ----------------------------------------------------------


@pytest.mark.parametrize("operator", ["BoolIfExists", "StringEqualsIfExists", "StringLike", "NumericEquals"])
def test_model_refuses_to_judge_an_operator_it_does_not_model(operator: str) -> None:
    with pytest.raises(_UnmodeledPolicy):
        _operator_matches(operator, {"s3:authType": "POST"}, {})


def test_model_null_true_matches_an_absent_key_and_false_a_present_one() -> None:
    assert _operator_matches("Null", {"s3:if-match": "true"}, {}) is True
    assert _operator_matches("Null", {"s3:if-match": "true"}, _IF_MATCH) is False
    assert _operator_matches("Null", {"s3:if-match": "false"}, _IF_MATCH) is True


def test_model_ands_the_keys_inside_one_operator() -> None:
    both_absent = {"s3:if-match": "true", "s3:if-none-match": "true"}
    assert _operator_matches("Null", both_absent, {}) is True
    assert _operator_matches("Null", both_absent, _IF_NONE_MATCH) is False


def test_model_star_in_a_resource_spans_slashes() -> None:
    assert _glob_matches("arn:aws:s3:::b/coh/*", "arn:aws:s3:::b/coh/deep/x") is True
    assert _glob_matches("arn:aws:s3:::b/coh/*", "arn:aws:s3:::b/other/x") is False
    assert _glob_matches("arn:aws:s3:::b/coh/?", "arn:aws:s3:::b/coh/x") is True
