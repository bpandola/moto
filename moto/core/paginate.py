"""Prototype server-side pagination driven by botocore paginator configs.

The client-side paginator in ``botocore/paginate.py`` consumes pages using the
``paginators-1.json`` config for an operation.  This module runs the same
config in reverse: given the *full* (unpaginated) response for an operation and
the incoming request parameters, it produces a single page that the client
paginator will consume correctly.

Server-only behaviour is described by extra keys (see ``SERVER_KEYS``).  Most
of them can be derived from the client config or the service model, so an
operation usually needs little or no extra config.

Example::

    pagination_model = {
        "pagination": {
            "ListObjects": {
                **s3_paginators["ListObjects"],
                "multi_result_mode": "merged",
                "merged_sort_attributes": {
                    "Contents": "Key",
                    "CommonPrefixes": "Prefix",
                },
            }
        }
    }
    config = PaginationConfig.from_botocore("ListObjects", pagination_model)
    page = Paginator(config).paginate(full_result, request_params)
"""

from __future__ import annotations

import base64
import bisect
import copy
import hashlib
import hmac
import json
import re
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any

import jmespath
from botocore.utils import set_value_from_jmespath

from moto.core.utils import get_value

from .exceptions import ServiceException


class MarkerMatch(str, Enum):
    EXACT = "exact"
    ORDERED = "ordered"


class MultiResultMode(str, Enum):
    MERGED = "merged"
    PARALLEL = "parallel"
    PRIMARY = "primary"


class PageSizePolicy(str, Enum):
    CLAMP = "clamp"
    ERROR = "error"


class TokenEncoding(str, Enum):
    OPAQUE = "opaque"
    RAW = "raw"


class TokenPosition(str, Enum):
    EXCLUSIVE_START = "at_last"
    INCLUSIVE_START = "at_next"


class TokenStrategy(str, Enum):
    MARKER = "marker"
    OFFSET = "offset"


# Server-side keys that may be added to a pagination config, either inline in
# paginators-1.json or in a separate file merged in like sdk-extras.
SERVER_KEYS = {
    "default_page_size",
    "max_page_size",
    "min_page_size",
    "page_size_policy",
    "token_strategy",
    "token_encoding",
    "token_attributes",
    "token_position",
    "marker_match",
    "bound_params",
    "token_ttl",
    "multi_result_mode",
    "merged_sort_attributes",
    "count_keys",
    "echo_params",
    "invalid_token_error",
    "invalid_page_size_error",
}

# Server-side keys that a service can set once, for all of its operations, in the
# "defaults" of its moto-extras file.  The other keys describe the request or the
# response of a single operation, or are derived from its model.
SERVICE_DEFAULT_KEYS = {
    "default_page_size",
    "page_size_policy",
    "token_ttl",
    "invalid_token_error",
    "invalid_page_size_error",
}

# Keys of the botocore paginator configs.
CLIENT_KEYS = {
    "input_token",
    "output_token",
    "result_key",
    "limit_key",
    "more_results",
}
CLIENT_KEYS_TO_IGNORE = {
    "non_aggregate_keys",
}

# The allowed values of the server-side keys that are a choice.
KEY_CHOICES = {
    "marker_match": (MarkerMatch.EXACT, MarkerMatch.ORDERED),
    "multi_result_mode": (
        MultiResultMode.MERGED,
        MultiResultMode.PARALLEL,
        MultiResultMode.PRIMARY,
    ),
    "page_size_policy": (PageSizePolicy.CLAMP, PageSizePolicy.ERROR),
    "token_encoding": (TokenEncoding.OPAQUE, TokenEncoding.RAW),
    "token_position": (TokenPosition.EXCLUSIVE_START, TokenPosition.INCLUSIVE_START),
    "token_strategy": (TokenStrategy.MARKER, TokenStrategy.OFFSET),
}


class PaginationError(ServiceException):
    """A client error to return to the caller (e.g. as an HTTP 400)."""

    pass


@dataclass(slots=True)
class Entry:
    """One result item and its position in the pagination order."""

    # Empty for offset tokens, where only the index in the list matters.
    sort_key: tuple[Any, ...]
    result_key: str
    item: Any

    @property
    def sort_value(self) -> Any:
        """The sort key without its tie-breakers."""
        return self.sort_key[0]


class OutputTokenSpec:
    """How to emit one output token, parsed from its JMESPath expression.

    ``write_path`` is the response field to set, or None when the client
    computes the token itself from the page (e.g. ``Contents[-1].Key``).
    ``derived_attribute`` is the item attribute the token comes from when the
    expression names one, which also tells us the token is a marker.
    """

    _SIMPLE_PATH = re.compile(r"^[A-Za-z_][\w]*(\.[A-Za-z_][\w]*)*$")
    # e.g. "Contents[-1].Key" or "StreamDescription.Shards[-1].ShardId"
    _LAST_ITEM_PATH = re.compile(
        r"^(?P<list>[A-Za-z_][\w.]*)\[-1\]\.(?P<attr>[A-Za-z_][\w]*)$"
    )

    def __init__(self, expression: str):
        self.expression = expression
        self.write_path: str | None = None
        self.derived_attribute: str | None = None
        for part in (p.strip() for p in expression.split("||")):
            last_item = self._LAST_ITEM_PATH.match(part)
            if last_item:
                self.derived_attribute = last_item.group("attr")
            elif self._SIMPLE_PATH.match(part) and self.write_path is None:
                self.write_path = part
            elif not self._SIMPLE_PATH.match(part):
                raise ValueError(f"Unsupported output_token expression: {expression}")


class PaginationConfig:
    def __init__(
        self,
        operation_name: str,
        input_token: Any,
        output_token: Any,
        result_key: Any,
        limit_key: str | None = None,
        more_results: str | None = None,
        default_page_size: int | None = None,
        max_page_size: int | None = None,
        min_page_size: int = 1,
        page_size_policy: str = PageSizePolicy.CLAMP,
        token_strategy: str | None = None,
        token_encoding: str = TokenEncoding.RAW,
        token_attributes: list[Any] | None = None,
        token_position: str = TokenPosition.EXCLUSIVE_START,
        marker_match: str = MarkerMatch.ORDERED,
        bound_params: list[str] | None = None,
        token_ttl: int | None = None,
        multi_result_mode: str = MultiResultMode.PRIMARY,
        merged_sort_attributes: Any | None = None,
        count_keys: dict[str, str] | None = None,
        echo_params: list[str] | None = None,
        invalid_token_error: dict[str, str] | None = None,
        invalid_page_size_error: dict[str, str] | None = None,
        service_name: str | None = None,
    ):
        self.operation_name = operation_name
        self.service_name = service_name
        self.input_tokens = _as_list(input_token)
        self.output_tokens = [OutputTokenSpec(e) for e in _as_list(output_token)]
        if len(self.input_tokens) != len(self.output_tokens):
            raise ValueError("input_token and output_token lengths differ")
        self.result_keys = _as_list(result_key)
        self.limit_key = limit_key
        self.more_results = more_results

        self.max_page_size = max_page_size
        self.min_page_size = min_page_size
        self.default_page_size = default_page_size or max_page_size or 100
        if max_page_size:
            # A service default can be more than this operation allows
            self.default_page_size = min(self.default_page_size, max_page_size)
        self.page_size_policy = page_size_policy

        derived = [t.derived_attribute for t in self.output_tokens]
        self.token_strategy = token_strategy or (
            TokenStrategy.MARKER if any(derived) else TokenStrategy.OFFSET
        )
        # How marker tokens are presented to the client: "raw" returns the marker
        # as is, "opaque" encodes it.  Offset tokens are always encoded.
        self.token_encoding = token_encoding
        if self.token_strategy == TokenStrategy.OFFSET:
            self.token_encoding = TokenEncoding.OPAQUE
        self.token_attributes = token_attributes or derived
        self.token_position = token_position
        self.marker_match = marker_match
        self.bound_params = bound_params or []
        self.token_ttl = token_ttl
        self.multi_result_mode = multi_result_mode
        self.merged_sort_attributes = merged_sort_attributes or {}
        # Scalar result keys that hold per-page counts (e.g. DynamoDB Count).
        self.count_keys = count_keys or {}
        list_keys = [k for k in self.result_keys if k not in self.count_keys]
        if not list_keys:
            raise ValueError(f"{operation_name}: no result_key to paginate")
        # The only list that is paginated in "primary" mode.
        self.primary_result_key: str = list_keys[0]
        self.echo_params = echo_params or []
        self.invalid_token_error = invalid_token_error or {
            "code": "InvalidNextTokenException",
            "message": "The pagination token is invalid.",
        }
        self.invalid_page_size_error = invalid_page_size_error or {
            "code": "ValidationException",
            "message": "Invalid value for {limit_key}: {value}",
        }
        self._validate()

    def _validate(self) -> None:
        def error(message: str) -> ValueError:
            return ValueError(f"{self.operation_name}: {message}")

        for key, choices in KEY_CHOICES.items():
            value = getattr(self, key)
            if value not in choices:
                raise error(f"invalid {key}: {value!r} (expected one of {choices})")
        if self.token_strategy == "marker":
            if not all(self.token_attributes):
                raise error("marker tokens need token_attributes")
            if len(self.token_attributes) != len(self.input_tokens):
                raise error("token_attributes must match input_token one to one")
        if self.token_encoding == TokenEncoding.OPAQUE and not all(
            t.write_path for t in self.output_tokens
        ):
            # The client reads these tokens straight from the last item.
            raise error("computed output tokens can't be opaque")
        if self.multi_result_mode == "merged" and not (
            isinstance(self.merged_sort_attributes, dict)
            and set(self.result_keys) <= set(self.merged_sort_attributes)
        ):
            raise error("merged mode needs merged_sort_attributes for every result_key")
        if self.multi_result_mode != "merged" and self.merged_sort_attributes:
            raise error("merged_sort_attributes only apply to merged mode")
        for key in ("invalid_token_error", "invalid_page_size_error"):
            value = getattr(self, key)
            if not isinstance(value, dict) or not set(value).issuperset(
                {"code", "message"}
            ):
                raise error(f"{key} must have a code and a message: {value!r}")

    @classmethod
    def from_botocore(
        cls,
        operation_name: str,
        pagination_model: dict[str, Any],
        operation_model: Any = None,
    ) -> PaginationConfig:
        """Build a config from a paginators-1.json entry.

        The entry can also hold server-only keys.  Any that it leaves out come
        from the service's ``defaults``, if set there.  When an
        ``OperationModel`` is given, page size bounds and the invalid token
        error code are derived from it unless set explicitly in either place.
        """
        config = pagination_model["pagination"][operation_name]
        unknown = set(config or {}) - SERVER_KEYS - CLIENT_KEYS - CLIENT_KEYS_TO_IGNORE
        if unknown:
            raise ValueError(
                f"{operation_name}: unknown pagination keys: {sorted(unknown)}"
            )
        defaults = pagination_model.get("defaults") or {}
        not_allowed = set(defaults) - SERVICE_DEFAULT_KEYS
        if not_allowed:
            raise ValueError(
                f"{operation_name}: not allowed as service defaults: "
                f"{sorted(not_allowed)}"
            )
        valid_keys = SERVER_KEYS | CLIENT_KEYS
        kwargs = {}
        if operation_model is not None:
            kwargs.update(_derive_from_model(config, operation_model))
        kwargs.update(defaults)
        kwargs.update({k: v for k, v in config.items() if k in valid_keys})
        if operation_model is not None:
            _validate_params(operation_name, kwargs or {}, operation_model)
        return cls(operation_name, **kwargs)


def _validate_params(
    operation_name: str, server_config: dict[str, Any], operation_model: Any
) -> None:
    input_shape = operation_model.input_shape
    members = set(input_shape.members) if input_shape is not None else set()
    for key in ("bound_params", "echo_params"):
        unknown = set(server_config.get(key) or []) - members
        if unknown:
            raise ValueError(
                f"{operation_name}: {key} not in the request: {sorted(unknown)}"
            )


def _derive_from_model(
    client_config: dict[str, Any], operation_model: Any
) -> dict[str, Any]:
    derived: dict[str, Any] = {}
    input_shape = operation_model.input_shape
    limit_key = client_config.get("limit_key")
    if input_shape is not None and limit_key in input_shape.members:
        metadata = input_shape.members[limit_key].metadata
        if "max" in metadata:
            derived["max_page_size"] = metadata["max"]
        if "min" in metadata:
            derived["min_page_size"] = metadata["min"]
    for error_shape in operation_model.error_shapes:
        name = error_shape.name.lower()
        if ("token" in name and "auth" not in name) or "paginat" in name:
            derived["invalid_token_error"] = {
                "code": error_shape.name,
                "message": "The pagination token is invalid.",
            }
            break
    derived["service_name"] = operation_model.service_model.service_name
    return derived


class OpaqueTokenCodec:
    """Encodes a position as a signed, base64 JSON token.

    The position is an offset or, for encoded marker tokens, a marker value.
    The token also stores a fingerprint of the ``bound_params``, so it cannot
    be replayed with different filters.
    """

    def __init__(self, config: PaginationConfig, secret: bytes = b"change-me"):
        self._config = config
        self._secret = secret

    def encode(self, position: Any, params: dict[str, Any]) -> str:
        body: dict[str, Any] = {"p": position, "f": self._fingerprint(params)}
        if self._config.token_ttl:
            body["e"] = int(time.time()) + self._config.token_ttl
        raw = json.dumps(body, separators=(",", ":"), sort_keys=True).encode()
        sig = hmac.new(self._secret, raw, hashlib.sha256).digest()[:16]
        return base64.urlsafe_b64encode(raw + sig).decode().rstrip("=")

    def decode(self, token: str, params: dict[str, Any]) -> Any:
        try:
            data = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
            raw, sig = data[:-16], data[-16:]
            expected = hmac.new(self._secret, raw, hashlib.sha256).digest()
            if not hmac.compare_digest(sig, expected[:16]):
                raise ValueError("bad signature")
            body = json.loads(raw)
        except (ValueError, TypeError):
            raise self.invalid_token()
        if body.get("f") != self._fingerprint(params):
            raise self.invalid_token()
        if "e" in body and body["e"] < time.time():
            raise self.invalid_token()
        return body["p"]

    def _fingerprint(self, params: dict[str, Any]) -> str:
        bound = {k: params.get(k) for k in self._config.bound_params}
        raw = json.dumps(bound, sort_keys=True, default=str).encode()
        return hashlib.sha256(raw).hexdigest()[:16]

    def invalid_token(self) -> PaginationError:
        error = self._config.invalid_token_error
        details = dict(error)
        code = details.pop("code")
        message = details.pop("message", "Invalid token")
        exc = PaginationError(code, message)
        exc.__module__ = self._config.service_name  # type: ignore[assignment]
        for member, value in details.items():
            setattr(exc, member, value)
        return exc


class Paginator:
    def __init__(self, config: PaginationConfig, token_secret: bytes = b"change-me"):
        self._config = config
        self._codec = OpaqueTokenCodec(config, token_secret)

    def paginate(self, full_result: Any, params: dict[str, Any]) -> dict[str, Any]:
        """Return one page of ``full_result`` for the request ``params``.

        ``full_response`` is the complete response dict, with every result at
        its ``result_key`` path and any non-aggregate fields filled in.
        """
        config = self._config
        page_size = self._resolve_page_size(params)
        entries = self._collect_entries(full_result)
        start = self._resolve_start(entries, params)
        window = entries[start : start + page_size]
        # An empty page can't make progress, so it is never truncated (S3 MaxKeys=0)
        truncated = page_size > 0 and start + page_size < len(entries)

        # TODO: Can we have a custom copy where we just shallow copy and ignore any result keys?
        # Like, just copy the shell of the result, not including any of the to-be-paginated key
        page = copy.deepcopy(full_result)
        self._write_results(page, full_result, window, start, page_size)
        for spec in config.output_tokens:
            if spec.write_path:
                _delete_path(page, spec.write_path)
        if truncated:
            self._write_tokens(page, entries, start, len(window), params)
        if config.more_results:
            set_value_from_jmespath(page, config.more_results, truncated)
        for name in config.echo_params:
            if name == config.limit_key:
                # The page size that was used, not the one that was requested
                page[name] = page_size
            elif name in params:
                page[name] = params[name]
        return page

    def _resolve_page_size(self, params: dict[str, Any]) -> int:
        config = self._config
        if not config.limit_key or params.get(config.limit_key) is None:
            return config.default_page_size
        # Some limit keys are modeled as strings (e.g. Route 53 MaxItems).
        value = int(params[config.limit_key])
        too_small = value < config.min_page_size
        too_large = config.max_page_size and value > config.max_page_size
        if too_small or too_large:
            if config.page_size_policy == PageSizePolicy.ERROR:
                error = config.invalid_page_size_error
                raise PaginationError(
                    error["code"],
                    error["message"].format(limit_key=config.limit_key, value=value),
                )
            if too_small:
                return config.min_page_size
            return config.max_page_size  # type: ignore[return-value]
        return value

    def _collect_entries(self, full_response: dict[str, Any]) -> list[Entry]:
        """Flatten the result lists into entries.

        In ``merged`` mode all result lists share one window, ordered by their
        ``merged_sort_attributes`` (S3 ListObjects counts Contents and
        CommonPrefixes together against MaxKeys).  Otherwise only the primary
        result key is paginated.
        """
        config = self._config
        keys = config.result_keys
        if config.multi_result_mode == MultiResultMode.MERGED:
            entries: list[Entry] = []
            for key in keys:
                attrs = _as_list(config.merged_sort_attributes[key])
                for item in jmespath.search(key, full_response) or []:
                    entries.append(Entry(tuple(item[a] for a in attrs), key, item))
            entries.sort(key=lambda entry: entry.sort_key)
            return entries
        primary = config.primary_result_key
        items = jmespath.search(primary, full_response) or []
        # The backend is responsible for the order of the items.
        return [Entry(self._marker_key(item), primary, item) for item in items]

    def _marker_key(self, item: Any) -> tuple[Any, ...]:
        if self._config.token_strategy != TokenStrategy.MARKER:
            return ()
        return tuple(
            _sortable(_project(item, attr)) for attr in self._config.token_attributes
        )

    def _resolve_start(self, entries: list[Entry], params: dict[str, Any]) -> int:
        config = self._config
        values: list[Any] = [params.get(name) for name in config.input_tokens]
        if all(v in (None, "") for v in values):
            return 0
        if config.token_strategy == TokenStrategy.OFFSET:
            offset = self._codec.decode(values[0], params)
            if not 0 <= offset <= len(entries):
                raise self._codec.invalid_token()
            return offset
        if config.token_encoding == TokenEncoding.OPAQUE:
            values = [
                v if v in (None, "") else self._codec.decode(v, params) for v in values
            ]
        if config.multi_result_mode == MultiResultMode.MERGED and len(values) > 1:
            return self._resolve_merged_start(entries, values)
        marker = tuple(_sortable(v) for v in values)
        if config.marker_match == MarkerMatch.EXACT:
            try:
                index = [entry.sort_key for entry in entries].index(marker)
            except ValueError:
                raise self._codec.invalid_token()
            return (
                index + 1
                if config.token_position == TokenPosition.EXCLUSIVE_START
                else index
            )
        if config.token_position == TokenPosition.EXCLUSIVE_START:
            return bisect.bisect_right(entries, marker, key=lambda e: e.sort_key)
        return bisect.bisect_left(entries, marker, key=lambda e: e.sort_key)

    def _resolve_merged_start(self, entries: list[Entry], values: list[Any]) -> int:
        """Resolve a marker with a sort value and tie-breakers (S3 KeyMarker and
        VersionIdMarker), where the tie-breakers don't have a sortable order."""
        first, *rest = values
        if all(v in (None, "") for v in rest):
            return bisect.bisect_right(entries, first or "", key=lambda e: e.sort_value)
        start = bisect.bisect_left(entries, first or "", key=lambda e: e.sort_value)
        for index in range(start, len(entries)):
            entry = entries[index]
            if entry.sort_value != first:
                break
            attrs = self._config.token_attributes[1:]
            if [_project(entry.item, attr) for attr in attrs] == rest:
                return index + 1
        # The marked item was deleted: continue with what is left of that key
        return start

    def _write_results(
        self,
        page: dict[str, Any],
        full_response: dict[str, Any],
        window: list[Entry],
        start: int,
        page_size: int,
    ) -> None:
        config = self._config
        for key in config.result_keys:
            if key in config.count_keys:
                continue
            if config.multi_result_mode == MultiResultMode.PARALLEL:
                items = jmespath.search(key, full_response) or []
                value = items[start : start + page_size]
            elif (
                config.multi_result_mode == MultiResultMode.PRIMARY
                and key != config.primary_result_key
            ):
                value = jmespath.search(key, full_response) or []
            else:
                value = [entry.item for entry in window if entry.result_key == key]
            if not value and jmespath.search(key, full_response) is None:
                continue
            set_value_from_jmespath(page, key, value)
        for key, counted in config.count_keys.items():
            set_value_from_jmespath(
                page, key, len(jmespath.search(counted, page) or [])
            )

    def _write_tokens(
        self,
        page: dict[str, Any],
        entries: list[Entry],
        start: int,
        page_len: int,
        params: dict[str, Any],
    ) -> None:
        config = self._config
        if config.token_strategy == TokenStrategy.OFFSET:
            values = [self._codec.encode(start + page_len, params)]
        else:
            index = start + page_len
            if config.token_position == TokenPosition.EXCLUSIVE_START:
                index -= 1
            entry = entries[index]
            if config.multi_result_mode == MultiResultMode.MERGED:
                values = [
                    entry.sort_value,
                    *(
                        _project(entry.item, attr)
                        for attr in config.token_attributes[1:]
                    ),
                ]
            else:
                values = [
                    _project(entry.item, attr) for attr in config.token_attributes
                ]
            if config.token_encoding == TokenEncoding.OPAQUE:
                values = [
                    None if v is None else self._codec.encode(v, params) for v in values
                ]
        for spec, value in zip(config.output_tokens, values, strict=False):
            if spec.write_path and value is not None:
                set_value_from_jmespath(page, spec.write_path, value)


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _project(item: Any, attr: Any) -> Any:
    # A list of attributes produces a map token, e.g. DynamoDB's
    # LastEvaluatedKey built from the table's key schema.
    if isinstance(attr, list):
        return {name: get_value(item, name, None) for name in attr}
    return get_value(item, attr, None)


def _sortable(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, dict):
        return json.dumps(value, sort_keys=True, default=str)
    return value


def _delete_path(source: Any, path: str) -> None:
    *parents, leaf = path.split(".")
    for part in parents:
        source = source.get(part)
        if not isinstance(source, dict):
            return
    source.pop(leaf, None)
