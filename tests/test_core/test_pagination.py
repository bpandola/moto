"""Round-trip tests for server_pagination.ServerPaginator.

Each test wires a ServerPaginator in as the operation method behind botocore's
client-side Paginator and checks that build_full_result() reproduces the full,
unpaginated data.
"""

from pathlib import Path
from typing import Any

import botocore.session
import pytest
from botocore.paginate import Paginator as ClientPaginator

import moto
from moto.core.paginate import (
    PaginationConfig,
    PaginationError,
    Paginator,
    TokenPosition,
)
from moto.core.utils import (
    get_pagination_model,
    get_service_model,
    service_name_from_moto_package_name,
)

SESSION = botocore.session.get_session()


def get_client_pagination_model(service: str, op: str) -> Any:
    # Loaded through botocore so moto-extras are not merged in.
    loader = SESSION.get_component("data_loader")
    model = loader.load_service_model(service, "paginators-1")
    return model["pagination"][op]


def drive(
    service: str,
    op: str,
    full: dict[str, Any],
    server_config: dict[str, Any] | None = None,
    model: Any = None,
    **pconf: Any,
) -> tuple[Any, list[dict[str, Any]]]:
    client_cfg = get_client_pagination_model(service, op)
    server_cfg = dict(client_cfg) | (server_config or {})
    pagination_model = {"pagination": {op: server_cfg}}
    server = Paginator(PaginationConfig.from_botocore(op, pagination_model, model))
    calls: list[dict[str, Any]] = []

    def method(**kwargs: Any) -> dict[str, Any]:
        calls.append(dict(kwargs))
        return server.paginate(full, kwargs)

    op_model = SESSION.get_service_model(service).operation_model(op)
    paginator: ClientPaginator[Any] = ClientPaginator(method, client_cfg, op_model)  # type: ignore[arg-type]
    return paginator.paginate(PaginationConfig=pconf), calls


def keys(n: int) -> list[str]:
    return [f"k{i:04d}" for i in range(n)]


@pytest.mark.parametrize("page_size", [1, 3, 7, 50, 1000])
def test_opaque_next_token_roundtrip(page_size: int) -> None:
    items = [{"Arn": k} for k in keys(23)]
    full = {"Items": items}
    result = drive(
        "oam",
        "ListAttachedLinks",
        full,
        PageSize=page_size,
    )[0].build_full_result()
    assert result["Items"] == items


def test_max_items_resume_with_starting_token() -> None:
    items = [{"Arn": k} for k in keys(23)]
    full = {"Items": items}
    seen: list[Any] = []
    token = None
    while True:
        pages, _ = drive(
            "oam",
            "ListAttachedLinks",
            full,
            PageSize=4,
            MaxItems=5,
            StartingToken=token,
        )
        result = pages.build_full_result()
        seen.extend(result["Items"])
        token = result.get("NextToken")
        if not token:
            break
    assert seen == items


def test_bound_params_reject_changed_filter() -> None:
    full = {"Items": [{"Arn": k} for k in keys(10)]}
    config = PaginationConfig.from_botocore(
        "ListAttachedLinks",
        {
            "pagination": {
                "ListAttachedLinks": dict(
                    get_client_pagination_model("oam", "ListAttachedLinks")
                    | {"bound_params": ["SinkIdentifier"]}
                )
            }
        },
    )
    server = Paginator(config)
    page = server.paginate(full, {"SinkIdentifier": "a", "MaxResults": 3})
    with pytest.raises(PaginationError):
        server.paginate(full, {"SinkIdentifier": "b", "NextToken": page["NextToken"]})
    with pytest.raises(PaginationError):
        server.paginate(full, {"NextToken": "garbage"})


def test_page_size_derived_from_model() -> None:
    model = SESSION.get_service_model("oam").operation_model("ListAttachedLinks")
    config = PaginationConfig.from_botocore(
        "ListAttachedLinks",
        {
            "pagination": {
                "ListAttachedLinks": dict(
                    get_client_pagination_model("oam", "ListAttachedLinks")
                    | {"page_size_policy": "error"}
                )
            }
        },
        model,
    )
    assert config.max_page_size == 1000
    assert config.invalid_token_error["code"] == "InvalidNextTokenException"
    with pytest.raises(PaginationError):
        Paginator(config).paginate({"Items": []}, {"MaxResults": 5000})


def test_s3_list_objects_merged_marker() -> None:
    contents = [{"Key": f"file{i:03d}"} for i in range(0, 40, 2)]
    prefixes = [{"Prefix": f"file{i:03d}/"} for i in range(1, 40, 6)]
    full = {"Contents": contents, "CommonPrefixes": prefixes, "Name": "b"}
    server_config = {
        "multi_result_mode": "merged",
        "merged_sort_attributes": {
            "Contents": "Key",
            "CommonPrefixes": "Prefix",
        },
        "echo_params": ["Marker", "MaxKeys"],
    }
    pages, calls = drive("s3", "ListObjects", full, server_config, PageSize=4)
    result = pages.build_full_result()
    assert result["Contents"] == contents
    assert result["CommonPrefixes"] == prefixes
    # Contents and CommonPrefixes share the MaxKeys budget.
    assert len(calls) == -(-(len(contents) + len(prefixes)) // 4)


def test_s3_list_objects_v2_opaque_merged() -> None:
    contents = [{"Key": k} for k in keys(9)]
    prefixes = [{"Prefix": k + "/"} for k in keys(5)]
    full = {"Contents": contents, "CommonPrefixes": prefixes}
    server_config = {
        "multi_result_mode": "merged",
        "merged_sort_attributes": {
            "Contents": "Key",
            "CommonPrefixes": "Prefix",
        },
    }
    result = drive("s3", "ListObjectsV2", full, server_config, PageSize=3)[
        0
    ].build_full_result()
    assert result["Contents"] == contents
    assert result["CommonPrefixes"] == prefixes


def test_primary_mode_copies_other_result_keys_through() -> None:
    # Messages are about the operation as a whole, not about individual results.
    op = "GetMetricData"
    full = {
        # One datapoint each, because MaxDatapoints counts datapoints, not results.
        "MetricDataResults": [{"Id": k, "Values": [1.0]} for k in keys(3)],
        "Messages": [{"Code": "MaxMetricsExceeded", "Value": "Too many metrics"}],
    }
    config = get_client_pagination_model("cloudwatch", op)
    server = Paginator(PaginationConfig.from_botocore(op, {"pagination": {op: config}}))

    page = server.paginate(full, {"MaxDatapoints": 2})

    assert page["MetricDataResults"] == full["MetricDataResults"][:2]  # type: ignore[index]
    assert page["Messages"] == full["Messages"]


def test_route53_three_part_token_at_next() -> None:
    # TODO: Real Route53 specially sorts the ListResourceRecordSets result
    # Not sure this test is valid. Maybe find a different service/operation.
    records: list[dict[str, str]] = []
    for name in ["a.example.com.", "b.example.com.", "c.example.com."]:
        for rtype in ["A", "AAAA", "TXT"]:
            for ident in [None, "east", "west"]:
                rec = {"Name": name, "Type": rtype}
                if ident:
                    rec["SetIdentifier"] = ident
                records.append(rec)
    full = {"ResourceRecordSets": records, "MaxItems": "5"}
    server_config = {
        "token_strategy": "marker",
        "token_attributes": ["Name", "Type", "SetIdentifier"],
        "token_position": "at_next",
    }
    result = drive(
        "route53",
        "ListResourceRecordSets",
        full,
        server_config,
        PageSize=4,
    )[0].build_full_result()
    assert result["ResourceRecordSets"] == records


def test_kinesis_derived_token_and_nested_paths() -> None:
    shards = [{"ShardId": f"shardId-{i:012d}"} for i in range(11)]
    full = {
        "StreamDescription": {
            "StreamName": "s",
            "StreamStatus": "ACTIVE",
            "Shards": shards,
        }
    }
    pages, calls = drive("kinesis", "DescribeStream", full, PageSize=3)
    result = pages.build_full_result()
    assert result["StreamDescription"]["Shards"] == shards
    assert result["StreamDescription"]["StreamName"] == "s"
    assert calls[1]["ExclusiveStartShardId"] == shards[2]["ShardId"]


def test_cloudfront_nested_tokens_and_more_results() -> None:
    items = [{"Id": k} for k in keys(10)]
    full = {"DistributionList": {"Items": items, "Quantity": 10}}
    pages, calls = drive("cloudfront", "ListDistributions", full, PageSize=4)
    result = pages.build_full_result()
    assert result["DistributionList"]["Items"] == items
    assert len(calls) == 3


def test_dynamodb_map_token_and_count_keys() -> None:
    items = [{"pk": {"S": f"p{i % 3}"}, "sk": {"N": str(i)}} for i in range(14)]
    full = {"Items": items, "ConsumedCapacity": {"TableName": "t"}}
    server_config: dict[str, Any] = {
        "token_strategy": "marker",
        "token_attributes": [["pk", "sk"]],
        "marker_match": "exact",
        "count_keys": {"Count": "Items", "ScannedCount": "Items"},
    }
    result = drive("dynamodb", "Scan", full, server_config, PageSize=4)[
        0
    ].build_full_result()
    assert result["Items"] == items
    assert result["Count"] == 14
    assert result["ScannedCount"] == 14
    assert result["ConsumedCapacity"] == {"TableName": "t"}


def test_s3_list_parts_integer_marker() -> None:
    parts = [{"PartNumber": n, "Size": 5} for n in range(1, 12)]
    full = {"Parts": parts, "Bucket": "b", "Owner": {"ID": "x"}}
    server_config = {
        "token_strategy": "marker",
        "token_attributes": ["PartNumber"],
    }
    result = drive("s3", "ListParts", full, server_config, PageSize=3)[
        0
    ].build_full_result()
    assert result["Parts"] == parts
    assert result["Owner"] == {"ID": "x"}


def test_every_shipped_config_builds() -> None:
    loader = SESSION.get_component("data_loader")
    built = 0
    for service in SESSION.get_available_services():
        try:
            pagination = loader.load_service_model(service, "paginators-1")
        except Exception:
            continue
        for op in pagination["pagination"].keys():
            PaginationConfig.from_botocore(op, pagination)
            built += 1
    assert built > 3000


MARKER_CONFIG = {"token_strategy": "marker", "token_attributes": ["Arn"]}
DEFAULT_CLIENT_CONFIG = {
    "input_token": "Marker",
    "output_token": "Marker",
    "result_key": "Result",
}


def list_links_page(
    server_config: dict[str, Any], params: dict[str, Any]
) -> dict[str, Any]:
    config = PaginationConfig.from_botocore(
        "ListAttachedLinks",
        {
            "pagination": {
                "ListAttachedLinks": dict(
                    get_client_pagination_model("oam", "ListAttachedLinks")
                    | server_config
                )
            }
        },
    )
    full = {"Items": [{"Arn": k} for k in keys(10)]}
    return Paginator(config).paginate(full, params)


def test_token_encoding_defaults_to_raw() -> None:
    page = list_links_page(MARKER_CONFIG, {"MaxResults": 3})
    assert page["NextToken"] == "k0002"


@pytest.mark.parametrize(
    "token_position", [TokenPosition.EXCLUSIVE_START, TokenPosition.INCLUSIVE_START]
)
def test_token_encoding_opaque_roundtrip(token_position: str) -> None:
    config = {
        **MARKER_CONFIG,
        "token_encoding": "opaque",
        "token_position": token_position,
    }
    page = list_links_page(config, {"MaxResults": 3})
    assert page["NextToken"] not in keys(10)

    items = [{"Arn": k} for k in keys(10)]
    pages, calls = drive(
        "oam", "ListAttachedLinks", {"Items": items}, config, PageSize=3
    )
    assert pages.build_full_result()["Items"] == items
    assert len(calls) == 4


@pytest.mark.parametrize("token", ["k0002", "garbage", "é"])
def test_token_encoding_opaque_rejects_undecodable_token(token: str) -> None:
    config = {**MARKER_CONFIG, "token_encoding": "opaque"}
    with pytest.raises(PaginationError) as exc:
        list_links_page(config, {"NextToken": token})
    assert exc.value.code == "InvalidNextTokenException"


def test_token_encoding_opaque_multiple_tokens() -> None:
    records = [
        {"Name": "a", "Type": "A"},
        {"Name": "a", "Type": "TXT", "SetIdentifier": "east"},
        {"Name": "a", "Type": "TXT", "SetIdentifier": "west"},
        {"Name": "b", "Type": "A"},
    ]
    config = {
        "token_strategy": "marker",
        "token_attributes": ["Name", "Type", "SetIdentifier"],
        "token_position": "at_next",
        "token_encoding": "opaque",
    }
    pages, calls = drive(
        "route53",
        "ListResourceRecordSets",
        {"ResourceRecordSets": records},
        config,
        PageSize=1,
    )
    assert pages.build_full_result()["ResourceRecordSets"] == records
    # Parts missing from the marker stay missing
    assert "StartRecordIdentifier" not in calls[3]


def test_token_encoding_invalid_config() -> None:
    with pytest.raises(ValueError, match="invalid token_encoding"):
        list_links_page({**MARKER_CONFIG, "token_encoding": "base64"}, {})
    # The client reads this token from the last shard, so it can't be encoded.
    with pytest.raises(ValueError, match="can't be opaque"):
        PaginationConfig.from_botocore(
            "DescribeStream",
            {
                "pagination": {
                    "DescribeStream": dict(
                        get_client_pagination_model("kinesis", "DescribeStream")
                        | {"token_encoding": "opaque"}
                    )
                }
            },
        )


@pytest.mark.parametrize(
    "server_config,message",
    [
        ({"token_postion": "at_next"}, "unknown pagination keys"),
        ({"token_position": "after_at"}, "invalid token_position"),
        ({"marker_match": "opaque"}, "invalid marker_match"),
        ({"token_strategy": "opaque"}, "invalid token_strategy"),
        ({"multi_result_mode": "zip"}, "invalid multi_result_mode"),
        ({"page_size_policy": "reject"}, "invalid page_size_policy"),
        ({"token_attributes": ["Arn", "Id"], "token_strategy": "marker"}, "one to one"),
        ({"multi_result_mode": "merged"}, "merged mode needs merged_sort_attributes"),
        ({"merged_sort_attributes": {"Items": "Arn"}}, "only apply to merged mode"),
        ({"invalid_token_error": "InvalidMarkerException"}, "code and a message"),
        ({"bound_params": ["SinkId"]}, "bound_params not in the request"),
        ({"echo_params": ["Marker"]}, "echo_params not in the request"),
    ],
)
def test_invalid_config_is_rejected(
    server_config: dict[str, object], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        PaginationConfig.from_botocore(
            "ListAttachedLinks",
            {
                "pagination": {
                    "ListAttachedLinks": dict(DEFAULT_CLIENT_CONFIG | server_config)
                }
            },
            SESSION.get_service_model("oam").operation_model("ListAttachedLinks"),
        )


def config_with_defaults(
    defaults: dict[str, Any], server_config: dict[str, Any] | None = None
) -> PaginationConfig:
    operation = "ListSecrets"
    client_config = get_client_pagination_model("secretsmanager", operation)
    return PaginationConfig.from_botocore(
        operation,
        {
            "defaults": defaults,
            "pagination": {operation: client_config | (server_config or {})},
        },
        SESSION.get_service_model("secretsmanager").operation_model(operation),
    )


def test_service_defaults() -> None:
    error = {"code": "InvalidMarker", "message": "Bad marker"}
    # Without defaults, both values are derived from the service model
    config = config_with_defaults({})
    assert config.default_page_size == 100
    assert config.invalid_token_error["code"] == "InvalidNextTokenException"

    defaults = {"default_page_size": 20, "invalid_token_error": error}
    config = config_with_defaults(defaults)
    assert config.default_page_size == 20
    assert config.invalid_token_error == error

    config = config_with_defaults(defaults, {"default_page_size": 50})
    assert config.default_page_size == 50
    assert config.invalid_token_error == error


def test_service_default_page_size_is_capped_at_operation_maximum() -> None:
    config = config_with_defaults({"default_page_size": 1000})
    assert config.max_page_size == 100
    assert config.default_page_size == 100


@pytest.mark.parametrize("key", ["max_page_size", "token_attributes", "unknown"])
def test_operation_specific_keys_are_rejected_as_service_defaults(key: str) -> None:
    with pytest.raises(ValueError, match="not allowed as service defaults"):
        config_with_defaults({key: 1})


MOTO_ROOT = Path(moto.__file__).parent
EXTRAS = sorted(MOTO_ROOT.glob("*/*/paginators-1.moto-extras.json"))


@pytest.mark.parametrize("path", EXTRAS, ids=lambda path: path.parts[-3])
def test_moto_extras_are_valid(path: Path) -> None:
    service = service_name_from_moto_package_name(path.parts[-3])
    service_model = get_service_model(service)
    pagination_model = get_pagination_model(service)
    for operation in pagination_model["pagination"]:
        PaginationConfig.from_botocore(
            operation,
            pagination_model,
            service_model.operation_model(operation),
        )
