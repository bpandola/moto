"""
Ordering and pagination of ListResourceRecordSets.

The expected results were recorded from AWS.
"""

from uuid import uuid4

import boto3
import pytest

from moto import mock_aws
from moto.route53.models import RecordName

ZONE = "moto-pagination-test.com."
VALUES = {
    "A": "192.0.2.1",
    "AAAA": "2001:db8::1",
    "CAA": '0 issue "ca.example.com"',
    "MX": "10 mail.example.com.",
    "SRV": "1 1 1 srv.example.com.",
    "TXT": '"x"',
}
# (name relative to the zone, type, set identifier), in the order AWS returns them
SORTED_RECORDS = [
    ("", "A", None),
    ("", "MX", None),
    ("", "NS", None),
    ("", "SOA", None),
    ("", "TXT", None),
    ("10", "A", None),
    ("9", "A", None),
    ("_u", "A", None),
    ("a-b", "A", None),
    ("a", "A", None),
    ("x.a", "A", None),
    ("c", "A", None),
    ("m", "A", None),
    ("m", "AAAA", None),
    ("m", "CAA", None),
    ("m", "MX", None),
    ("m", "SRV", None),
    ("m", "TXT", None),
    ("w", "A", "10"),
    ("w", "A", "9"),
    ("w", "A", "East"),
    ("w", "A", "east"),
    ("w", "A", "north"),
    ("w", "A", "west"),
    ("b.z", "A", None),
]


def full_name(name):
    return f"{name}.{ZONE}" if name else ZONE


def to_tuple(record):
    name = record["Name"].removesuffix(ZONE).removesuffix(".")
    return name, record["Type"], record.get("SetIdentifier")


def to_change(action, name, record_type, identifier):
    record = {
        "Name": full_name(name),
        "Type": record_type,
        "TTL": 60,
        "ResourceRecords": [{"Value": VALUES[record_type]}],
    }
    if identifier:
        record.update({"SetIdentifier": identifier, "Weight": 1})
    return {"Action": action, "ResourceRecordSet": record}


@pytest.fixture(name="zone")
def create_zone():
    with mock_aws():
        client = boto3.client("route53", "us-east-1")
        zone_id = client.create_hosted_zone(Name=ZONE, CallerReference=str(uuid4()))[
            "HostedZone"
        ]["Id"]
        # Created in reverse, to verify that the creation order doesn't matter
        changes = [
            to_change("CREATE", *record)
            for record in reversed(SORTED_RECORDS)
            if record[1] not in ("NS", "SOA")
        ]
        client.change_resource_record_sets(
            HostedZoneId=zone_id, ChangeBatch={"Changes": changes}
        )
        yield client, zone_id


@pytest.mark.parametrize("page_size", [1, 2, 3, 5, 7, 24, 25, 300])
def test_all_pages_are_returned_in_order(zone, page_size):
    client, zone_id = zone
    paginator = client.get_paginator("list_resource_record_sets")
    result = paginator.paginate(
        HostedZoneId=zone_id, PaginationConfig={"PageSize": page_size}
    ).build_full_result()
    assert [to_tuple(r) for r in result["ResourceRecordSets"]] == SORTED_RECORDS


@pytest.mark.parametrize(
    "start,expected_first",
    [
        pytest.param([f"c.{ZONE}"], ("c", "A", None), id="existing-name"),
        pytest.param([f"c.{ZONE[:-1]}"], ("c", "A", None), id="no-trailing-dot"),
        pytest.param([f"C.{ZONE}"], ("c", "A", None), id="uppercase"),
        pytest.param([f"b.{ZONE}"], ("c", "A", None), id="missing-name"),
        pytest.param([f"zzz.{ZONE}"], None, id="past-the-end"),
        pytest.param(["aaa.aaa."], ("", "A", None), id="before-the-zone"),
        pytest.param(["zzz.zzz."], None, id="after-the-zone"),
        pytest.param(["c"], ("", "A", None), id="bare-label"),
        pytest.param([ZONE, "SOA"], ("", "SOA", None), id="apex-type"),
        pytest.param([f"m.{ZONE}", "MX"], ("m", "MX", None), id="existing-type"),
        pytest.param([f"m.{ZONE}", "NS"], ("m", "SRV", None), id="missing-type"),
        pytest.param(
            [f"w.{ZONE}", "A", "north"], ("w", "A", "north"), id="existing-identifier"
        ),
        pytest.param(
            [f"w.{ZONE}", "A", "f"], ("w", "A", "north"), id="missing-identifier"
        ),
        pytest.param(
            [f"w.{ZONE}", "A", "zzz"], ("b.z", "A", None), id="past-last-identifier"
        ),
    ],
)
def test_start_record(zone, start, expected_first):
    client, zone_id = zone
    names = ["StartRecordName", "StartRecordType", "StartRecordIdentifier"]
    response = client.list_resource_record_sets(
        HostedZoneId=zone_id, **dict(zip(names, start, strict=False))
    )
    expected = (
        SORTED_RECORDS[SORTED_RECORDS.index(expected_first) :] if expected_first else []
    )
    assert [to_tuple(r) for r in response["ResourceRecordSets"]] == expected
    assert response["IsTruncated"] is False


def test_next_record(zone):
    client, zone_id = zone
    index = SORTED_RECORDS.index(("w", "A", "10"))
    page = client.list_resource_record_sets(HostedZoneId=zone_id, MaxItems=str(index))
    assert page["NextRecordName"] == f"w.{ZONE}"
    assert page["NextRecordType"] == "A"
    assert page["NextRecordIdentifier"] == "10"

    # The identifier is only returned if the next record has one
    page = client.list_resource_record_sets(HostedZoneId=zone_id, MaxItems="1")
    assert page["NextRecordName"] == ZONE
    assert "NextRecordIdentifier" not in page


@pytest.mark.parametrize("record", [("c", "A", None), ("w", "A", "east")])
def test_recreate_deleted_record(zone, record):
    client, zone_id = zone

    def change(action):
        client.change_resource_record_sets(
            HostedZoneId=zone_id, ChangeBatch={"Changes": [to_change(action, *record)]}
        )

    with pytest.raises(client.exceptions.InvalidChangeBatch):
        change("CREATE")
    change("DELETE")
    # Other records still exist, but this one can be created again
    change("CREATE")


def test_record_name():
    name = RecordName("X.a.example.com.")
    assert name == "x.a.example.com"
    assert name > "a.example.com."
    assert name < "c.example.com."
    assert RecordName("a-b.example.com.") < "a.example.com."
    assert "9.example.com." < RecordName("*.example.com.") < "_u.example.com."
    # The value itself is unchanged
    assert str.__eq__(name, "X.a.example.com.")


@pytest.mark.parametrize(
    "params,expected_size",
    [
        pytest.param({}, 100, id="default"),
        pytest.param({"MaxItems": "300"}, 300, id="maximum"),
        pytest.param({"MaxItems": "1000"}, 300, id="over-the-maximum"),
    ],
)
def test_page_size_limits(zone, params, expected_size):
    client, zone_id = zone
    changes = [to_change("CREATE", f"r{i:03d}", "A", None) for i in range(300)]
    client.change_resource_record_sets(
        HostedZoneId=zone_id, ChangeBatch={"Changes": changes}
    )

    page = client.list_resource_record_sets(HostedZoneId=zone_id, **params)

    assert len(page["ResourceRecordSets"]) == expected_size
    assert page["MaxItems"] == str(expected_size)
    assert page["IsTruncated"] is True
