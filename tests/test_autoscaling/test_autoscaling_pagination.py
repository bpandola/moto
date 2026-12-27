import boto3
import pytest

from moto import mock_aws
from tests import EXAMPLE_AMI_ID

# Deliberately not created in alphabetical order
NAMES = ["c", "a", "e", "b", "d"]


@mock_aws
@pytest.mark.parametrize("page_size", [1, 2, 3, 5, 50])
def test_all_pages_are_returned_in_order(page_size):
    client = boto3.client("autoscaling", "us-east-1")
    for name in NAMES:
        client.create_launch_configuration(
            LaunchConfigurationName=name,
            ImageId=EXAMPLE_AMI_ID,
            InstanceType="t2.micro",
        )
        client.create_auto_scaling_group(
            AutoScalingGroupName=name,
            LaunchConfigurationName=name,
            MinSize=0,
            MaxSize=0,
            AvailabilityZones=["us-east-1a"],
        )

    for operation, result_key, name_key in [
        (
            "describe_launch_configurations",
            "LaunchConfigurations",
            "LaunchConfigurationName",
        ),
        ("describe_auto_scaling_groups", "AutoScalingGroups", "AutoScalingGroupName"),
    ]:
        result = (
            client.get_paginator(operation)
            .paginate(PaginationConfig={"PageSize": page_size})
            .build_full_result()
        )
        assert [r[name_key] for r in result[result_key]] == sorted(NAMES)
