import os
import warnings
from unittest import mock

import pytest

from moto import settings

"""
Sanity checks for interpretation of the MOTO_ECS_NEW_ARN-variable
"""


def test_default_is_true() -> None:
    assert settings.ecs_new_arn_format() is True


@pytest.mark.parametrize("value", ["TrUe", "true", "invalid", "0", "1"])
def test_anything_but_false_is_true(value: str) -> None:
    with mock.patch.dict(os.environ, {"MOTO_ECS_NEW_ARN": value}):
        assert settings.ecs_new_arn_format() is True


@pytest.mark.parametrize("value", ["False", "false", "faLse"])
def test_only_false_is_false(value: str) -> None:
    with mock.patch.dict(os.environ, {"MOTO_ECS_NEW_ARN": value}):
        assert settings.ecs_new_arn_format() is False


def test_s3_default_max_keys_is_deprecated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MOTO_S3_DEFAULT_MAX_KEYS", "5")
    with pytest.warns(DeprecationWarning, match="MOTO_S3_DEFAULT_MAX_KEYS"):
        assert settings.get_s3_default_max_keys() == 5


def test_s3_default_max_keys_does_not_warn_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MOTO_S3_DEFAULT_MAX_KEYS", raising=False)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert settings.get_s3_default_max_keys() == 1000
