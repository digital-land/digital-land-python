import csv
from dataclasses import replace

import pytest

from digital_land.log import DatasetResourceLog
from digital_land.utils.dataset_resource_utils import needs_transform
from digital_land.utils.transform_keys import TransformKeys

KEYS = TransformKeys(
    code_version="0.1.1.dev273+g56715e2d2",
    config_hash="config-hash",
    specification_hash="specification-hash",
    transform_version="transform-version",
    organisation_hash="organisation-hash",
)


def write_log(dataset_resource_dir, keys):
    log = DatasetResourceLog(dataset="dataset1", resource="resource1")
    log.code_version = keys.code_version
    log.config_hash = keys.config_hash
    log.specification_hash = keys.specification_hash
    log.transform_version = keys.transform_version
    log.organisation_hash = keys.organisation_hash
    path = dataset_resource_dir / "dataset1" / "resource1.csv"
    path.parent.mkdir(parents=True)
    log.save(path)


def test_needs_transform_false_when_log_matches_keys(tmp_path):
    write_log(tmp_path, KEYS)
    assert not needs_transform(tmp_path, "dataset1", "resource1", KEYS)


def test_needs_transform_true_when_no_log(tmp_path):
    assert needs_transform(tmp_path, "dataset1", "resource1", KEYS)


@pytest.mark.parametrize(
    "key", ["transform_version", "config_hash", "specification_hash"]
)
def test_needs_transform_true_when_a_key_changes(tmp_path, key):
    write_log(tmp_path, KEYS)
    current = replace(KEYS, **{key: "changed"})
    assert needs_transform(tmp_path, "dataset1", "resource1", current)


@pytest.mark.parametrize("key", ["code_version", "organisation_hash"])
def test_needs_transform_ignores_values_that_are_not_keys(tmp_path, key):
    write_log(tmp_path, KEYS)
    current = replace(KEYS, **{key: "changed"})
    assert not needs_transform(tmp_path, "dataset1", "resource1", current)


def test_needs_transform_true_for_log_without_transform_version(tmp_path):
    path = tmp_path / "dataset1" / "resource1.csv"
    path.parent.mkdir(parents=True)
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["code-version", "config-hash", "specification-hash"])
        writer.writerow([KEYS.code_version, KEYS.config_hash, KEYS.specification_hash])
    assert needs_transform(tmp_path, "dataset1", "resource1", KEYS)
