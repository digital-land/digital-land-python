import csv
import os

import duckdb
import pytest
from digital_land.log import DatasetResourceLog, Log


def test_log_save_parquet(tmp_path_factory):
    dataset = "listed-building-outline"
    resource = "resource"
    fieldnames = ["dataset", "resource", "issue", "entry-number"]

    log = Log()
    log.dataset = dataset
    log.resource = resource
    log.fieldnames = fieldnames

    log.rows = [
        {
            "dataset": dataset,
            "resource": resource,
            "issue": "issue1",
            "entry-number": 1,
        },
        {
            "dataset": dataset,
            "resource": resource,
            "issue": "issue2",
            "entry-number": 1,
        },
    ]

    output_dir = tmp_path_factory.mktemp("output")

    log.save_parquet(output_dir)

    parquet_path = os.path.join(
        output_dir, f"dataset={dataset}/resource={resource}/{resource}.parquet"
    )
    assert os.path.isfile(parquet_path)
    conn = duckdb.connect()
    df = conn.execute(f"SELECT * FROM '{parquet_path}'").df()
    assert (set(df.iloc[0].values) - set([dataset, resource, "issue1", 1])) == set()
    assert (set(df.columns) - set(fieldnames)) == set()


def test_log_save_parquet_no_rows(tmp_path_factory):
    dataset = "listed-building-outline"
    resource = "norows"
    fieldnames = ["dataset", "resource", "issue"]

    log = Log()
    log.dataset = dataset
    log.resource = resource
    log.fieldnames = fieldnames

    output_dir = tmp_path_factory.mktemp("parquet_no_rows")

    log.save_parquet(output_dir)

    parquet_path = os.path.join(
        output_dir, f"dataset={dataset}/resource={resource}/{resource}.parquet"
    )
    assert os.path.isfile(parquet_path)
    conn = duckdb.connect()
    df = conn.execute(f"SELECT * FROM '{parquet_path}'").df()
    assert (set(df.columns) - set(fieldnames)) == set()


def test_log_save_parquet_large_int(tmp_path_factory):
    dataset = "listed-building-outline"
    resource = "resource"
    fieldnames = ["dataset", "resource", "issue", "entry-number"]

    log = Log()
    log.dataset = dataset
    log.resource = resource
    log.fieldnames = fieldnames

    log.rows = [
        {
            "dataset": dataset,
            "resource": resource,
            "issue": "issue1",
            "entry-number": 33281,
        },
    ]

    output_dir = tmp_path_factory.mktemp("output")

    log.save_parquet(output_dir)

    parquet_path = os.path.join(
        output_dir, f"dataset={dataset}/resource={resource}/{resource}.parquet"
    )
    assert os.path.isfile(parquet_path)
    conn = duckdb.connect()
    df = conn.execute(f"SELECT * FROM '{parquet_path}'").df()
    assert (set(df.iloc[0].values) - set([dataset, resource, "issue1", 33281])) == set()
    assert (set(df.columns) - set(fieldnames)) == set()


def test_log_save_parquet_non_string(tmp_path_factory):
    dataset = "listed-building-outline"
    resource = "resource"
    fieldnames = ["dataset", "resource", "issue", "value"]

    log = Log()
    log.dataset = dataset
    log.resource = resource
    log.fieldnames = fieldnames

    log.rows = [
        {
            "dataset": dataset,
            "resource": resource,
            "issue": "issue1",
            "value": 1,
        },
        {
            "dataset": dataset,
            "resource": resource,
            "issue": "issue2",
            "value": ["list", "here"],
        },
        {
            "dataset": dataset,
            "resource": resource,
            "issue": "issue3",
            "value": 1.2,
        },
        {
            "dataset": dataset,
            "resource": resource,
            "issue": "issue4",
            "value": {"python": "dict"},
        },
    ]

    output_dir = tmp_path_factory.mktemp("output")

    log.save_parquet(output_dir)

    parquet_path = os.path.join(
        output_dir, f"dataset={dataset}/resource={resource}/{resource}.parquet"
    )
    assert os.path.isfile(parquet_path)
    conn = duckdb.connect()
    df = conn.execute(f"SELECT * FROM '{parquet_path}'").df()
    print(df.iloc[1].values)
    assert (set(df.iloc[0].values) - set([dataset, resource, "issue1", "1"])) == set()
    assert (
        set(df.iloc[1].values) - set([dataset, resource, "issue2", "['list', 'here']"])
    ) == set()
    assert (set(df.iloc[2].values) - set([dataset, resource, "issue3", "1.2"])) == set()
    assert (
        set(df.iloc[3].values)
        - set([dataset, resource, "issue4", "{'python': 'dict'}"])
    ) == set()
    assert (set(df.columns) - set(fieldnames)) == set()


def _dataset_resource_log(output_hash):
    log = DatasetResourceLog(dataset="dataset", resource="resource")
    log.output_hash = output_hash
    return log


def _read_row(path):
    with open(path, newline="") as f:
        return next(csv.DictReader(f))


@pytest.mark.parametrize(
    "previous_hash, current_hash, expected",
    [
        ("abc", "abc", "false"),
        ("abc", "def", "true"),
        ("", "def", ""),
        ("abc", "", ""),
    ],
)
def test_dataset_resource_log_compares_output_hash_with_log_it_replaces(
    tmp_path, previous_hash, current_hash, expected
):
    path = tmp_path / "resource.csv"
    _dataset_resource_log(previous_hash).save(str(path))

    _dataset_resource_log(current_hash).save(str(path))

    row = _read_row(path)
    assert row["output-hash"] == current_hash
    assert row["output-changed"] == expected


def test_dataset_resource_log_output_changed_blank_without_previous_log(tmp_path):
    path = tmp_path / "resource.csv"
    _dataset_resource_log("abc").save(str(path))
    assert _read_row(path)["output-changed"] == ""


def test_dataset_resource_log_output_changed_blank_when_previous_log_has_no_hash(
    tmp_path,
):
    path = tmp_path / "resource.csv"
    path.write_text("dataset,resource,code-version\ndataset,resource,0.1\n")
    _dataset_resource_log("abc").save(str(path))
    assert _read_row(path)["output-changed"] == ""


def test_dataset_resource_log_saves_when_previous_log_unreadable(tmp_path):
    path = tmp_path / "resource.csv"
    path.write_bytes(b"\xff\xfe\x00broken")
    _dataset_resource_log("abc").save(str(path))
    row = _read_row(path)
    assert row["output-hash"] == "abc"
    assert row["output-changed"] == ""


def _keyed_log(transform_version="tv", config_hash="ch", specification_hash="sh"):
    log = DatasetResourceLog(dataset="dataset", resource="resource")
    log.transform_version = transform_version
    log.config_hash = config_hash
    log.specification_hash = specification_hash
    return log


@pytest.mark.parametrize(
    "current, expected",
    [
        ({}, "false"),
        ({"transform_version": "tv2"}, "true"),
        ({"config_hash": "ch2"}, "true"),
        ({"specification_hash": "sh2"}, "true"),
        ({"transform_version": ""}, ""),
    ],
)
def test_dataset_resource_log_compares_transform_keys_with_log_it_replaces(
    tmp_path, current, expected
):
    path = tmp_path / "resource.csv"
    _keyed_log().save(str(path))

    _keyed_log(**current).save(str(path))

    assert _read_row(path)["transform-keys-changed"] == expected


def test_dataset_resource_log_transform_keys_changed_blank_when_previous_log_has_no_transform_version(
    tmp_path,
):
    path = tmp_path / "resource.csv"
    path.write_text("dataset,resource,config-hash\ndataset,resource,ch\n")
    _keyed_log().save(str(path))
    assert _read_row(path)["transform-keys-changed"] == ""
