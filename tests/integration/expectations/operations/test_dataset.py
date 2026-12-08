import json
import spatialite
import sqlite3
import pytest
import pandas as pd
import requests
import urllib

from digital_land.expectations.operations.dataset import (
    check_columns,
    check_fields_required_after_plan_event,
    check_overdue_plan_events,
    check_stale_data,
    count_lpa_boundary,
    count_deleted_entities,
    duplicate_geometry_check,
    duplicate_name_check,
    fetch_active_resources_for_dataset,
    fetch_all_resources_for_dataset,
    fetch_dataset_update_frequencies,
    fetch_latest_endpoint_resources_for_dataset,
    name_is_a_code_check,
    name_is_a_placeholder_check,
    lbos_have_no_ended_date_check,
)


@pytest.fixture
def dataset_path(tmp_path):
    dataset_path = tmp_path / "test.sqlite3"

    # schemas are locked incase the spec changes
    # in the future  we may want to generalise this
    create_entity_table_sql = """
        CREATE TABLE entity (
            dataset TEXT,
            end_date TEXT,
            entity INTEGER PRIMARY KEY,
            entry_date TEXT,
            geojson JSON,
            geometry TEXT,
            json JSON,
            name TEXT,
            organisation_entity TEXT,
            point TEXT,
            prefix TEXT,
            reference TEXT,
            start_date TEXT,
            typology TEXT
        );
    """

    create_old_entity_table_sql = """
        CREATE TABLE old_entity (
            old_entity INTEGER PRIMARY KEY,
            entity INTEGER
        );
    """
    with spatialite.connect(dataset_path) as con:
        con.execute(create_entity_table_sql)
        con.execute(create_old_entity_table_sql)

    return dataset_path


# define lpa_geometry instead of lpa in the params as response is mocked
@pytest.mark.parametrize(
    "expected,geometric_relation,comparison_rule",
    [
        (1, "within", "equals_to"),
        (1, "intersects", "equals_to"),
        (0, "not_intersects", "equals_to"),
        (1, "not_intersects", "less_than"),
        (1, "within", "less_than_or_equal_to"),
        (0, "within", "greater_than"),
        (1, "within", "greater_than_or_equal_to"),
        (1, "centroid_within", "equals_to"),
    ],
)
def test_count_lpa_boundary_passes(
    expected, geometric_relation, comparison_rule, dataset_path, mocker
):
    # define parameters constant parameters that aren't parametised
    organisation_entity = 122
    lpa = "test"
    # load data into sqlite
    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": [1],
            "name": ["test1"],
            "organisation_entity": [122],
            "geometry": [
                "MULTIPOLYGON(((-0.4914554581046105 53.80708847427775,-0.5012039467692374 53.773842823566696,-0.4584064520895481 53.783669118729875,-0.4914554581046105 53.80708847427775)))"  # noqa E501
            ],
            "point": ["POINT(-0.4850078825017034 53.786407721600625)"],
        }
    )

    # mock api
    # returned geometry value
    lpa_geometry = "MULTIPOLYGON(((-0.49901924973862233 53.81622315189787,-0.5177418530633007 53.76114469621959,-0.4268378912177833 53.78454002743749,-0.49901924973862233 53.81622315189787)))"  # noqa E501
    mock_response = mocker.Mock()
    mock_response.status_code = 200
    mock_response.json.return_value = {
        "geometry": lpa_geometry,
    }

    # Mock the `requests.Session.get` method
    mocker.patch("requests.get", return_value=mock_response)

    # Initialize the APIClient and UsersAPI
    with spatialite.connect(dataset_path) as conn:
        # load data
        test_entity_data.to_sql("entity", conn, if_exists="append", index=False)
        # run expectation
        passed, message, details = count_lpa_boundary(
            conn,
            lpa=lpa,
            expected=expected,
            organisation_entity=organisation_entity,
            geometric_relation=geometric_relation,
            comparison_rule=comparison_rule,
        )

    assert (
        passed
    ), f"test expected to pass but it failed expected {details['expected']} but got {details['actual']}"
    assert message, "test should have had a message returned"
    detail_keys = ["actual", "expected"]
    for key in detail_keys:
        assert key in details, f"{key} missing from details"


def test_fetch_active_resources_for_dataset(mocker):
    mock_df = pd.DataFrame(
        {
            "organisation_entity": [101, 101, 102],
            "resource": ["resource_a", "resource_b", "resource_c"],
        }
    )
    mocker.patch("pandas.read_csv", return_value=mock_df)

    result = fetch_active_resources_for_dataset("test-dataset")

    assert result == {101: ["resource_a", "resource_b"], 102: ["resource_c"]}


def test_fetch_all_resources_for_dataset_includes_ended_resources(mocker):
    mock_df = pd.DataFrame(
        {
            "organisation_entity": [101, 101, 102],
            "resource": ["resource_a", "resource_ended", "resource_c"],
        }
    )
    mock_read_csv = mocker.patch("pandas.read_csv", return_value=mock_df)

    result = fetch_all_resources_for_dataset("test-dataset")

    assert result == {101: ["resource_a", "resource_ended"], 102: ["resource_c"]}
    assert "resource_end_date" not in mock_read_csv.call_args.args[0]


RHE_INSERT = """INSERT INTO reporting_historic_endpoints
    (organisation, pipeline, endpoint, resource, resource_end_date) VALUES (?, ?, ?, ?, ?)"""
RHE_INSERT_WITH_ENDPOINT_END_DATE = """INSERT INTO reporting_historic_endpoints
    (organisation, pipeline, endpoint, resource, resource_end_date, endpoint_end_date)
    VALUES (?, ?, ?, ?, ?, ?)"""


@pytest.fixture
def fake_datasette(mocker):
    """Answer datasette CSV queries from an in-memory reporting database, cut off at
    datasette's max_returned_rows like the real service."""
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE organisation (organisation TEXT, entity INTEGER)")
    conn.execute(
        """CREATE TABLE reporting_historic_endpoints (
            organisation TEXT, pipeline TEXT, endpoint TEXT, resource TEXT, resource_end_date TEXT,
            endpoint_end_date TEXT DEFAULT '', endpoint_entry_date TEXT DEFAULT '',
            resource_start_date TEXT DEFAULT ''
        )"""
    )

    def read_csv(url):
        sql = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)["sql"][0]
        return pd.read_sql_query(sql, conn).head(1000)

    mocker.patch("pandas.read_csv", side_effect=read_csv)
    return conn


def test_fetch_active_resources_for_dataset_ignores_rows_without_a_resource(
    fake_datasette,
):
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:LBH', 192)"
    )
    # log rows for days the endpoint returned no resource, then its active resource
    fake_datasette.executemany(
        RHE_INSERT,
        [("local-authority:LBH", "test-dataset", "endpoint_a", "", None)] * 3
        + [("local-authority:LBH", "test-dataset", "endpoint_a", "resource_a", "")],
    )

    result = fetch_active_resources_for_dataset("test-dataset")

    assert result == {192: ["resource_a"]}


def test_fetch_active_resources_for_dataset_keeps_every_active_resource_on_an_endpoint(
    fake_datasette,
):
    """
    An endpoint can have more than one resource without an end date (e.g. the day a
    new resource is collected); all of them are active, not an arbitrary one.
    """
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:WBK', 263)"
    )
    fake_datasette.executemany(
        RHE_INSERT,
        [
            ("local-authority:WBK", "test-dataset", "endpoint_a", "resource_old", ""),
            ("local-authority:WBK", "test-dataset", "endpoint_a", "resource_new", ""),
        ],
    )

    result = fetch_active_resources_for_dataset("test-dataset")

    assert result == {263: ["resource_new", "resource_old"]}


def test_fetch_active_resources_for_dataset_ignores_end_dated_endpoints(
    fake_datasette,
):
    """
    A resource on an end-dated endpoint isn't active, even if the resource itself was
    never given an end date.
    """
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:ROT', 271)"
    )
    fake_datasette.executemany(
        RHE_INSERT_WITH_ENDPOINT_END_DATE,
        [
            (
                "local-authority:ROT",
                "test-dataset",
                "endpoint_ended",
                "resource_stale",
                "",
                "2019-11-03",
            ),
            (
                "local-authority:ROT",
                "test-dataset",
                "endpoint_live",
                "resource_live",
                "",
                "",
            ),
        ],
    )

    result = fetch_active_resources_for_dataset("test-dataset")

    assert result == {271: ["resource_live"]}


def test_fetch_all_resources_for_dataset_reads_past_the_datasette_row_limit(
    fake_datasette,
):
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:LBH', 192)"
    )
    fake_datasette.executemany(
        RHE_INSERT,
        [
            (
                "local-authority:LBH",
                "test-dataset",
                "endpoint_a",
                f"resource_{i:04}",
                "2026-01-01",
            )
            for i in range(2500)
        ],
    )

    result = fetch_all_resources_for_dataset("test-dataset")

    assert len(result[192]) == 2500


def test_count_deleted_entities(dataset_path, mocker):
    """Entity with no facts in the active resource is reported as deleted."""
    organisation_entity = 109
    expected = 0

    # load data into sqlite for entity, fact_resource and fact table
    # entity 1001 has facts in the active resource; entity 1002 only has facts
    # in an ended resource previously supplied by the same organisation
    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002"],
            "name": ["test1", "test2"],
            "organisation_entity": [109, 109],
            "reference": ["ref1", "ref2"],
        }
    )

    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["036d2b946bd41", "16bf38800aafd", "fact-old"],
            "entity": ["1001", "1001", "1002"],
            "resource": ["2f7d900dd48fd02", "2f7d900dd48fd02", "res-ended"],
            "entry_number": ["1", "1", "1"],
        },
    )

    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["036d2b946bd41", "16bf38800aafd", "fact-old"],
            "entity": ["1001", "1001", "1002"],
            "field": ["name", "reference", "name"],
            "value": ["abc", "ref1", "test2"],
        }
    )

    # mock `pandas.read_csv` to return the active then all resources
    mocker.patch(
        "pandas.read_csv",
        side_effect=[
            pd.DataFrame({"resource": ["2f7d900dd48fd02"]}),
            pd.DataFrame({"resource": ["2f7d900dd48fd02", "res-ended"]}),
        ],
    )

    with spatialite.connect(dataset_path) as conn:
        # load data into required tables
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)

        # run expectation
        passed, message, details = count_deleted_entities(
            conn,
            expected=expected,
            organisation_entity=organisation_entity,
        )

    assert not passed, "expected to fail (1 deleted) but passed"
    assert message
    for key in ["actual", "expected", "entities"]:
        assert key in details, f"{key} missing from details"
    assert details["actual"] == 1
    assert "1002" in details["entities"]


def test_count_deleted_entities_none_deleted(dataset_path, mocker):
    """All entities have facts in the active resource — 0 deleted, check passes."""
    organisation_entity = 109

    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002"],
            "name": ["test1", "test2"],
            "organisation_entity": [109, 109],
            "reference": ["ref1", "ref2"],
        }
    )

    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-b"],
            "entity": ["1001", "1002"],
            "resource": ["res-active", "res-active"],
            "entry_number": ["1", "2"],
        }
    )

    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-b"],
            "entity": ["1001", "1002"],
            "field": ["name", "name"],
            "value": ["test1", "test2"],
        }
    )

    mock_df = pd.DataFrame({"resource": ["res-active"]})
    mocker.patch("pandas.read_csv", return_value=mock_df)

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)

        passed, message, details = count_deleted_entities(
            conn,
            expected=0,
            organisation_entity=organisation_entity,
        )

    assert passed, f"expected 0 deleted but got {details['actual']}"
    assert details["actual"] == 0
    assert details["entities"] == []


def test_count_deleted_entities_skips_organisation_with_no_active_resource(
    dataset_path, mocker
):
    """
    An organisation with historic resources but no active one (e.g. a failing or
    retired endpoint) is skipped rather than having every entity flagged as deleted.
    """
    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002"],
            "name": ["test1", "test2"],
            "organisation_entity": [109, 109],
            "reference": ["ref1", "ref2"],
        }
    )

    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-b"],
            "entity": ["1001", "1002"],
            "resource": ["res-ended", "res-ended"],
            "entry_number": ["1", "2"],
        }
    )

    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-b"],
            "entity": ["1001", "1002"],
            "field": ["name", "name"],
            "value": ["test1", "test2"],
        }
    )

    mock_read_csv = mocker.patch("pandas.read_csv")

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)

        passed, message, details = count_deleted_entities(
            conn,
            expected=0,
            organisation_entity=109,
            resources_cache={},
            all_resources_cache={109: ["res-ended"]},
        )

    mock_read_csv.assert_not_called()
    assert passed, f"expected to be skipped but flagged {details['entities']}"
    assert "no active resources" in message
    assert details["actual"] == 0
    assert details["entities"] == []
    assert details["failures"] == []


def test_count_deleted_entities_org_isolation(dataset_path, mocker):
    """
    Facts for a second organisation's entity in the same resource must not
    cause that entity to be counted as active for the queried organisation.

    Setup: org 109 has entities 1001 (active) and 1002 (deleted, last seen
    in an ended resource). Org 200
    has entity 2001 with a fact in the same resource. Only 1002 should be
    reported as deleted for org 109; entity 2001 must be excluded entirely.
    """
    organisation_entity = 109

    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002", "2001"],
            "name": ["org109 tree A", "org109 tree B", "org200 tree"],
            "organisation_entity": [109, 109, 200],
            "reference": ["T1", "T2", "T3"],
        }
    )

    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-x", "fact-old"],
            "entity": ["1001", "2001", "1002"],
            "resource": ["res-active", "res-active", "res-ended"],
            "entry_number": ["1", "2", "1"],
        }
    )

    # fact-a belongs to org 109's entity 1001; fact-x belongs to org 200's entity 2001
    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-x", "fact-old"],
            "entity": ["1001", "2001", "1002"],
            "field": ["name", "name", "name"],
            "value": ["org109 tree A", "org200 tree", "org109 tree B"],
        }
    )

    mocker.patch(
        "pandas.read_csv",
        side_effect=[
            pd.DataFrame({"resource": ["res-active"]}),
            pd.DataFrame({"resource": ["res-active", "res-ended"]}),
        ],
    )

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)

        passed, message, details = count_deleted_entities(
            conn,
            expected=1,
            organisation_entity=organisation_entity,
        )

    assert passed, (
        f"expected exactly 1 deleted entity (1002) but got {details['actual']}: "
        f"{details['entities']}"
    )
    assert details["actual"] == 1
    assert "1002" in details["entities"]
    assert "2001" not in details["entities"]


@pytest.mark.parametrize(
    "organisation_entity, expected_deleted",
    [(61, []), (304, ["3002"])],
)
def test_count_deleted_entities_shared_resource_with_same_references(
    dataset_path, organisation_entity, expected_deleted
):
    """
    Organisations sharing a resource (e.g. a joint plan published by BRO and SNO)
    each have their own entity for the same reference. Every organisation's
    entities in the shared resource must count as active, not just one per reference.

    Setup: org 61 and org 304 share res-shared, each with an entity for REF-A and
    REF-B. Org 304 also has 3002, last seen in an ended resource, so is deleted.
    """
    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002", "3001", "3003", "3002"],
            "name": ["BRO A", "BRO B", "SNO A", "SNO B", "SNO old"],
            "organisation_entity": [61, 61, 304, 304, 304],
            "reference": ["REF-A", "REF-B", "REF-A", "REF-B", "REF-OLD"],
        }
    )

    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-1", "fact-2", "fact-3", "fact-4", "fact-5"],
            "entity": ["1001", "1002", "3001", "3003", "3002"],
            "resource": [
                "res-shared",
                "res-shared",
                "res-shared",
                "res-shared",
                "res-ended",
            ],
            "entry_number": ["1", "2", "1", "2", "1"],
        }
    )

    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-1", "fact-2", "fact-3", "fact-4", "fact-5"],
            "entity": ["1001", "1002", "3001", "3003", "3002"],
            "field": ["reference", "reference", "reference", "reference", "reference"],
            "value": ["REF-A", "REF-B", "REF-A", "REF-B", "REF-OLD"],
        }
    )

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)

        passed, _, details = count_deleted_entities(
            conn,
            expected=0,
            organisation_entity=organisation_entity,
            resources_cache={61: ["res-shared"], 304: ["res-shared"]},
            all_resources_cache={61: ["res-shared"], 304: ["res-shared", "res-ended"]},
        )

    assert details["entities"] == expected_deleted
    assert passed == (expected_deleted == [])


def test_count_deleted_entities_ignores_entities_supplied_by_another_organisation(
    dataset_path, mocker
):
    """
    Entities assigned to an organisation but only ever supplied by another
    organisation (e.g. MHCLG seeded plan-timetable data for an LPA) were never
    in the organisation's own resources, so must not be reported as deleted.

    Setup: org 109 has entity 1001 (active), 1002 (deleted, last seen in an
    ended org 109 resource) and 1003 (only supplied in another organisation's
    resource). Only 1002 should be reported as deleted.
    """
    organisation_entity = 109

    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002", "1003"],
            "name": ["test1", "test2", "test3"],
            "organisation_entity": [109, 109, 109],
            "reference": ["ref1", "ref2", "ref3"],
        }
    )

    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-b", "fact-c"],
            "entity": ["1001", "1002", "1003"],
            "resource": ["res-active", "res-ended", "res-other-org"],
            "entry_number": ["1", "1", "1"],
        }
    )

    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["fact-a", "fact-b", "fact-c"],
            "entity": ["1001", "1002", "1003"],
            "field": ["name", "name", "name"],
            "value": ["test1", "test2", "test3"],
        }
    )

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)

        passed, _, details = count_deleted_entities(
            conn,
            expected=0,
            organisation_entity=organisation_entity,
            resources_cache={109: ["res-active"]},
            all_resources_cache={109: ["res-active", "res-ended"]},
        )

    assert not passed
    assert details["actual"] == 1
    assert details["entities"] == ["1002"]


def test_count_deleted_entities_uses_cache_instead_of_http(dataset_path, mocker):
    organisation_entity = 109
    expected = 0

    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002"],
            "name": ["test1", "test2"],
            "organisation_entity": [109, 109],
            "reference": ["ref1", "ref2"],
        }
    )
    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["036d2b946bd41", "16bf38800aafd", "fact-old"],
            "entity": ["1001", "1001", "1002"],
            "resource": ["2f7d900dd48fd02", "2f7d900dd48fd02", "res-ended"],
            "entry_number": ["1", "1", "1"],
        }
    )
    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["036d2b946bd41", "16bf38800aafd", "fact-old"],
            "entity": ["1001", "1001", "1002"],
            "field": ["name", "reference", "name"],
            "value": ["abc", "ref1", "test2"],
        }
    )

    mock_read_csv = mocker.patch("pandas.read_csv")
    resources_cache = {109: ["2f7d900dd48fd02"]}
    all_resources_cache = {109: ["2f7d900dd48fd02", "res-ended"]}

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)

        passed, _, details = count_deleted_entities(
            conn,
            expected=expected,
            organisation_entity=organisation_entity,
            resources_cache=resources_cache,
            all_resources_cache=all_resources_cache,
        )

    mock_read_csv.assert_not_called()
    assert not passed
    assert "1002" in details["entities"]


def test_check_columns(dataset_path):
    expected = {
        "entity": [
            "dataset",
            "end_date",
            "entity",
            "entry_date",
            "geojson",
            "geometry",
            "json",
            "name",
            "organisation_entity",
            "point",
            "prefix",
            "reference",
            "start_date",
            "typology",
        ],
        "old_entity": ["old_entity", "entity"],
    }

    with sqlite3.connect(dataset_path) as conn:
        result, message, details = check_columns(conn.cursor(), expected)

        assert result
        assert "2 out of 2 tables had expected columns" in message

        assert details[0]["table"] == "entity"
        assert any(x in details[0]["actual"] for x in expected["entity"])
        assert any(x in details[0]["expected"] for x in expected["entity"])


def test_check_columns_failure(dataset_path):
    expected = {
        "entity": [
            "missing",
            "columns",
            "dataset",
            "end_date",
            "entity",
            "entry_date",
            "geojson",
            "geometry",
            "json",
            "name",
            "organisation_entity",
            "point",
            "prefix",
            "reference",
            "start_date",
            "typology",
        ],
        "old_entity": ["old_entity", "entity"],
    }

    with sqlite3.connect(dataset_path) as conn:
        result, message, details = check_columns(conn.cursor(), expected)
        assert not result
        assert "1 out of 2 tables had expected columns" in message
        assert not details[0]["success"]
        assert "missing" in details[0]["missing"]
        assert "columns" in details[0]["missing"]


def test_duplicate_geometry_check(dataset_path):
    # Add overlapping geometries to db
    with spatialite.connect(dataset_path) as conn:
        # add dummy data
        rows = [
            {
                "entity": 1,
                "geometry": "POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))",
                "organisation_entity": 100,
            },
            {
                "entity": 2,
                "geometry": "POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))",
                "organisation_entity": 101,
            },  # exact geom match to first entity - complete match
            {
                "entity": 3,
                "geometry": "POLYGON((0.5 0.5, 0.5 1.5, 1.5 1.5, 1.5 0.5, 0.5 0.5))",
                "organisation_entity": 102,
            },  # fully encompassed by first entity - one way match
            {
                "entity": 4,
                "geometry": "POLYGON((1 1, 1 3, 3 3, 3 1, 1 1))",
                "organisation_entity": 103,
            },
        ]  # mid section overlap - not enough to trigger overlap
        for row in rows:
            conn.execute(
                "INSERT INTO entity (entity, geometry, organisation_entity) VALUES (?, ?, ?)",
                (row["entity"], row["geometry"], row["organisation_entity"]),
            )
        conn.commit()

    # Now run operation
    result, message, details = duplicate_geometry_check(conn, "geometry")
    conn.close()

    assert not result
    assert (
        message
        == "There are 1 complete matches, 2 single matches and 3 any matches in the dataset"
    )
    assert details["actual"] == 6
    assert details["expected"] == 0

    assert details["complete_matches"][0]["entity_a"] == 1
    assert details["complete_matches"][0]["entity_b"] == 2
    assert details["complete_matches"][0]["organisation_entity_a"] == 100
    assert details["complete_matches"][0]["organisation_entity_b"] == 101

    assert details["single_matches"][1]["entity_a"] == 2
    assert details["single_matches"][1]["entity_b"] == 3
    assert details["single_matches"][1]["organisation_entity_a"] == 101
    assert details["single_matches"][1]["organisation_entity_b"] == 102

    # entity 4 has partial overlap with entities 1, 2 and 3 - flagged as any_match only
    assert not any(
        row["entity_a"] == 4 or row["entity_b"] == 4
        for row in details["complete_matches"]
    )
    assert not any(
        row["entity_a"] == 4 or row["entity_b"] == 4
        for row in details["single_matches"]
    )
    assert any(
        row["entity_a"] == 4 or row["entity_b"] == 4 for row in details["any_matches"]
    )


def test_duplicate_geometry_check_point(dataset_path):
    # Add overlapping geometries to db
    with spatialite.connect(dataset_path) as conn:
        # add dummy data
        rows = [
            {
                "entity": 1,
                "point": "POINT(1 1)",
                "organisation_entity": 100,
            },
            {
                "entity": 2,
                "point": "POINT(1 1)",  # duplicate point should flag
                "organisation_entity": 101,
            },
            {
                "entity": 3,
                "point": "POINT(1 2)",
                "organisation_entity": 102,
            },
        ]
        for row in rows:
            conn.execute(
                "INSERT INTO entity (entity, point, organisation_entity) VALUES (?, ?, ?)",
                (row["entity"], row["point"], row["organisation_entity"]),
            )
        conn.commit()

    # Now run operation
    result, message, details = duplicate_geometry_check(conn, "point")
    conn.close()

    assert not result

    assert message == "There are 1 complete matches in the dataset"

    assert details["actual"] == 1
    assert details["expected"] == 0
    assert details["complete_matches"][0]["entity_a"] == 1
    assert details["complete_matches"][0]["entity_b"] == 2
    assert details["complete_matches"][0]["organisation_entity_a"] == 100
    assert details["complete_matches"][0]["organisation_entity_b"] == 101


def test_duplicate_geometry_check_no_dupes(dataset_path):
    # Add overlapping geometries to db
    with spatialite.connect(dataset_path) as conn:
        # add dummy data
        rows = [
            {
                "entity": 1,
                "geometry": "POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))",
                "organisation_entity": 100,
            },
            {
                "entity": 4,
                "geometry": "POLYGON((3 3, 3 5, 5 5, 5 3, 3 3))",  # no overlap with entity 1
                "organisation_entity": 103,
            },
        ]
        for row in rows:
            conn.execute(
                "INSERT INTO entity (entity, geometry, organisation_entity) VALUES (?, ?, ?)",
                (row["entity"], row["geometry"], row["organisation_entity"]),
            )
        conn.commit()

    # Now run operation
    result, message, details = duplicate_geometry_check(conn, "geometry")
    conn.close()

    assert result
    assert message == "There are no duplicate geometries/points in the dataset"
    assert not details["complete_matches"]
    assert not details["single_matches"]
    assert not details["any_matches"]
    assert details["actual"] == 0
    assert details["expected"] == 0


def test_duplicate_geometry_check_overlapping_bounding_boxes_only(dataset_path):
    # The two triangles share a bounding box but do not touch, so the spatial index
    # offers them as a candidate pair and the exact intersection test must reject it
    with spatialite.connect(dataset_path) as conn:
        rows = [
            {
                "entity": 1,
                "geometry": "POLYGON((0 0, 2 0, 0 2, 0 0))",
                "organisation_entity": 100,
            },
            {
                "entity": 2,
                "geometry": "POLYGON((2 0.1, 2 2, 0.1 2, 2 0.1))",
                "organisation_entity": 101,
            },
        ]
        for row in rows:
            conn.execute(
                "INSERT INTO entity (entity, geometry, organisation_entity) VALUES (?, ?, ?)",
                (row["entity"], row["geometry"], row["organisation_entity"]),
            )
        conn.commit()

    result, message, details = duplicate_geometry_check(conn, "geometry")
    conn.close()

    assert result
    assert not details["any_matches"]


def test_duplicate_geometry_check_point_near_but_not_equal(dataset_path):
    # The spatial index stores coordinates at lower precision, so these points share
    # an index entry; they are not the same point and must not be flagged
    with spatialite.connect(dataset_path) as conn:
        rows = [
            {
                "entity": 1,
                "point": "POINT(-1.5000001 52.5000001)",
                "organisation_entity": 100,
            },
            {
                "entity": 2,
                "point": "POINT(-1.5000002 52.5000002)",
                "organisation_entity": 101,
            },
        ]
        for row in rows:
            conn.execute(
                "INSERT INTO entity (entity, point, organisation_entity) VALUES (?, ?, ?)",
                (row["entity"], row["point"], row["organisation_entity"]),
            )
        conn.commit()

    result, message, details = duplicate_geometry_check(conn, "point")
    conn.close()

    assert result
    assert not details["complete_matches"]


@pytest.mark.parametrize(
    "spatial_field,wkt",
    [
        ("geometry", "POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))"),
        ("point", "POINT(0 0)"),
    ],
)
def test_duplicate_geometry_check_searches_spatial_index_by_bounding_box(
    dataset_path, spatial_field, wkt
):
    # The spatial index must be searched with each entity's bounding box; a scan of
    # the index with no constraint compares every pair of entities in the dataset
    with spatialite.connect(dataset_path) as conn:
        conn.execute(
            f"INSERT INTO entity (entity, {spatial_field}, organisation_entity) VALUES (1, ?, 100)",
            (wkt,),
        )
        conn.commit()

    queries = []
    conn.set_trace_callback(queries.append)
    duplicate_geometry_check(conn, spatial_field)
    conn.set_trace_callback(None)

    query = next(q for q in queries if "FROM entity_spatial a" in q)
    plan = [row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + query)]
    conn.close()

    index_scans = [step for step in plan if "VIRTUAL TABLE INDEX" in step]
    assert index_scans
    assert not [step for step in index_scans if step.endswith(":")], plan


@pytest.fixture
def plan_timetable_path(tmp_path):
    """a minimal built plan-timetable sqlite, matching the dataset entity schema"""
    plan_timetable_path = tmp_path / "plan-timetable.sqlite3"
    with spatialite.connect(plan_timetable_path) as con:
        con.execute(
            """
            CREATE TABLE entity (
                entity INTEGER PRIMARY KEY,
                json JSON,
                reference TEXT
            );
        """
        )
        rows = [
            # consultation started in the past, this plan is gated on
            (1, "started-plan", "proposed-plan-consultation-start", "2024-12-12"),
            # a duplicate row for the same event, the earliest date should win
            (2, "started-plan", "proposed-plan-consultation-start", "2025-01-30"),
            # consultation only planned, no actual-date, so not gated on
            (3, "future-plan", "proposed-plan-consultation-start", ""),
            # a different event which must not open the gate
            (4, "other-event-plan", "scoping-consultation-start", "2020-01-01"),
        ]
        for entity, plan, plan_event, actual_date in rows:
            con.execute(
                "INSERT INTO entity (entity, json, reference) VALUES (?, ?, ?)",
                (
                    entity,
                    json.dumps(
                        {
                            "plan": plan,
                            "plan-event": plan_event,
                            "actual-date": actual_date,
                        }
                    ),
                    f"{plan}-{plan_event}",
                ),
            )
    return plan_timetable_path


def test_check_fields_required_after_plan_event(dataset_path, plan_timetable_path):
    plans = [
        # past consultation start with a blank field, should be flagged
        (1, "started-plan", {"organisations": "local-authority:EXE"}),
        # past consultation start but populated, should not be flagged
        (2, "started-plan-complete", {"organisations": "local-authority:ARU"}),
        # not yet consulted, blank is fine, should not be flagged
        (3, "future-plan", {"organisations": "local-authority:CMD"}),
        # wrong event, blank is fine, should not be flagged
        (4, "other-event-plan", {"organisations": "local-authority:ISL"}),
    ]
    with spatialite.connect(dataset_path) as con:
        for entity, reference, fields in plans:
            if reference == "started-plan-complete":
                fields = {**fields, "period-end-date": "2042-01-01"}
            con.execute(
                "INSERT INTO entity (entity, reference, organisation_entity, json)"
                " VALUES (?, ?, ?, ?)",
                (entity, reference, str(entity), json.dumps(fields)),
            )

    # started-plan-complete has no timetable row, give it one that has started
    with spatialite.connect(plan_timetable_path) as con:
        con.execute(
            "INSERT INTO entity (entity, json, reference) VALUES (?, ?, ?)",
            (
                5,
                json.dumps(
                    {
                        "plan": "started-plan-complete",
                        "plan-event": "proposed-plan-consultation-start",
                        "actual-date": "2024-01-01",
                    }
                ),
                "started-plan-complete-proposed-plan-consultation-start",
            ),
        )

    with spatialite.connect(dataset_path) as con:
        passed, message, details = check_fields_required_after_plan_event(
            conn=con,
            fields=["period-end-date"],
            plan_timetable_path=plan_timetable_path,
            today="2026-08-10",
        )

    assert not passed, message
    assert details["plans_past_event"] == 2
    assert details["failures"] == [
        {
            "organisation": "local-authority:EXE",
            "organisation_entity": "1",
            "reference": "started-plan",
            "field": "period-end-date",
            "actual-date": "2024-12-12",
        }
    ]


def test_check_fields_required_after_plan_event_missing_timetable(
    dataset_path, tmp_path
):
    """a missing artifact must skip the check, never fail the build"""
    with spatialite.connect(dataset_path) as con:
        passed, message, details = check_fields_required_after_plan_event(
            conn=con,
            fields=["period-end-date"],
            plan_timetable_path=tmp_path / "does-not-exist.sqlite3",
        )

    assert passed
    assert details["skipped"] is True
    assert "check skipped" in message


def test_check_fields_required_after_plan_event_null_value(
    dataset_path, plan_timetable_path
):
    """an explicit null must count as missing, not as populated"""
    with spatialite.connect(dataset_path) as con:
        con.execute(
            "INSERT INTO entity (entity, reference, organisation_entity, json)"
            " VALUES (?, ?, ?, ?)",
            (
                1,
                "started-plan",
                "1",
                json.dumps({"organisations": None, "period-end-date": None}),
            ),
        )

    with spatialite.connect(dataset_path) as con:
        passed, message, details = check_fields_required_after_plan_event(
            conn=con,
            fields=["period-end-date"],
            plan_timetable_path=plan_timetable_path,
            today="2026-08-10",
        )

    assert not passed, message
    assert details["failures"] == [
        {
            "organisation": "",
            "organisation_entity": "1",
            "reference": "started-plan",
            "field": "period-end-date",
            "actual-date": "2024-12-12",
        }
    ]


def _insert_timetable_rows(dataset_path, rows):
    """insert plan-timetable entities, numbering them in the order given"""
    with spatialite.connect(dataset_path) as con:
        for entity, (reference, organisation_entity, end_date, fields) in enumerate(
            rows, start=1
        ):
            con.execute(
                "INSERT INTO entity"
                " (entity, reference, organisation_entity, end_date, json)"
                " VALUES (?, ?, ?, ?, ?)",
                (
                    entity,
                    reference,
                    organisation_entity,
                    end_date,
                    json.dumps({"plan": "plan-1", **fields}),
                ),
            )


def _timetable_fields(event_date=None, actual_date=None, plan_event="adopted"):
    """build an entity's json fields, leaving out any date which isn't given"""
    fields = {"plan-event": plan_event}
    if event_date is not None:
        fields["event-date"] = event_date
    if actual_date is not None:
        fields["actual-date"] = actual_date
    return fields


def test_check_overdue_plan_events(dataset_path):
    """only rows in scope with no actual-date past the grace period are flagged"""
    _insert_timetable_rows(
        dataset_path,
        [
            # event-date has passed the grace period, should be flagged
            ("overdue", "1", None, _timetable_fields("2026-06-01")),
            # an explicit blank actual-date is treated the same as no actual-date
            ("blank", "1", None, _timetable_fields("2026-06-01", "")),
            # actual-date provided, should not be flagged
            ("updated", "1", None, _timetable_fields("2026-06-01", "2026-06-02")),
            # event-date in the future, should not be flagged
            ("future", "1", None, _timetable_fields("2026-12-01")),
            # no event-date, nothing to be overdue against
            ("undated", "1", None, _timetable_fields()),
            # event-date before the earliest date, should not be flagged
            ("too-early", "1", None, _timetable_fields("2026-03-01")),
            # first day in range, should be flagged
            ("earliest", "1", None, _timetable_fields("2026-03-02")),
            # a plan event which is not being checked, should not be flagged
            (
                "other-event",
                "1",
                None,
                _timetable_fields("2026-06-01", plan_event="withdrawn"),
            ),
            # removed from the timetable, should not be flagged
            ("ended", "1", "2026-07-01", _timetable_fields("2026-06-01")),
        ],
    )

    with spatialite.connect(dataset_path) as con:
        passed, message, details = check_overdue_plan_events(
            conn=con,
            plan_events=["adopted"],
            earliest_event_date="2026-03-02",
            today="2026-11-06",
        )

    assert not passed, message
    assert details["field"] == "actual-date"
    assert details["actual"] == 3
    assert [failure["reference"] for failure in details["failures"]] == [
        "blank",
        "earliest",
        "overdue",
    ]
    assert details["failures"][2] == {
        "organisation_entity": "1",
        "reference": "overdue",
        "plan": "plan-1",
        "plan-event": "adopted",
        "event-date": "2026-06-01",
    }


@pytest.mark.parametrize(
    "event_date,grace_days,is_overdue",
    [
        ("2026-10-29", 7, True),
        # exactly on the grace period, the LPA still has until the end of the day
        ("2026-10-30", 7, False),
        ("2026-11-05", 7, False),
        ("2026-11-05", 0, True),
        ("2026-11-06", 0, False),
    ],
)
def test_check_overdue_plan_events_grace_period(
    dataset_path, event_date, grace_days, is_overdue
):
    _insert_timetable_rows(
        dataset_path, [("event", "1", None, _timetable_fields(event_date))]
    )

    with spatialite.connect(dataset_path) as con:
        passed, _, details = check_overdue_plan_events(
            conn=con,
            plan_events=["adopted"],
            earliest_event_date="2026-03-02",
            grace_days=grace_days,
            today="2026-11-06",
        )

    assert passed is not is_overdue
    assert details["actual"] == int(is_overdue)


def test_check_overdue_plan_events_joint_plan(dataset_path):
    """each authority must update its own row, even if another already has"""
    _insert_timetable_rows(
        dataset_path,
        [
            ("joint", "1", None, _timetable_fields("2026-06-01", "2026-06-01")),
            ("joint", "2", None, _timetable_fields("2026-06-01")),
            ("joint", "3", None, _timetable_fields("2026-06-01")),
        ],
    )

    with spatialite.connect(dataset_path) as con:
        _, _, details = check_overdue_plan_events(
            conn=con,
            plan_events=["adopted"],
            earliest_event_date="2026-03-02",
            today="2026-11-06",
        )

    assert [failure["organisation_entity"] for failure in details["failures"]] == [
        "2",
        "3",
    ]


def test_check_overdue_plan_events_passes_with_no_overdue_rows(dataset_path):
    _insert_timetable_rows(
        dataset_path,
        [("updated", "1", None, _timetable_fields("2026-06-01", "2026-06-02"))],
    )

    with spatialite.connect(dataset_path) as con:
        passed, _, details = check_overdue_plan_events(
            conn=con,
            plan_events=["adopted"],
            earliest_event_date="2026-03-02",
            today="2026-11-06",
        )

    assert passed
    assert details["failures"] == []


def test_check_overdue_plan_events_requires_plan_events(dataset_path):
    with spatialite.connect(dataset_path) as con:
        with pytest.raises(ValueError):
            check_overdue_plan_events(
                conn=con, plan_events=[], earliest_event_date="2026-03-02"
            )


def test_check_overdue_plan_events_rejects_empty_string(dataset_path):
    """an empty string must raise, not become a plan event which matches nothing"""
    with spatialite.connect(dataset_path) as con:
        with pytest.raises(ValueError):
            check_overdue_plan_events(
                conn=con, plan_events="", earliest_event_date="2026-03-02"
            )


def test_check_overdue_plan_events_single_string(dataset_path):
    """a single plan event given as a string is checked, not split into characters"""
    _insert_timetable_rows(
        dataset_path, [("overdue", "1", None, _timetable_fields("2026-06-01"))]
    )

    with spatialite.connect(dataset_path) as con:
        passed, _, details = check_overdue_plan_events(
            conn=con,
            plan_events="adopted",
            earliest_event_date="2026-03-02",
            today="2026-11-06",
        )

    assert not passed
    assert details["actual"] == 1


def test_name_is_a_code_check(dataset_path):
    entities = [
        # bare codes, should be flagged
        (1, "A4D-59", "59", "600001", "local-authority:EXE"),
        (2, "CA-3B", "3B", "600002", "local-authority:ARU"),
        (3, "LBO-802", "11/802", "600002", "local-authority:ARU"),
        # descriptive names, should not be flagged
        (4, "CA-WYM", "Wymondham Conservation Area", "600001", "local-authority:EXE"),
        (5, "LBO-GOODGE", "56, GOODGE STREET", "600002", "local-authority:ARU"),
        # no digit, should not be flagged - this is what the lookahead is for
        (6, "CA-NAP", "Napsbury", "600001", "local-authority:EXE"),
        # over 20 characters, should not be flagged
        (7, "CA-LONG", "123456789012345678901", "600001", "local-authority:EXE"),
        # blank, belongs to the missing values issue not this check
        (8, "CA-BLANK", "", "600001", "local-authority:EXE"),
    ]
    with spatialite.connect(dataset_path) as con:
        for entity, reference, name, organisation_entity, _organisation in entities:
            con.execute(
                "INSERT INTO entity (entity, reference, name, organisation_entity)"
                " VALUES (?, ?, ?, ?)",
                (entity, reference, name, organisation_entity),
            )

    with spatialite.connect(dataset_path) as con:
        passed, message, details = name_is_a_code_check(conn=con)

    assert not passed, message
    assert details["actual"] == 3
    assert details["expected"] == 0
    assert details["field"] == "name"
    assert details["failures"] == [
        {
            "organisation_entity": "600001",
            "entity": 1,
            "reference": "A4D-59",
            "name": "59",
        },
        {
            "organisation_entity": "600002",
            "entity": 2,
            "reference": "CA-3B",
            "name": "3B",
        },
        {
            "organisation_entity": "600002",
            "entity": 3,
            "reference": "LBO-802",
            "name": "11/802",
        },
    ]


def test_name_is_a_code_check_all_descriptive(dataset_path):
    with spatialite.connect(dataset_path) as con:
        con.execute(
            "INSERT INTO entity (entity, reference, name, organisation_entity)"
            " VALUES (?, ?, ?, ?)",
            (1, "CA-WYM", "Wymondham Conservation Area", "600001"),
        )

    with spatialite.connect(dataset_path) as con:
        passed, message, details = name_is_a_code_check(conn=con)

    assert passed, message
    assert details["failures"] == []
    assert details["actual"] == 0


@pytest.fixture
def listed_building_path(tmp_path):
    """a minimal built listed-building sqlite, standing in for the Historic England
    dataset fetched during assemble"""
    listed_building_path = tmp_path / "listed-building.sqlite3"
    with spatialite.connect(listed_building_path) as con:
        con.execute(
            """
            CREATE TABLE entity (
                entity INTEGER PRIMARY KEY,
                name TEXT,
                reference TEXT
            );
        """
        )
        con.executemany(
            "INSERT INTO entity (entity, name, reference) VALUES (?, ?, ?)",
            [
                (900001, "33, 37 AND 39, BAYFORD GREEN", "1234567"),
                (900002, "NORTH LODGE", "2222222"),
                # the listed-building name is itself boilerplate, so there is nothing
                # better to offer and the outline row must not be flagged
                (900003, "No name for this Entry", "3333333"),
                # a blank name is no use either
                (900004, "", "4444444"),
            ],
        )
    return listed_building_path


def _insert_outline(con, entity, reference, name, organisation_entity, listed_building):
    """listed-building is not a core entity column, so it goes in the json blob"""
    con.execute(
        "INSERT INTO entity (entity, reference, name, organisation_entity, json)"
        " VALUES (?, ?, ?, ?, ?)",
        (
            entity,
            reference,
            name,
            organisation_entity,
            json.dumps({"listed-building": listed_building} if listed_building else {}),
        ),
    )


def test_name_is_a_placeholder_check(dataset_path, listed_building_path):
    entities = [
        # placeholder with a real listed-building name, should be flagged
        (1, "LBO-A", "No name for this Entry", "600001", "1234567"),
        # same placeholder in a different case and spacing, should still be flagged
        (2, "LBO-B", "  no   NAME for this ENTRY  ", "600002", "2222222"),
        # a real name appending locating detail, legitimate and not flagged
        (
            3,
            "LBO-C",
            "NORTH LODGE - B1318 (EAST SIDE) GOSFORTH PARK",
            "600001",
            "2222222",
        ),
        # listed-building name is itself a placeholder, nothing better to suggest
        (4, "LBO-D", "No name for this Entry", "600001", "3333333"),
        # listed-building name is blank
        (5, "LBO-E", "No name for this Entry", "600001", "4444444"),
        # listed-building reference matches no record
        (6, "LBO-F", "No name for this Entry", "600001", "9999999"),
        # no listed-building reference at all
        (7, "LBO-G", "No name for this Entry", "600001", None),
        # blank, belongs to the missing values issue not this check
        (8, "LBO-H", "", "600001", "1234567"),
        # contains placeholder-ish words but is a real name, must not substring match
        (9, "LBO-I", "A building with no name plate", "600001", "1234567"),
    ]
    with spatialite.connect(dataset_path) as con:
        for row in entities:
            _insert_outline(con, *row)

    with spatialite.connect(dataset_path) as con:
        passed, message, details = name_is_a_placeholder_check(
            conn=con, listed_building_path=listed_building_path
        )

    assert not passed, message
    assert details["actual"] == 2
    assert details["expected"] == 0
    assert details["field"] == "name"
    assert details["failures"] == [
        {
            "organisation_entity": "600001",
            "entity": 1,
            "reference": "LBO-A",
            "name": "No name for this Entry",
            "listed_building_name": "33, 37 AND 39, BAYFORD GREEN",
        },
        {
            "organisation_entity": "600002",
            "entity": 2,
            "reference": "LBO-B",
            "name": "  no   NAME for this ENTRY  ",
            "listed_building_name": "NORTH LODGE",
        },
    ]


def test_name_is_a_placeholder_check_all_real_names(dataset_path, listed_building_path):
    with spatialite.connect(dataset_path) as con:
        _insert_outline(con, 1, "LBO-C", "NORTH LODGE", "600001", "2222222")

    with spatialite.connect(dataset_path) as con:
        passed, message, details = name_is_a_placeholder_check(
            conn=con, listed_building_path=listed_building_path
        )

    assert passed, message
    assert details["failures"] == []
    assert details["actual"] == 0


def test_name_is_a_placeholder_check_missing_artifact(dataset_path, tmp_path):
    """a missing artifact must skip the check, never fail the build"""
    with spatialite.connect(dataset_path) as con:
        passed, message, details = name_is_a_placeholder_check(
            conn=con,
            listed_building_path=tmp_path / "does-not-exist.sqlite3",
        )

    assert passed
    assert details["skipped"] is True
    assert "check skipped" in message


def test_name_is_a_placeholder_check_placeholders_from_config(
    dataset_path, listed_building_path
):
    """the list is overridable from the parameters cell, so new boilerplate spotted in
    the data can be added without a code release"""
    with spatialite.connect(dataset_path) as con:
        _insert_outline(con, 1, "LBO-J", "No given name", "600001", "1234567")

    with spatialite.connect(dataset_path) as con:
        # not in the default list, so nothing is flagged
        passed, _message, _details = name_is_a_placeholder_check(
            conn=con, listed_building_path=listed_building_path
        )
        assert passed

        passed, _message, details = name_is_a_placeholder_check(
            conn=con,
            listed_building_path=listed_building_path,
            placeholders=["No given name"],
        )

    assert not passed
    assert [failure["name"] for failure in details["failures"]] == ["No given name"]


def test_name_is_a_placeholder_check_single_string_placeholder(
    dataset_path, listed_building_path
):
    """a bare string in config must be treated as one placeholder rather than iterated
    as characters, which would match any single character name"""
    with spatialite.connect(dataset_path) as con:
        _insert_outline(con, 1, "LBO-J", "No given name", "600001", "1234567")
        _insert_outline(con, 2, "LBO-K", "N", "600001", "2222222")

    with spatialite.connect(dataset_path) as con:
        passed, _message, details = name_is_a_placeholder_check(
            conn=con,
            listed_building_path=listed_building_path,
            placeholders="No given name",
        )

    assert not passed
    assert [failure["reference"] for failure in details["failures"]] == ["LBO-J"]


def _insert_named(con, entity, reference, name, organisation_entity, dataset=None):
    con.execute(
        "INSERT INTO entity (entity, reference, name, organisation_entity, dataset)"
        " VALUES (?, ?, ?, ?, ?)",
        (entity, reference, name, organisation_entity, dataset),
    )


def test_duplicate_name_check(dataset_path):
    entities = [
        # same name twice in one org, should be flagged
        (1, "A4D-1", "Site allocation NSP30", "600001"),
        (2, "A4D-2", "Site allocation NSP30", "600001"),
        # three in one org, should be flagged with a count of 3
        (3, "A4D-3", "District Centre related A4D", "600001"),
        (4, "A4D-4", "District Centre related A4D", "600001"),
        (5, "A4D-5", "District Centre related A4D", "600001"),
        # used once, should not be flagged
        (6, "A4D-6", "Queen's Park", "600001"),
    ]
    with spatialite.connect(dataset_path) as con:
        for entity, reference, name, organisation_entity in entities:
            _insert_named(con, entity, reference, name, organisation_entity)

    with spatialite.connect(dataset_path) as con:
        passed, message, details = duplicate_name_check(conn=con)

    assert not passed, message
    assert details["actual"] == 2
    assert details["expected"] == 0
    assert details["field"] == "name"
    # sorted by organisation then count descending, so the group of 3 comes first
    assert details["failures"] == [
        {
            "organisation_entity": "600001",
            "name": "District Centre related A4D",
            "count": 3,
            "entities": [3, 4, 5],
            "references": ["A4D-3", "A4D-4", "A4D-5"],
        },
        {
            "organisation_entity": "600001",
            "name": "Site allocation NSP30",
            "count": 2,
            "entities": [1, 2],
            "references": ["A4D-1", "A4D-2"],
        },
    ]


def test_duplicate_name_check_is_scoped_per_organisation(dataset_path):
    """the same name in two authorities is coincidence, not a defect neither can fix"""
    with spatialite.connect(dataset_path) as con:
        _insert_named(con, 1, "CA-1", "City Centre", "600001")
        _insert_named(con, 2, "CA-2", "City Centre", "600002")
        _insert_named(con, 3, "CA-3", "City Centre", "600003")

    with spatialite.connect(dataset_path) as con:
        passed, message, details = duplicate_name_check(conn=con)

    assert passed, message
    assert details["failures"] == []


def test_duplicate_name_check_is_scoped_per_dataset(dataset_path):
    """one connection may hold more than one dataset. the same name in two of them is
    not a duplicate - grouping is per provision, which is dataset and organisation"""
    with spatialite.connect(dataset_path) as con:
        _insert_named(
            con, 1, "A4D-1", "Town Centre", "600001", "article-4-direction-area"
        )
        _insert_named(con, 2, "CA-1", "Town Centre", "600001", "conservation-area")

    with spatialite.connect(dataset_path) as con:
        passed, message, details = duplicate_name_check(conn=con)

    assert passed, message
    assert details["failures"] == []


def test_duplicate_name_check_still_flags_within_one_dataset(dataset_path):
    """the dataset partition must not suppress a genuine duplicate sitting alongside
    the same name in another dataset"""
    with spatialite.connect(dataset_path) as con:
        _insert_named(
            con, 1, "A4D-1", "Town Centre", "600001", "article-4-direction-area"
        )
        _insert_named(
            con, 2, "A4D-2", "Town Centre", "600001", "article-4-direction-area"
        )
        _insert_named(con, 3, "CA-1", "Town Centre", "600001", "conservation-area")

    with spatialite.connect(dataset_path) as con:
        passed, message, details = duplicate_name_check(conn=con)

    assert not passed, message
    assert details["actual"] == 1
    failure = details["failures"][0]
    assert failure["count"] == 2
    assert failure["entities"] == [1, 2]
    assert failure["references"] == ["A4D-1", "A4D-2"]


def test_duplicate_name_check_ignores_case_and_spacing(dataset_path):
    """grouping uses _normalise_name, but the raw spelling is what gets reported"""
    with spatialite.connect(dataset_path) as con:
        _insert_named(con, 1, "A4D-1", "POTENTIAL LEISURE PLOTS", "600001")
        _insert_named(con, 2, "A4D-2", "Potential  Leisure Plots", "600001")

    with spatialite.connect(dataset_path) as con:
        passed, message, details = duplicate_name_check(conn=con)

    assert not passed, message
    assert details["actual"] == 1
    failure = details["failures"][0]
    assert failure["count"] == 2
    # the normalised key would be unrecognisable to the authority that wrote it
    assert failure["name"] == "POTENTIAL LEISURE PLOTS"


def test_duplicate_name_check_ignores_blank_names(dataset_path):
    """blanks belong to the missing values issue, and would all match each other.
    sqlite's trim() only strips spaces, so tabs and newlines must be caught in python"""
    with spatialite.connect(dataset_path) as con:
        _insert_named(con, 1, "CA-1", "", "600001")
        _insert_named(con, 2, "CA-2", "   ", "600001")
        _insert_named(con, 3, "CA-3", None, "600001")
        _insert_named(con, 4, "CA-4", "\t", "600001")
        _insert_named(con, 5, "CA-5", "\n", "600001")
        _insert_named(con, 6, "CA-6", "  \t  ", "600001")

    with spatialite.connect(dataset_path) as con:
        passed, message, details = duplicate_name_check(conn=con)

    assert passed, message
    assert details["failures"] == []


def test_duplicate_name_check_threshold_from_config(dataset_path):
    with spatialite.connect(dataset_path) as con:
        _insert_named(con, 1, "A4D-1", "Pair", "600001")
        _insert_named(con, 2, "A4D-2", "Pair", "600001")
        _insert_named(con, 3, "A4D-3", "Trio", "600001")
        _insert_named(con, 4, "A4D-4", "Trio", "600001")
        _insert_named(con, 5, "A4D-5", "Trio", "600001")

    with spatialite.connect(dataset_path) as con:
        passed, message, details = duplicate_name_check(conn=con, threshold=3)

    assert not passed, message
    assert [failure["name"] for failure in details["failures"]] == ["Trio"]
    assert "3 or more entities" in message


def test_count_lpa_boundary_failures_carry_organisation_from_the_data(
    dataset_path, mocker
):
    """the organisation must come from the entity row, not the optional
    organisation_entity parameter, which not every config row supplies"""
    geometry = "MULTIPOLYGON(((-0.4914554581046105 53.80708847427775,-0.5012039467692374 53.773842823566696,-0.4584064520895481 53.783669118729875,-0.4914554581046105 53.80708847427775)))"  # noqa E501
    lpa_geometry = "MULTIPOLYGON(((-0.49901924973862233 53.81622315189787,-0.5177418530633007 53.76114469621959,-0.4268378912177833 53.78454002743749,-0.49901924973862233 53.81622315189787)))"  # noqa E501
    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": [1, 2],
            "name": ["test1", "test2"],
            "organisation_entity": [122, 456],
            "geometry": [geometry, geometry],
            "point": ["POINT(-0.4850078825017034 53.786407721600625)"] * 2,
        }
    )
    mock_response = mocker.Mock()
    mock_response.status_code = 200
    mock_response.json.return_value = {"geometry": lpa_geometry}
    mocker.patch("requests.get", return_value=mock_response)

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="append", index=False)
        # deliberately no organisation_entity parameter
        passed, message, details = count_lpa_boundary(
            conn, lpa="test", expected=2, geometric_relation="within"
        )

    assert passed, message
    assert details["failures"] == [
        {"organisation_entity": "122", "entity": 1},
        {"organisation_entity": "456", "entity": 2},
    ]
    # retained for submit's dataset-failed-expectation-entry middleware
    assert details["entities"] == [1, 2]


def test_count_lpa_boundary_marks_a_failed_geometry_fetch_as_an_error(
    dataset_path, mocker
):
    """a check that could not run must be distinguishable from a real finding without
    string-matching the message"""
    mocker.patch(
        "requests.get",
        side_effect=requests.exceptions.RequestException("404 Client Error"),
    )

    with spatialite.connect(dataset_path) as conn:
        passed, message, details = count_lpa_boundary(conn, lpa="test", expected=0)

    assert not passed
    assert "error" in details
    assert "404 Client Error" in details["error"]
    assert "failures" not in details


def test_count_deleted_entities_failures_carry_organisation_as_a_string(
    dataset_path, mocker
):
    """one aggregated record rather than one per entity, since the check is already scoped
    to a single organisation and the entity list can be very large. config renders
    organisation_entity as a number, but every other check emits it as a string - a mixed
    type would silently drop rows in the downstream join"""
    organisation_entity = 109
    test_entity_data = pd.DataFrame.from_dict(
        {
            "entity": ["1001", "1002"],
            "name": ["test1", "test2"],
            "organisation_entity": [109, 109],
            "reference": ["ref1", "ref2"],
        }
    )
    test_fact_resource_data = pd.DataFrame.from_dict(
        {
            "fact": ["036d2b946bd41", "16bf38800aafd", "fact-old"],
            "entity": ["1001", "1001", "1002"],
            "resource": ["2f7d900dd48fd02", "2f7d900dd48fd02", "res-ended"],
            "entry_number": ["1", "1", "1"],
        }
    )
    test_fact_data = pd.DataFrame.from_dict(
        {
            "fact": ["036d2b946bd41", "16bf38800aafd", "fact-old"],
            "entity": ["1001", "1001", "1002"],
            "field": ["name", "reference", "name"],
            "value": ["abc", "ref1", "test2"],
        }
    )
    mock_read_csv = mocker.patch("pandas.read_csv")

    with spatialite.connect(dataset_path) as conn:
        test_entity_data.to_sql("entity", conn, if_exists="replace", index=False)
        test_fact_resource_data.to_sql(
            "fact_resource", conn, if_exists="replace", index=False
        )
        test_fact_data.to_sql("fact", conn, if_exists="replace", index=False)
        passed, _message, details = count_deleted_entities(
            conn,
            expected=0,
            organisation_entity=organisation_entity,
            resources_cache={109: ["2f7d900dd48fd02"]},
            all_resources_cache={109: ["2f7d900dd48fd02", "res-ended"]},
        )

    mock_read_csv.assert_not_called()
    assert not passed
    assert details["failures"] == [{"organisation_entity": "109", "count": 1}]
    # retained for reporting-task/check_deleted_entities.py
    assert details["entities"] == ["1002"]


def test_duplicate_geometry_check_aggregates_failures_per_organisation(dataset_path):
    """a cross-organisation pair counts for both sides, and an organisation with only
    any_matches has nothing to act on so produces no failure record"""
    rows = [
        (1, "POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))", 100),
        (2, "POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))", 101),
        (3, "POLYGON((0.5 0.5, 0.5 1.5, 1.5 1.5, 1.5 0.5, 0.5 0.5))", 102),
        (4, "POLYGON((1 1, 1 3, 3 3, 3 1, 1 1))", 103),
    ]
    with spatialite.connect(dataset_path) as conn:
        for entity, geometry, organisation_entity in rows:
            conn.execute(
                "INSERT INTO entity (entity, geometry, organisation_entity)"
                " VALUES (?, ?, ?)",
                (entity, geometry, organisation_entity),
            )
        conn.commit()
        result, _message, details = duplicate_geometry_check(conn, "geometry")

    assert not result
    assert details["failures"] == [
        {
            "organisation_entity": "100",
            "complete_matches": 1,
            "single_matches": 1,
            "any_matches": 1,
            "count": 2,
        },
        {
            "organisation_entity": "101",
            "complete_matches": 1,
            "single_matches": 1,
            "any_matches": 1,
            "count": 2,
        },
        {
            "organisation_entity": "102",
            "complete_matches": 0,
            "single_matches": 2,
            "any_matches": 1,
            "count": 2,
        },
    ]
    # 103 overlaps three entities but never by more than 95%, so it is not reported
    assert "103" not in [f["organisation_entity"] for f in details["failures"]]
    # retained for reporting-task/duplicate_geometry_expectations.py
    assert len(details["complete_matches"]) == 1
    assert len(details["single_matches"]) == 2
    assert len(details["any_matches"]) == 3


@pytest.fixture  # this is the lb database note that both end_dates are populated
def listed_building_outline_path(tmp_path):
    """a minimal built listed-building-outline sqlite, standing in for the Historic England
    dataset fetched during assemble"""
    listed_building_path = tmp_path / "listed-building-outline-ed.sqlite3"
    with spatialite.connect(listed_building_path) as con:
        con.execute(
            """
            CREATE TABLE entity (
                entity INTEGER PRIMARY KEY,
                name TEXT,
                reference TEXT,
                end_date TEXT,
                json JSON
            );
        """
        )
        con.executemany(
            "INSERT INTO entity (entity, name, reference, end_date, json) VALUES (?, ?, ?, ?, ?)",
            [
                (
                    900001,
                    "33, 37 AND 39, BAYFORD GREEN",
                    "A4",
                    "2020-01-01",
                    json.dumps({"listed-building": "A4"}),
                ),
                (
                    900002,
                    "NORTH LODGE",
                    "A5",
                    "2020-01-01",
                    json.dumps({"listed-building": "A5"}),
                ),
            ],
        )
    return listed_building_path


def _insert_end_date(con, entity, reference, name, end_date, json):
    con.execute(
        "INSERT INTO entity (entity, name, reference, end_date, json)"
        " VALUES (?, ?, ?, ?, ?)",
        (entity, name, reference, end_date, json),
    )


def test_lbos_have_no_ended_date_check_missing_artifact(dataset_path, tmp_path):
    """a missing artifact must skip the check, never fail the build"""
    with spatialite.connect(dataset_path) as con:
        passed, message, details = lbos_have_no_ended_date_check(
            conn=con,
            listed_building_path=tmp_path / "does-not-exist.sqlite3",
        )

    assert passed
    assert details["skipped"] is True
    assert "check skipped" in message


def test_lbos_have_no_ended_date_blank_end_date(  # this is the lbo database - this should fail on null (None) end_date
    dataset_path, listed_building_outline_path
):  # tmp_path):
    with spatialite.connect(dataset_path) as con:
        _insert_end_date(
            con,
            900001,
            "33, 37 AND 39, BAYFORD GREEN",
            "A4",
            None,
            json.dumps({"listed-building": "A4"}),
        )
        _insert_end_date(
            con,
            900002,
            "NORTH LODGE",
            "A5",
            "2020-01-01",
            json.dumps({"listed-building": "A5"}),
        )

    with spatialite.connect(dataset_path) as con:
        passed, message, details = lbos_have_no_ended_date_check(
            conn=con,
            listed_building_path=listed_building_outline_path,  # tmp_path / "listed-building-outline-ed.sqlite3",# was end_date_check.sqlite3
        )

    assert not passed, message
    assert (
        len(details["failures"]) == 1
    )  # [failure["name"] for failure in details["failures"]] == ["Trio"]
    assert "1 listed building" in message


RHE_INSERT_WITH_DATES = """INSERT INTO reporting_historic_endpoints
    (organisation, pipeline, endpoint, resource, resource_end_date, endpoint_end_date,
     endpoint_entry_date, resource_start_date)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)"""


def test_fetch_latest_endpoint_resources_uses_the_newest_endpoint(fake_datasette):
    """
    An organisation fixing an old endpoint gives it a newer resource than its current
    endpoint, which shouldn't make the organisation's data look up to date.
    """
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:MAN', 255)"
    )
    fake_datasette.executemany(
        RHE_INSERT_WITH_DATES,
        [
            # last year's register, fixed recently
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_2024",
                "res_fix",
                "",
                "",
                "2024-01-10T00:00:00Z",
                "2026-11-01",
            ),
            # this year's register, not updated since it was added
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_2025",
                "res_2025",
                "",
                "",
                "2025-01-10T00:00:00Z",
                "2025-01-10",
            ),
        ],
    )

    result = fetch_latest_endpoint_resources_for_dataset("test-dataset")

    assert result == {
        255: {
            "endpoint": "endpoint_2025",
            "endpoint_entry_date": "2025-01-10T00:00:00Z",
            "resource_start_date": "2025-01-10",
        }
    }


def test_fetch_latest_endpoint_resources_ignores_ended_endpoints_and_empty_log_rows(
    fake_datasette,
):
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:MAN', 255)"
    )
    fake_datasette.executemany(
        RHE_INSERT_WITH_DATES,
        [
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_ended",
                "res_a",
                "",
                "2026-06-01",
                "2026-01-01T00:00:00Z",
                "2026-05-01",
            ),
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_live",
                "res_old",
                "2026-04-01",
                "",
                "2024-01-01T00:00:00Z",
                "2024-01-01",
            ),
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_live",
                "res_new",
                "",
                "",
                "2024-01-01T00:00:00Z",
                "2026-04-01",
            ),
            # log row for a day the endpoint returned no resource
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_live",
                "",
                "",
                "",
                "2024-01-01T00:00:00Z",
                "2026-12-01",
            ),
        ],
    )

    result = fetch_latest_endpoint_resources_for_dataset("test-dataset")

    assert result[255]["endpoint"] == "endpoint_live"
    assert result[255]["resource_start_date"] == "2026-04-01"


@pytest.mark.parametrize(
    "resource_start_date,expected_pass,days_since_update",
    [
        ("2026-06-01", True, 189),
        # exactly max_days old is still within the expected frequency
        ("2025-12-07", True, 365),
        ("2025-12-06", False, 366),
    ],
)
def test_check_stale_data(
    dataset_path, resource_start_date, expected_pass, days_since_update
):
    cache = {
        255: {
            "endpoint": "endpoint_a",
            "endpoint_entry_date": "2024-01-01T00:00:00Z",
            "resource_start_date": resource_start_date,
        }
    }

    with spatialite.connect(dataset_path) as conn:
        passed, message, details = check_stale_data(
            conn,
            organisation_entity=255,
            today="2026-12-07",
            latest_endpoint_resources_cache=cache,
            update_frequencies_cache={},
        )

    assert passed is expected_pass
    assert details["actual"] == days_since_update
    assert details["expected"] == 365
    assert message == (
        f"test data was last updated {days_since_update} days ago, "
        f"{'within' if expected_pass else 'more than'} the 365 days expected "
        "(default, no frequency set on the consideration)"
    )
    if expected_pass:
        assert details["failures"] == []
    else:
        assert details["failures"] == [
            {
                "organisation_entity": "255",
                "endpoint": "endpoint_a",
                "resource_start_date": resource_start_date,
                "days_since_update": days_since_update,
            }
        ]


def _consideration(stage, frequency):
    return {"consideration": "test", "stage": stage, "frequency": frequency}


@pytest.mark.parametrize(
    "update_frequencies,expected_max_days,expected_frequency",
    [
        ({"test": _consideration("On the platform", "Monthly")}, 30, "Monthly"),
        ({"test": _consideration("On the platform", "Annually")}, 365, "Annually"),
        # the frequency is only used once the consideration is on the platform
        ({"test": _consideration("Research", "Monthly")}, 365, None),
        # no fixed frequency
        ({"test": _consideration("On the platform", "Ad hoc")}, 365, None),
        ({"test": _consideration("On the platform", "")}, 365, None),
        # dataset isn't under any consideration
        ({"other-dataset": _consideration("On the platform", "Monthly")}, 365, None),
    ],
)
def test_check_stale_data_uses_the_consideration_frequency(
    dataset_path, update_frequencies, expected_max_days, expected_frequency
):
    # the dataset name comes from the sqlite file name, test.sqlite3
    cache = {
        255: {
            "endpoint": "endpoint_a",
            "endpoint_entry_date": "2026-01-01T00:00:00Z",
            "resource_start_date": "2026-10-01",
        }
    }

    with spatialite.connect(dataset_path) as conn:
        passed, message, details = check_stale_data(
            conn,
            organisation_entity=255,
            today="2026-12-07",
            latest_endpoint_resources_cache=cache,
            update_frequencies_cache=update_frequencies,
        )

    # the data is 67 days old
    assert passed is (67 <= expected_max_days)
    assert details["expected"] == expected_max_days
    assert details["frequency"] == expected_frequency
    assert message.startswith("test data was last updated 67 days ago, ")
    assert message.endswith(
        f"the {expected_max_days} days expected "
        f"({expected_frequency or 'default, no frequency set on the consideration'})"
    )


def test_fetch_dataset_update_frequencies(mocker):
    considerations = pd.DataFrame(
        {
            "slug": ["brownfield-land", "old-page", "aerodromes"],
            "stage": ["On the platform", "Archived", "On the platform"],
            "frequency_of_updates": ["Annually", "", "Monthly"],
            "datasets": [
                "brownfield-land;brownfield-site",
                "safeguarded-aerodrome",
                "safeguarded-aerodrome",
            ],
        }
    )
    mocker.patch("pandas.read_csv", return_value=considerations)

    result = fetch_dataset_update_frequencies()

    assert result["brownfield-land"] == {
        "consideration": "brownfield-land",
        "stage": "On the platform",
        "frequency": "Annually",
    }
    assert result["brownfield-site"]["frequency"] == "Annually"
    # a dataset under more than one consideration uses the one on the platform
    assert result["safeguarded-aerodrome"]["consideration"] == "aerodromes"


def test_check_stale_data_passes_without_an_active_endpoint(dataset_path, mocker):
    """Data can only be stale if the organisation can update it."""
    mock_read_csv = mocker.patch("pandas.read_csv")

    with spatialite.connect(dataset_path) as conn:
        passed, message, details = check_stale_data(
            conn,
            organisation_entity=255,
            today="2026-12-07",
            latest_endpoint_resources_cache={},
            update_frequencies_cache={},
        )

    mock_read_csv.assert_not_called()
    assert passed
    assert message == "there is no active endpoint to check"
    assert details["failures"] == []


def test_check_stale_data_without_cache_queries_the_organisation(
    dataset_path, fake_datasette
):
    # the dataset name comes from the sqlite file name, test.sqlite3
    fake_datasette.executemany(
        "INSERT INTO organisation VALUES (?, ?)",
        [("local-authority:MAN", 255), ("local-authority:LBH", 192)],
    )
    fake_datasette.executemany(
        RHE_INSERT_WITH_DATES,
        [
            (
                "local-authority:MAN",
                "test",
                "endpoint_man",
                "res_man",
                "",
                "",
                "2020-01-01T00:00:00Z",
                "2020-01-01",
            ),
            (
                "local-authority:LBH",
                "test",
                "endpoint_lbh",
                "res_lbh",
                "",
                "",
                "2026-11-01T00:00:00Z",
                "2026-11-01",
            ),
        ],
    )

    with spatialite.connect(dataset_path) as conn:
        passed, _, details = check_stale_data(
            conn,
            organisation_entity=255,
            today="2026-12-07",
            update_frequencies_cache={},
        )

    assert not passed
    assert details["endpoint"] == "endpoint_man"


def test_fetch_latest_endpoint_resources_skips_an_endpoint_that_never_returned_data(
    fake_datasette,
):
    """
    e.g. Manchester: the 2025 endpoint stopped returning data (so its resource was
    ended) and the newest endpoint has errored since it was added. The data last
    changed with the 2025 endpoint's latest resource.
    """
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:MAN', 255)"
    )
    fake_datasette.executemany(
        RHE_INSERT_WITH_DATES,
        [
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_2025",
                "res_jan",
                "2025-01-28",
                "",
                "2025-02-05T00:00:00Z",
                "2025-01-24",
            ),
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_2025",
                "res_last",
                "2025-03-06",
                "",
                "2025-02-05T00:00:00Z",
                "2025-01-29",
            ),
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_2025",
                "",
                "",
                "",
                "2025-02-05T00:00:00Z",
                None,
            ),
            (
                "local-authority:MAN",
                "test-dataset",
                "endpoint_2026",
                "",
                "",
                "",
                "2026-11-30T00:00:00Z",
                None,
            ),
        ],
    )

    result = fetch_latest_endpoint_resources_for_dataset("test-dataset")

    assert result[255]["endpoint"] == "endpoint_2025"
    assert result[255]["resource_start_date"] == "2025-01-29"

    with spatialite.connect(":memory:") as conn:
        passed, _, details = check_stale_data(
            conn,
            organisation_entity=255,
            today="2026-12-07",
            latest_endpoint_resources_cache=result,
            update_frequencies_cache={},
        )

    assert not passed
    assert details["actual"] == 677


def test_fetch_latest_endpoint_resources_uses_an_erroring_newest_endpoint(
    fake_datasette,
):
    """
    The newest endpoint has returned data before but is now erroring, so its resource
    has ended. Its last resource is still used rather than an older endpoint's
    current resource.
    """
    fake_datasette.execute(
        "INSERT INTO organisation VALUES ('local-authority:BUC', 330)"
    )
    fake_datasette.executemany(
        RHE_INSERT_WITH_DATES,
        [
            (
                "local-authority:BUC",
                "test-dataset",
                "endpoint_old",
                "res_old",
                "",
                "",
                "2020-01-01T00:00:00Z",
                "2026-11-01",
            ),
            (
                "local-authority:BUC",
                "test-dataset",
                "endpoint_new",
                "res_new",
                "2025-06-01",
                "",
                "2024-01-01T00:00:00Z",
                "2024-01-01",
            ),
        ],
    )

    result = fetch_latest_endpoint_resources_for_dataset("test-dataset")

    assert result[330]["endpoint"] == "endpoint_new"
    assert result[330]["resource_start_date"] == "2024-01-01"
