#!/usr/bin/env -S py.test -svv
import io
import logging
import pytest
from digital_land.pipeline import EntityNumGen, Pipeline
from digital_land.pipeline import Lookups
from digital_land.specification import Specification
from pathlib import Path
from unittest.mock import mock_open, patch
from digital_land.log import IssueLog
from digital_land.phase.default import DefaultPhase


class OpenMocker:
    def __init__(self, file_data):
        self.file_data = file_data

    def __call__(self, filename):
        return mock_open(
            read_data=self.file_data[filename] if filename in self.file_data else ""
        )()


class TestPipeLine:
    def test_load_lookup_removes_eng(self, mocker):
        """
        Very specific test, we are migrating from local-authority-eng
        to local-authority, inf uture this won't be needed butt we have
        to support a transition period
        """

        def mock_file_reader(self, filepath):
            if filepath == "lookup.csv":
                return [
                    {
                        "prefix": "dataset",
                        "organisation": "local-authority-eng:DNC",
                        "reference": "1",
                        "entity": 1,
                    }
                ]
            else:
                return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)

        p = Pipeline("anything", "stuff")
        for key in p.lookup.keys():
            assert "local-authority-eng" not in key

    def test_skip_patterns(self):
        p = Pipeline("tests/data/pipeline/", "pipeline-one")
        pattern = p.skip_patterns()
        assert isinstance(pattern, list)
        assert "^Unnamed: 0," in pattern

    def test_endpoint_specific_skip_patterns(self):
        p = Pipeline("tests/data/pipeline/", "pipeline-one")
        pattern = p.skip_patterns("test_resource", ["test_endpoint"])
        assert isinstance(pattern, list)
        assert "^,,,*\\(OUT, FULL etc\\),yyyy-mm-dd,,*$" in pattern

    def test_patches(self):
        p = Pipeline("tests/data/pipeline/", "pipeline-one")
        patches = p.patches()
        assert patches == {"field-one": {"pat": "val"}}

    def test_resource_specific_patches(self):
        p = Pipeline("tests/data/pipeline/", "pipeline-one")
        patches = p.patches("resource-one")
        assert patches == {"field-one": {"something": "else", "pat": "val"}}

    def test_endpoint_specific_patches(self):
        p = Pipeline("tests/data/pipeline/", "pipeline-one")
        patches = p.patches("test_resource", ["test_endpoint"])
        assert patches == {"field-one": {"before": "after", "pat": "val"}}

    def test_default_fields(self):
        p = Pipeline("tests/data/pipeline", "pipeline-one")
        assert p.default_fields() == {"field-integer": ["field-two"]}

    def test_endpoint_specific_default_fields(self):
        p = Pipeline("tests/data/pipeline", "pipeline-four")
        assert p.default_fields("test_resource", ["test_endpoint"]) == {
            "description": ["desc"]
        }

    def test_resource_specific_default_fields(self):
        p = Pipeline("tests/data/pipeline", "pipeline-one")
        assert p.default_fields("resource-one") == {
            "field-integer": ["field-other-integer"],
        }

    def test_resource_default_fields_do_not_leak_into_global(self):
        p = Pipeline("tests/data/pipeline", "pipeline-one")
        p.default_fields("resource-one")
        assert p.default_fields() == {"field-integer": ["field-two"]}

    def test_concatenations(self):
        p = Pipeline("tests/data/pipeline", "pipeline-one")
        concat = p.concatenations()
        assert concat == {
            "combined-field": {
                "fields": ["field-one", "field-two"],
                "separator": ". ",
                "prepend": "",
                "append": "",
            }
        }

    def test_resource_specific_concatenations(self):
        p = Pipeline("tests/data/pipeline", "pipeline-one")
        concat = p.concatenations("some-resource")
        assert concat == {
            "other-combined-field": {
                "fields": ["field-one", "field-three"],
                "separator": ". ",
                "prepend": "",
                "append": "",
            },
            "combined-field": {
                "fields": ["field-one", "field-two"],
                "separator": ". ",
                "prepend": "",
                "append": "",
            },
        }

    def test_migrate(self):
        p = Pipeline("tests/data/pipeline", "pipeline-one")
        migrations = p.migrations()
        assert migrations == {"field-one": "FieldOne"}

    def test_lookups_get_max_entity_success(self):
        """
        test entity num generation functionality
        :return:
        """

        pipeline_name = "ancient-woodland"
        lookups = Lookups("")

        specification = Specification("tests/data/specification/")
        max_entity_num = lookups.get_max_entity(pipeline_name, specification)

        assert max_entity_num == 0

        entry = {
            "prefix": "ancient-woodland",
            "resource": "",
            "organisation": "government-organisation:D1342",
            "reference": "1",
            "entity": "12344",
        }
        lookups.entries.append(entry)
        expected_entity_num = 12344

        assert (
            lookups.get_max_entity(pipeline_name, specification) == expected_entity_num
        )

        max_entity_num = lookups.get_max_entity(pipeline_name, specification)
        lookups.entity_num_gen.state["current"] = max_entity_num
        lookups.entity_num_gen.state["range_max"] = max_entity_num + 10
        expected_entity_num = 12345

        assert lookups.entity_num_gen.next() == expected_entity_num

    def test_lookups_get_max_entity_with_distinct_prefix(self):
        """
        test entity num generation functionality when prefix value differs from dataset value
        :return:
        """

        pipeline_name = "parish"
        lookups = Lookups("")

        specification = Specification("tests/data/specification/")
        max_entity_num = lookups.get_max_entity(pipeline_name, specification)

        assert max_entity_num == 0

        entry = {
            "prefix": "statistical-geography",
            "resource": "",
            "organisation": "government-organisation:D1342",
            "reference": "1",
            "entity": "1000",
        }
        lookups.entries.append(entry)
        expected_entity_num = 1000

        assert (
            lookups.get_max_entity(pipeline_name, specification) == expected_entity_num
        )

    def test_lookups_validate_entry_success(self):
        """
        test validate_entry functionality
        :return:
        """
        lookups = Lookups("")

        entry = {
            "prefix": "ancient-woodland",
            "resource": "",
            "organisation": "government-organisation:D1342",
            "reference": "1",
            "entity": "",
        }

        expected_result = True
        actual_result = lookups.validate_entry(entry)
        assert actual_result == expected_result

    def test_lookups_validate_entry_success_without_organisation(self):
        """
        PrintLookupPhase emits entries for rows with no organisation, so an
        otherwise complete entry must validate with a blank organisation
        :return:
        """
        lookups = Lookups("")

        entry = {
            "prefix": "ancient-woodland",
            "resource": "",
            "organisation": "",
            "reference": "1",
            "entity": "",
        }

        expected_result = True
        actual_result = lookups.validate_entry(entry)
        assert actual_result == expected_result

    @pytest.mark.parametrize(
        "entry",
        [
            {},
            {"prefix": ""},
            {"prefix": "", "organisation": ""},
            {"prefix": "", "organisation": "", "reference": ""},
            {"prefix": "", "organisation": "", "reference": "", "entity": ""},
            {
                "prefix": "",
                "organisation": "",
                "reference": "",
                "entity": "",
                "resource": "",
            },
        ],
    )
    def test_lookups_validate_entry_failure(self, entry):
        """
        test csv validate_entry functionality for various errors
        :return:
        """
        lookups = Lookups("")

        with pytest.raises(ValueError):
            lookups.validate_entry(entry)

        expected_length = 0
        assert len(lookups.entries) == expected_length

    def test_lookups_add_entry_success(self):
        """
        test add_entry functionality
        :return:
        """
        lookups = Lookups("")

        expected_length = 0
        assert len(lookups.entries) == expected_length

        entry = {
            "prefix": "ancient-woodland",
            "resource": "",
            "organisation": "government-organisation:D1342",
            "reference": "1",
            "entity": "",
        }

        lookups.add_entry(entry)
        expected_length = 1
        assert len(lookups.entries) == expected_length

    @pytest.mark.parametrize(
        "entry",
        [
            {},
            {"prefix": ""},
            {"prefix": "", "organisation": ""},
            {"prefix": "", "organisation": "", "reference": ""},
            {"prefix": "", "organisation": "", "reference": "", "entity": ""},
            {
                "prefix": "",
                "organisation": "",
                "reference": "",
                "entity": "",
                "resource": "",
            },
        ],
    )
    def test_lookups_add_entry_failure(self, entry):
        """
        test add_entry functionality for validation errors
        :return:
        """
        lookups = Lookups("")

        with pytest.raises(ValueError):
            lookups.add_entry(entry)

        expected_length = 0
        assert len(lookups.entries) == expected_length

    def test_lookups_add_entry_tolerates_legacy_entry_missing_reference(self):
        """
        is_new_entry=False (the load_csv path) skips validate_entry's required-field
        check, so an older lookup.csv missing a column (e.g. no "reference") must still
        load rather than raising when add_entry builds the duplicate-check key.
        """
        lookups = Lookups("")

        entry = {
            "prefix": "ancient-woodland",
            "organisation": "government-organisation:D1342",
        }

        lookups.add_entry(entry, is_new_entry=False)

        assert lookups.entries == [entry]

    def test_lookups_with_old_entity_numbers(self):
        lookups = Lookups("")
        new_lookup = [
            {
                "prefix": "ancient-woodland",
                "resource": "",
                "organisation": "government-organisation:D1342",
                "reference": "2",
                "entity": None,
            }
        ]

        mock_lookups_file = Path("pipeline") / "lookup.csv"
        mock_lookups_file_content = "prefix,resource,organisation,reference,entity\nancient-woodland,,government-organisation:D1342,1,1\n"
        mock_old_entity_file = Path("pipeline") / "old-entity.csv"
        mock_old_entity_file_content = "old-entity,status,entity\n1,301,2\n3,301,4"

        with patch(
            "builtins.open", mock_open(read_data=mock_lookups_file_content), create=True
        ):
            with patch("os.path.exists", return_value=True):
                with patch(
                    "builtins.open",
                    mock_open(read_data=mock_old_entity_file_content),
                    create=True,
                ):
                    lookups.save_csv(
                        mock_lookups_file, new_lookup, mock_old_entity_file
                    )

        assert new_lookup[0]["entity"] == 5

    def test_lookups_no_available_entity_numbers(self):
        lookups = Lookups("")
        lookups.entity_num_gen = EntityNumGen(
            {"range_min": 1, "range_max": 5, "current": 0}
        )

        new_lookup = [
            {
                "prefix": "ancient-woodland",
                "resource": "",
                "organisation": "government-organisation:D1342",
                "reference": "6",
                "entity": None,
            }
        ]
        mock_lookups_file = Path("pipeline") / "lookup.csv"
        mock_lookups_file_content = "prefix,resource,organisation,reference,entity\nancient-woodland,,government-organisation:D1342,5,5\n"
        mock_old_entity_file = Path("pipeline") / "old-entity.csv"
        mock_old_entity_file_content = "old-entity,status,entity\n1,301,2\n3,301,4"

        mock_open_lookups = mock_open(read_data=mock_lookups_file_content)
        mock_open_old_entity = mock_open(read_data=mock_old_entity_file_content)

        def open_mock(file, *args, **kwargs):
            file_str = str(file)

            if file_str == str(mock_lookups_file):
                return mock_open_lookups(file, *args, **kwargs)
            elif file_str == str(mock_old_entity_file):
                return mock_open_old_entity(file, *args, **kwargs)
            raise FileNotFoundError(f"No such file: {file}")

        with patch("builtins.open", open_mock, create=True):
            with patch("os.path.exists", return_value=True):
                with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
                    lookups.save_csv(
                        mock_lookups_file, new_lookup, mock_old_entity_file
                    )

                    output = mock_stdout.getvalue()
                    assert (
                        "There are no more entity numbers available within this dataset."
                        in output
                    )

        if new_lookup[0]["entity"] is None:
            assert True

    def test_load_lookup_rule_with_all_fields(self, mocker):
        def mock_file_reader(self, filepath):
            if filepath == "lookup-rule.csv":
                return [
                    {
                        "prefix": "listed-building",
                        "organisation": "",
                        "offset": "1000000",
                        "entity-minimum": "1000000",
                        "entity-maximum": "2000000",
                        "resource": "",
                    }
                ]
            return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)
        p = Pipeline("anything", "stuff")
        rules = p.lookup_rules()
        assert len(rules) == 1
        assert rules[0]["offset"] == 1000000
        assert rules[0]["entity-minimum"] == 1000000
        assert rules[0]["entity-maximum"] == 2000000
        assert rules[0]["prefix"] == "listed-building"

    def test_load_lookup_rule_missing_entity_minimum(self, mocker):
        def mock_file_reader(self, filepath):
            if filepath == "lookup-rule.csv":
                return [
                    {
                        "prefix": "listed-building",
                        "organisation": "",
                        "offset": "1000000",
                        "entity-minimum": "",
                        "entity-maximum": "2000000",
                        "resource": "",
                    }
                ]
            return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)
        p = Pipeline("anything", "stuff")
        assert len(p.lookup_rules()) == 0

    def test_load_lookup_rule_missing_entity_maximum(self, mocker):
        def mock_file_reader(self, filepath):
            if filepath == "lookup-rule.csv":
                return [
                    {
                        "prefix": "listed-building",
                        "organisation": "",
                        "offset": "1000000",
                        "entity-minimum": "1000000",
                        "entity-maximum": "",
                        "resource": "",
                    }
                ]
            return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)
        p = Pipeline("anything", "stuff")
        assert len(p.lookup_rules()) == 0

    def test_load_lookup_rule_unexpected_column(self, mocker):
        def mock_file_reader(self, filepath):
            if filepath == "lookup-rule.csv":
                return [
                    {
                        "prefix": "listed-building",
                        "offset": "1000000",
                        "entity-min": "1000000",  # typo for entity-minimum
                        "entity-maximum": "2000000",
                        "resource": "",
                    }
                ]
            return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)
        with pytest.raises(RuntimeError, match="unexpected columns"):
            Pipeline("anything", "stuff")

    def test_load_lookup_rule_warns_when_no_valid_rules(self, mocker, caplog):
        def mock_file_reader(self, filepath):
            if filepath == "lookup-rule.csv":
                return [
                    {
                        "prefix": "listed-building",
                        "organisation": "",
                        "offset": "1000000",
                        "entity-minimum": "",  # missing -> no rule built
                        "entity-maximum": "2000000",
                        "resource": "",
                    }
                ]
            return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)
        with caplog.at_level(logging.WARNING):
            p = Pipeline("anything", "stuff")

        assert len(p.lookup_rules()) == 0
        assert any("lookup-rule.csv" in r.message for r in caplog.records)

    def test_lookup_rules_resource_scoping(self, mocker):
        def mock_file_reader(self, filepath):
            if filepath == "lookup-rule.csv":
                return [
                    {
                        "prefix": "listed-building",
                        "organisation": "",
                        "offset": "1000000",
                        "entity-minimum": "1000000",
                        "entity-maximum": "2000000",
                        "resource": "",  # global rule
                    },
                    {
                        "prefix": "listed-building",
                        "organisation": "",
                        "offset": "5000000",
                        "entity-minimum": "5000000",
                        "entity-maximum": "6000000",
                        "resource": "res1",  # resource-specific rule
                    },
                ]
            return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)
        p = Pipeline("anything", "stuff")

        # no resource -> only the global rule
        global_rules = p.lookup_rules()
        assert len(global_rules) == 1
        assert global_rules[0]["offset"] == 1000000

        # matching resource -> global rule plus the resource-specific one
        scoped_rules = p.lookup_rules(resource="res1")
        assert len(scoped_rules) == 2
        assert {r["offset"] for r in scoped_rules} == {1000000, 5000000}

        # unrelated resource -> only the global rule
        other_rules = p.lookup_rules(resource="other")
        assert len(other_rules) == 1
        assert other_rules[0]["offset"] == 1000000

    @pytest.fixture
    def pipeline(self, mocker):
        def mock_file_reader(self, filename):
            if filename == "filter.csv":
                return [
                    {
                        "resource": "resource1",
                        "endpoint": "",
                        "field": "field1",
                        "pattern": "resource_pattern",
                    },
                    {
                        "resource": "",
                        "endpoint": "endpoint1",
                        "field": "field1",
                        "pattern": "endpoint_pattern",
                    },
                    {
                        "resource": "",
                        "endpoint": "",
                        "field": "field2",
                        "pattern": "default_pattern",
                    },
                ]
            return []

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", mock_file_reader)
        return Pipeline("path", "dataset")

    def test_resource_filter_precedence(self, pipeline):
        filters = pipeline.filters(resource="resource1", endpoints="endpoint1")
        assert filters["field1"] == "resource_pattern"

    def test_endpoint_filter_precedence_over_default(self, pipeline):
        filters = pipeline.filters(endpoints=["endpoint1"])
        assert filters["field1"] == "endpoint_pattern"
        assert filters["field2"] == "default_pattern"

    def test_return_only_endpoint_filter(self, pipeline):
        filters = pipeline.filters(endpoints=["endpoint1"])
        assert filters["field1"] == "endpoint_pattern"

    def test_return_only_default_filter(self, pipeline):
        filters = pipeline.filters()
        assert filters["field2"] == "default_pattern"

    def test_init_logs_sets_code_version(self, mocker):
        from digital_land import __version__

        mocker.patch("digital_land.pipeline.Pipeline.file_reader", lambda self, f: [])
        mocker.patch(
            "digital_land.utils.transform_keys.transform_version", return_value="v"
        )
        mocker.patch(
            "digital_land.utils.transform_keys.hash_directory", return_value="abc123"
        )

        p = Pipeline("any_path", "test-dataset")
        p.specification = None
        p.init_logs("test-dataset", "test-resource")

        assert p.dataset_resource_log.code_version == __version__

    def test_init_logs_sets_config_hash(self, mocker):
        mocker.patch("digital_land.pipeline.Pipeline.file_reader", lambda self, f: [])
        mocker.patch(
            "digital_land.utils.transform_keys.transform_version", return_value="v"
        )
        mocker.patch(
            "digital_land.utils.transform_keys.hash_directory",
            return_value="config-hash-value",
        )

        p = Pipeline("any_path", "test-dataset")
        p.specification = None
        p.init_logs("test-dataset", "test-resource")

        assert p.dataset_resource_log.config_hash == "config-hash-value"

    def test_init_logs_sets_specification_hash(self, mocker):
        mocker.patch("digital_land.pipeline.Pipeline.file_reader", lambda self, f: [])
        mocker.patch(
            "digital_land.utils.transform_keys.transform_version", return_value="v"
        )
        mocker.patch(
            "digital_land.utils.transform_keys.hash_directory",
            return_value="spec-hash-value",
        )

        spec = mocker.MagicMock()
        spec.path = "/some/spec/path"

        p = Pipeline("any_path", "test-dataset")
        p.specification = spec
        p.init_logs("test-dataset", "test-resource")

        assert p.dataset_resource_log.specification_hash == "spec-hash-value"

    def test_init_logs_handles_hash_error_gracefully(self, mocker):
        mocker.patch("digital_land.pipeline.Pipeline.file_reader", lambda self, f: [])
        mocker.patch(
            "digital_land.utils.transform_keys.transform_version", return_value="v"
        )
        mocker.patch(
            "digital_land.utils.transform_keys.hash_directory",
            side_effect=RuntimeError("dir not found"),
        )

        p = Pipeline("any_path", "test-dataset")
        p.specification = None
        p.init_logs("test-dataset", "test-resource")  # should not raise

        assert p.dataset_resource_log.config_hash == ""

    def test_blank_first_default_uses_second(self):
        issues = IssueLog()
        phase = DefaultPhase(
            issues=issues,
            default_fields={
                "minimum-net-dwellings": ["NetDwellingsRangeFrom", "MinNetDwellings"]
            },
        )
        block = {
            "row": {
                "minimum-net-dwellings": "",
                "NetDwellingsRangeFrom": "",
                "MinNetDwellings": "5",
            },
            "resource": "res",
            "line-number": 2,
            "entry-number": 1,
        }
        output = list(phase.process([block]))
        assert output[0]["row"]["minimum-net-dwellings"] == "5"

    def test_first_non_blank_default_is_used(self):
        issues = IssueLog()
        phase = DefaultPhase(
            issues=issues,
            default_fields={
                "minimum-net-dwellings": ["NetDwellingsRangeFrom", "MinNetDwellings"]
            },
        )
        block = {
            "row": {
                "minimum-net-dwellings": "",
                "NetDwellingsRangeFrom": "3",
                "MinNetDwellings": "5",
            },
            "resource": "res",
            "line-number": 2,
            "entry-number": 1,
        }
        output = list(phase.process([block]))
        assert output[0]["row"]["minimum-net-dwellings"] == "3"


if __name__ == "__main__":
    pytest.main()
