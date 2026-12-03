import pytest
from digital_land.log import ConvertedResourceLog, DatasetResourceLog, IssueLog
from unittest.mock import patch, mock_open
import pandas as pd


@pytest.fixture
def issue_log_data():
    return [
        {
            "issue-type": "type1",
            "severity": "sev1",
            "name": "test",
            "description": "desc1",
            "responsibility": "internal",
        },
        {
            "issue-type": "type2",
            "severity": "sev2",
            "name": "test",
            "description": "desc2",
            "responsibility": "internal",
        },
    ]


@pytest.fixture
def mapping_data():
    return """
    mappings:
    - field: test
      issue-type: type2
      description: appended description
    """


def test_add_severity_column(issue_log_data):
    issue = IssueLog()
    issue.log_issue("test", "type1", "value1")

    # Confirm 'severity' field is not added to the fieldnames beforehand
    assert "severity" not in issue.fieldnames
    assert "description" not in issue.fieldnames
    assert "responsibility" not in issue.fieldnames
    with patch("pandas.read_csv", return_value=pd.DataFrame(issue_log_data)):
        # Call the add_severity_column method with the fake severity_mapping
        issue.add_severity_column("fake_file_path.csv")

    # Check if the 'severity' field is added to fieldnames
    assert "severity" in issue.fieldnames
    assert "description" in issue.fieldnames
    assert "responsibility" in issue.fieldnames
    assert issue.rows[0]["severity"] == "sev1"
    assert issue.rows[0]["description"] == "desc1"
    assert issue.rows[0]["responsibility"] == "internal"


def test_appendErrorMessage(issue_log_data, mapping_data):
    issue = IssueLog()
    issue.log_issue("test", "type1", "value1")
    issue.log_issue("test", "type2", "value2")

    with patch("pandas.read_csv", return_value=pd.DataFrame(issue_log_data)):
        # Call the add_severity_column method with the fake severity_mapping
        issue.add_severity_column("fake_file_path.csv")

    assert issue.rows[0]["description"] == "desc1"
    assert issue.rows[1]["description"] == "desc2"

    # Patch the open function to return the fake YAML content
    with patch("builtins.open", mock_open(read_data=mapping_data)):
        # Call the appendErrorMessage method with the fake mapping YAML
        issue.appendErrorMessage("fake_yaml_path.yaml")

    assert issue.rows[0]["description"] == "desc1"
    assert issue.rows[1]["description"] == "appended description"


def test_IssueLog_entity_map():
    issue_log = IssueLog()

    issue_log.log_issue("test", "test", "test", entry_number=1)
    issue_log.log_issue("test", "test", "test", entry_number=2)
    issue_log.log_issue("test", "test", "test", entry_number=3, entity="100100")
    issue_log.log_issue("test", "test", "test", entry_number=4)

    issue_log.record_entity_map(1, "100001")  # Entry 1
    issue_log.record_entity_map(2, "100002")  # Entry 2
    issue_log.record_entity_map(3, "100003")  # Entity set, so this shouldn't be applied
    issue_log.record_entity_map(2, "100020")  # Already mapped, should have no effect

    issue_log.apply_entity_map()

    assert len(issue_log.rows) == 4
    assert issue_log.rows[0]["entity"] == "100001"
    assert issue_log.rows[1]["entity"] == "100002"
    assert issue_log.rows[2]["entity"] == "100100"
    assert issue_log.rows[3]["entity"] is None


def test_dataset_resource_log_new_fields_in_fieldnames():
    assert "code-version" in DatasetResourceLog.fieldnames
    assert "config-hash" in DatasetResourceLog.fieldnames
    assert "specification-hash" in DatasetResourceLog.fieldnames


def test_dataset_resource_log_new_fields_default_empty():
    log = DatasetResourceLog(dataset="test-dataset", resource="test-resource")
    assert log.code_version == ""
    assert log.config_hash == ""
    assert log.specification_hash == ""


def test_dataset_resource_log_new_fields_included_in_add():
    log = DatasetResourceLog(dataset="test-dataset", resource="test-resource")
    log.code_version = "1.2.3"
    log.config_hash = "abc123"
    log.specification_hash = "def456"
    log.add()
    assert log.rows[0]["code-version"] == "1.2.3"
    assert log.rows[0]["config-hash"] == "abc123"
    assert log.rows[0]["specification-hash"] == "def456"


def test_converted_resource_log_set_status_changes_recorded_status():
    log = ConvertedResourceLog(dataset="test-dataset", resource="abc")
    log.add(elapsed=0.1, status=ConvertedResourceLog.Success)

    log.set_status(ConvertedResourceLog.Empty)

    assert log.rows == [
        {
            "dataset": "test-dataset",
            "resource": "abc",
            "elapsed": 0.1,
            "status": "empty",
            "exception": "",
        }
    ]


def test_converted_resource_log_set_status_without_a_row_does_nothing():
    log = ConvertedResourceLog(dataset="test-dataset", resource="abc")

    log.set_status(ConvertedResourceLog.NotData)

    assert log.rows == []
