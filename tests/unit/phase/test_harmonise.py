#!/usr/bin/env -S py.test -svv
import pytest

from digital_land.phase.harmonise import HarmonisePhase
from digital_land.specification import Specification
from digital_land.log import IssueLog

from ..conftest import FakeDictReader


def test_harmonise_field():
    field_datatype_map = {"field-string": "string"}
    issues = IssueLog()

    h = HarmonisePhase(field_datatype_map=field_datatype_map, issues=issues)

    assert h.harmonise_field("field-string", None) == ""
    assert h.harmonise_field("field-string", "value") == "value"


def test_harmonise():
    field_datatype_map = {"field-integer": "integer"}
    issues = IssueLog()

    h = HarmonisePhase(field_datatype_map=field_datatype_map, issues=issues)
    reader = FakeDictReader(
        [
            {"field-integer": "123"},
            {"field-integer": "  321   "},
            {"field-integer": "hello"},
        ]
    )
    output = list(h.process(reader))
    assert len(output) == 3
    assert output[0]["row"] == {"field-integer": "123"}, "pass through valid data"
    assert output[1]["row"] == {"field-integer": "321"}, "whitespace trimmed"
    assert output[2]["row"] == {"field-integer": ""}, "remove bad data"


def test_harmonise_geometry_and_point_missing():
    field_datatye_map = {
        "geometry": "multipolygon",
        "point": "point",
        "organisation": "string",
    }
    issues = IssueLog()

    h = HarmonisePhase(field_datatype_map=field_datatye_map, issues=issues)
    reader = FakeDictReader(
        [
            {"geometry": "", "point": "", "organisation": "test_org"},
        ]
    )
    output = list(h.process(reader))

    assert len(output) == 1
    assert len(issues.rows) == 2

    # As both point and geometry are empty, there should be an issue logged for the empty "point" and "geometry" field
    for issue in issues.rows:
        assert issue["field"] in ["geometry", "point"]
        assert issue["issue-type"] == "missing value"
        assert issue["value"] == ""


def test_harmonise_geometry_present_point_missing():
    field_datatye_map = {
        "geometry": "multipolygon",
        "point": "point",
        "organisation": "string",
    }
    issues = IssueLog()

    h = HarmonisePhase(field_datatype_map=field_datatye_map, issues=issues)
    reader = FakeDictReader(
        [
            {
                "geometry": "MULTIPOLYGON (((-0.469666 51.801822, -0.469666 51.80819, -0.455246 51.80819, -0.455246 51.801822, -0.469666 51.801822)))",
                "point": "",
                "organisation": "test_org",
            },
        ]
    )
    output = list(h.process(reader))

    assert len(output) == 1

    # As one of geometry or point exist, no issue is flagged
    assert len(issues.rows) == 0


# TODO Why is the specification being read in here should we remove it?
def test_harmonise_geometry_present_no_point_field():
    specification = Specification("tests/data/specification")
    issues = IssueLog()

    h = HarmonisePhase(
        specification.get_field_datatype_map(), issues=issues, dataset="tree"
    )
    reader = FakeDictReader(
        [
            {
                "geometry": "MULTIPOLYGON (((-0.469666 51.801822, -0.469666 51.80819, -0.455246 51.80819, -0.455246 51.801822, -0.469666 51.801822)))",
                "organisation": "test_org",
            },
        ],
    )
    output = list(h.process(reader))

    assert len(output) == 1

    # As geometry is given (even without point field present) there is no issue raised
    assert len(issues.rows) == 0


def test_harmonise_missing_mandatory_values():
    issues = IssueLog()
    field_datatype_map = {
        "reference": "string",
        "name": "string",
        "description": "string",
        "document-url": "url",
        "documentation-url": "url",
        "organisation": "string",
    }

    h = HarmonisePhase(
        field_datatype_map=field_datatype_map,
        issues=issues,
        dataset="article-4-direction",
    )
    reader = FakeDictReader(
        [
            {
                "reference": "",
                "name": "A nice name",
                "description": "",
                "document-url": "",
                "documentation-url": "",
                "organisation": "test_org",
            },
        ],
    )
    output = list(h.process(reader))

    assert len(output) == 1
    assert len(issues.rows) == 2

    # It should have an issue logged for the empty mandatory fields, except reference,
    # which EntityReferencePhase raises as missing reference
    for issue in issues.rows:
        assert issue["field"] in [
            "document-url",
            "documentation-url",
        ]
        assert issue["issue-type"] == "missing value"
        assert issue["value"] == ""


def test_harmonise_stage_dependent_plan_fields_not_flagged():
    # period-end-date, document-url and required-housing are stage-dependent for
    # the plan datasets: they should only be required once the LPA has reached
    # proposed-plan-consultation-start. They must NOT be flagged as "missing
    # value" when blank here — that check moves to a post-build expectation.
    issues = IssueLog()
    field_datatype_map = {
        "reference": "string",
        "name": "string",
        "description": "string",
        "dataset": "string",
        "period-start-date": "datetime",
        "period-end-date": "datetime",
        "local-planning-authorities": "string",
        "documentation-url": "url",
        "document-url": "url",
        "required-housing": "integer",
        "entry-date": "datetime",
    }

    h = HarmonisePhase(
        field_datatype_map=field_datatype_map,
        issues=issues,
        dataset="local-plan",
    )
    reader = FakeDictReader(
        [
            {
                "reference": "camden-local-plan",
                "name": "Camden Local Plan",
                "description": "A plan",
                "dataset": "local-plan",
                "period-start-date": "2020-01-01",
                "period-end-date": "",
                "local-planning-authorities": "local-authority:CMD",
                "documentation-url": "https://example.com/docs",
                "document-url": "",
                "required-housing": "",
                "entry-date": "2026-01-01",
            },
        ],
    )
    list(h.process(reader))

    flagged = {issue["field"] for issue in issues.rows}
    assert "period-end-date" not in flagged
    assert "document-url" not in flagged
    assert "required-housing" not in flagged


def test_get_field_datatype_name_uses_field_datatype_map():
    field_datatype_map = {"reference": "string"}
    phase = HarmonisePhase(field_datatype_map=field_datatype_map)
    datatype_name = phase.get_field_datatype_name("reference")
    assert datatype_name == "string"


def test_get_field_datatype_name_raises_error_for_missing_mapping():
    field_datatype_map = {}
    phase = HarmonisePhase(field_datatype_map=field_datatype_map)
    with pytest.raises(ValueError):
        phase.get_field_datatype_name("reference")


def test_validate_categorical_fields():
    specification = Specification("tests/data/specification")

    issues = IssueLog()

    h = HarmonisePhase(
        specification.get_field_datatype_map(),
        issues=issues,
        dataset="tree-preservation-zone",
        valid_category_values={
            "tree-preservation-zone-type": ["area", "group", "woodland"]
        },
    )

    reader = FakeDictReader(
        [
            {
                "reference": "1",
                "name": "Test TPO 1",
                "description": "Test",
                "tree-preservation-zone-type": "area",
            },
            {
                "reference": "2",
                "name": "Test TPO 2",
                "description": "Test",
                "tree-preservation-zone-type": "other",
            },
            {
                "reference": "3",
                "name": "Test TPO 3",
                "description": "Test",
                "tree-preservation-zone-type": "",
            },
        ],
    )

    output = list(h.process(reader))

    assert len(output) == 3
    # check the fields are set in the output
    assert output[0]["row"]["tree-preservation-zone-type"] == "area"
    assert output[1]["row"]["tree-preservation-zone-type"] == "other"
    assert output[2]["row"]["tree-preservation-zone-type"] == ""

    assert len(issues.rows) == 1
    # but we get an issue generated
    assert issues.rows[0]["issue-type"] == "invalid category value"


def test_validate_categorical_field_dataset():
    specification = Specification("tests/data/specification")

    issues = IssueLog()

    h = HarmonisePhase(
        specification.get_field_datatype_map(),
        issues=issues,
        dataset="conservation-area-document",
        valid_category_values={
            "document-type": [
                "area-appraisal",
                "notice",
                "designa",
                "area-map",
                "MAP-TO-VALID-VALUE",
            ]
        },
    )

    reader = FakeDictReader(
        [
            {
                "reference": "1",
                "document-type": "notice",
            },
            {
                "reference": "2",
                "document-type": "other",
            },
            {
                "reference": "3",
                "document-type": "area appraisal",
            },
            {
                "reference": "4",
                "document-type": "area-appraisal",
            },
            {
                "reference": "5",
                "document-type": "Area Appraisal",
            },
            {
                "reference": "6",
                "document-type": "map to valid value",
            },
            {
                "reference": "7",
                "document-type": "MAP-TO-VALID-VALUE",
            },
            {
                "reference": "8",
                "document-type": "MAP - TO-VALID-VALUE",
            },
        ],
    )

    output = list(h.process(reader))

    assert len(output) == 8
    # check the fields are set in the output
    assert output[0]["row"]["document-type"] == "notice"
    assert output[1]["row"]["document-type"] == "other"
    assert output[2]["row"]["document-type"] == "area-appraisal"
    assert output[3]["row"]["document-type"] == "area-appraisal"
    assert output[4]["row"]["document-type"] == "area-appraisal"
    assert output[5]["row"]["document-type"] == "MAP-TO-VALID-VALUE"
    assert output[6]["row"]["document-type"] == "MAP-TO-VALID-VALUE"
    assert output[7]["row"]["document-type"] == "MAP-TO-VALID-VALUE"

    assert len(issues.rows) == 1
    # but we get an issue generated
    assert issues.rows[0]["issue-type"] == "invalid category value"


def test_validate_categorical_field_with_semicolon_separated_values():
    field_datatype_map = {
        "reference": "string",
        "permitted-development-rights": "string",
    }
    issues = IssueLog()

    h = HarmonisePhase(
        field_datatype_map,
        issues=issues,
        dataset="article-4-direction-area",
        valid_category_values={
            "permitted-development-rights": ["6A", "6B", "6C", "6E"]
        },
    )

    reader = FakeDictReader(
        [
            {
                "reference": "1",
                "permitted-development-rights": "6A;6B;6C;6E",
            },
            {
                "reference": "2",
                "permitted-development-rights": "6A;made-up-code;6C",
            },
        ],
    )

    output = list(h.process(reader))

    assert len(output) == 2
    assert output[0]["row"]["permitted-development-rights"] == "6A;6B;6C;6E"
    assert output[1]["row"]["permitted-development-rights"] == "6A;made-up-code;6C"

    assert len(issues.rows) == 1
    assert issues.rows[0]["field"] == "permitted-development-rights"
    assert issues.rows[0]["issue-type"] == "invalid category value"
    assert issues.rows[0]["value"] == "made-up-code"


def test_harmonise_geox_geoy():
    field_datatye_map = {
        "GeoX": "string",
        "GeoY": "string",
    }
    issues = IssueLog()

    h = HarmonisePhase(field_datatype_map=field_datatye_map, issues=issues)
    reader = FakeDictReader(
        [
            {"GeoX": "-1.543611", "GeoY": "53.7975"},
            {"GeoX": "3.141329", "GeoY": "42.25472"},
        ]
    )
    output = list(h.process(reader))

    assert len(output) == 2
    assert output[0]["row"] == {"GeoX": "-1.543611", "GeoY": "53.7975"}
    assert output[1]["row"] == {}

    assert len(issues.rows) == 1
    assert "out of bounds" in issues.rows[0]["issue-type"]


@pytest.mark.parametrize(
    "endpoint_plugins,expected",
    [
        (["arcgis"], "1970-01-01"),
        (["arcgis", ""], "1970-01-01"),
        (["wfs", "arcgis"], "1970-01-01"),
        ([], ""),
        ([""], ""),
        (["wfs"], ""),
    ],
)
def test_harmonise_uses_the_arcgis_encoding_when_any_endpoint_supplies_it(
    endpoint_plugins, expected
):
    """A resource can be collected from more than one endpoint and those endpoints need not share
    a plugin, so this has to make a choice. ArcGIS wins if any of them used it: requiring all of
    them would leave a single mixed resource still guessing, which is the behaviour being removed.
    """
    h = HarmonisePhase(
        field_datatype_map={"start-date": "datetime"},
        issues=IssueLog(),
        endpoint_plugins=endpoint_plugins,
    )

    assert h.harmonise_field("start-date", "0") == expected


def test_harmonise_defaults_to_no_endpoint_plugins():
    """Every existing caller omits endpoint_plugins, so the default has to leave behaviour
    exactly as it was."""
    h = HarmonisePhase(field_datatype_map={"start-date": "datetime"}, issues=IssueLog())

    assert h.endpoint_plugins == set()
    assert h.date_plugin() == ""


def test_harmonise_blank_site_reference_is_not_a_missing_value():
    """SiteReference is brownfield-land's name for reference, raised as missing reference instead"""
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={"SiteReference": "string", "SiteNameAddress": "string"},
        issues=issues,
        dataset="brownfield-land",
    )
    reader = FakeDictReader([{"SiteReference": "", "SiteNameAddress": ""}])

    output = list(h.process(reader))

    assert len(output) == 1
    assert [issue["field"] for issue in issues.rows] == ["SiteNameAddress"]


def test_offshore_geometry_is_only_allowed_for_infrastructure_project():
    offshore_geometry = "MULTIPOLYGON (((0 0, 0.1 0, 0.1 0.1, 0 0.1, 0 0)))"

    infrastructure_issues = IssueLog()
    infrastructure_phase = HarmonisePhase(
        field_datatype_map={"geometry": "multipolygon"},
        issues=infrastructure_issues,
        dataset="infrastructure-project",
    )

    result = infrastructure_phase.harmonise_field("geometry", offshore_geometry)

    assert result
    assert not any(
        issue["issue-type"] == "WGS84 out of bounds of England"
        for issue in infrastructure_issues.rows
    )

    conservation_issues = IssueLog()
    conservation_phase = HarmonisePhase(
        field_datatype_map={"geometry": "multipolygon"},
        issues=conservation_issues,
        dataset="conservation-area",
    )

    result = conservation_phase.harmonise_field("geometry", offshore_geometry)

    assert result == ""
    assert any(
        issue["issue-type"] == "WGS84 out of bounds of England"
        for issue in conservation_issues.rows
    )


@pytest.mark.parametrize("fieldname", ["hectares", "Hectares"])
@pytest.mark.parametrize(
    "value,expected,issue_types",
    [
        ("0.0009", "", ["too small"]),
        ("0.005", "0.005", ["smaller than expected"]),
        ("2.5", "2.5", []),
        ("250", "250", ["larger than expected"]),
        ("44000", "", ["too large"]),
    ],
)
def test_harmonise_checks_brownfield_hectares_range(
    fieldname, value, expected, issue_types
):
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={fieldname: "decimal"},
        issues=issues,
        dataset="brownfield-land",
    )

    assert h.harmonise_field(fieldname, value) == expected
    assert [issue["issue-type"] for issue in issues.rows] == issue_types


def test_harmonise_hectare_limits_only_apply_to_brownfield_land():
    """The thresholds came from brownfield data, so other datasets keep the defaults."""
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={"hectares": "decimal"},
        issues=issues,
        dataset="conservation-area",
    )

    assert h.decimal_limits("hectares") == {}
    assert h.harmonise_field("hectares", "44000") == "44000"
    assert issues.rows == []


@pytest.mark.parametrize(
    "min_field,max_field",
    [
        ("NetDwellingsRangeFrom", "NetDwellingsRangeTo"),
        ("minimum-net-dwellings", "maximum-net-dwellings"),
    ],
)
def test_harmonise_brownfield_max_less_than_min(min_field, max_field):
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={min_field: "integer", max_field: "integer"},
        issues=issues,
        dataset="brownfield-land",
    )
    reader = FakeDictReader([{min_field: "10", max_field: "5"}])

    output = list(h.process(reader))

    assert output[0]["row"] == {min_field: "10", max_field: "5"}, "values unchanged"
    assert len(issues.rows) == 1
    assert issues.rows[0]["field"] == max_field
    assert issues.rows[0]["issue-type"] == "max less than min"
    assert issues.rows[0]["value"] == "5"


@pytest.mark.parametrize(
    "min_value,max_value",
    [
        ("5", "10"),  # max greater than min
        ("10", "10"),  # max equal to min
        ("", "5"),  # min blank
        ("10", ""),  # max blank
        ("", ""),  # both blank
        ("ten", "5"),  # min invalid, logged as invalid integer only
        ("10", "five"),  # max invalid, logged as invalid integer only
    ],
)
def test_harmonise_brownfield_max_less_than_min_not_flagged(min_value, max_value):
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={
            "NetDwellingsRangeFrom": "integer",
            "NetDwellingsRangeTo": "integer",
        },
        issues=issues,
        dataset="brownfield-land",
    )
    reader = FakeDictReader(
        [{"NetDwellingsRangeFrom": min_value, "NetDwellingsRangeTo": max_value}]
    )

    list(h.process(reader))

    assert "max less than min" not in [issue["issue-type"] for issue in issues.rows]


def test_harmonise_max_less_than_min_only_applies_to_brownfield_land():
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={
            "minimum-net-dwellings": "integer",
            "maximum-net-dwellings": "integer",
        },
        issues=issues,
        dataset="conservation-area",
    )
    reader = FakeDictReader(
        [{"minimum-net-dwellings": "10", "maximum-net-dwellings": "5"}]
    )

    list(h.process(reader))

    assert issues.rows == []


def test_harmonise_conservation_area_start_date_before_designation_date():
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={"designation-date": "datetime", "start-date": "datetime"},
        issues=issues,
        dataset="conservation-area",
    )
    reader = FakeDictReader(
        [{"designation-date": "1990-10-24", "start-date": "1990-10-23"}]
    )

    output = list(h.process(reader))

    assert output[0]["row"] == {
        "designation-date": "1990-10-24",
        "start-date": "1990-10-23",
    }, "values unchanged"
    assert len(issues.rows) == 1
    assert issues.rows[0]["field"] == "start-date"
    assert issues.rows[0]["issue-type"] == "start-date before designation-date"
    assert issues.rows[0]["value"] == "1990-10-23"


@pytest.mark.parametrize(
    "designation_date,start_date",
    [
        ("1990-10-23", "1990-10-24"),  # start-date later
        ("1990-10-24", "1990-10-24"),  # same date
        ("", "1990-10-24"),  # designation-date blank
        ("1990-10-24", ""),  # start-date blank
        ("", ""),  # both blank
        # invalid dates are logged as invalid date only
        ("not a date", "1990-10-24"),
        ("1990-10-24", "not a date"),
        # designation-date far past is logged as far-past-date only
        ("1899-12-30", "1975-07-16"),
    ],
)
def test_harmonise_conservation_area_start_date_before_designation_date_not_flagged(
    designation_date, start_date
):
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={"designation-date": "datetime", "start-date": "datetime"},
        issues=issues,
        dataset="conservation-area",
    )
    reader = FakeDictReader(
        [{"designation-date": designation_date, "start-date": start_date}]
    )

    list(h.process(reader))

    assert "start-date before designation-date" not in [
        issue["issue-type"] for issue in issues.rows
    ]


def test_harmonise_start_date_before_designation_date_only_applies_to_conservation_area():
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={"designation-date": "datetime", "start-date": "datetime"},
        issues=issues,
        dataset="tree-preservation-zone",
    )
    reader = FakeDictReader(
        [{"designation-date": "1990-10-24", "start-date": "1990-10-23"}]
    )

    list(h.process(reader))

    assert issues.rows == []


@pytest.mark.parametrize(
    "value,expected,flagged",
    [
        ("1899-12-30", "", True),
        ("1966-12-31", "", True),
        ("1967-01-01", "1967-01-01", False),
        ("1975-07-16", "1975-07-16", False),
    ],
)
def test_harmonise_conservation_area_designation_date_far_past(
    value, expected, flagged
):
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={"designation-date": "datetime"},
        issues=issues,
        dataset="conservation-area",
    )

    assert h.harmonise_field("designation-date", value) == expected
    assert (
        "far-past-date" in [issue["issue-type"] for issue in issues.rows]
    ) == flagged


@pytest.mark.parametrize(
    "dataset,fieldname",
    [
        # start-date keeps the default
        ("conservation-area", "start-date"),
        # other datasets keep the default
        ("tree-preservation-zone", "designation-date"),
    ],
)
def test_harmonise_far_past_date_default(dataset, fieldname):
    issues = IssueLog()
    h = HarmonisePhase(
        field_datatype_map={fieldname: "datetime"},
        issues=issues,
        dataset=dataset,
    )

    assert h.harmonise_field(fieldname, "1899-12-30") == "1899-12-30"
    assert h.harmonise_field(fieldname, "1799-12-30") == ""
    assert [issue["issue-type"] for issue in issues.rows] == ["far-past-date"]
