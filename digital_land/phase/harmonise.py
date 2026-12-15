from datetime import datetime, date
from .phase import Phase
from calendar import monthrange
from decimal import Decimal
from digital_land.datatype.point import PointDataType
from digital_land.datatype.factory import datatype_factory
import shapely.wkt
import re
import logging


logger = logging.getLogger(__name__)

# Storing mandatory fields in dict for now until added to specification
MANDATORY_FIELDS_DICT = {
    "article-4-direction": [
        "reference",
        "name",
        "document-url",
        "documentation-url",
    ],
    "article-4-direction-area": [
        "reference",
        "geometry",
        "name",
        "permitted-development-rights",
        "article-4-direction",
    ],
    "conservation-area": [
        "reference",
        "geometry",
        "name",
    ],
    "conservation-area-document": [
        "reference",
        "name",
        "conservation-area",
        "document-url",
        "documentation-url",
        "document-type",
    ],
    "tree-preservation-order": [
        "reference",
        "document-url",
        "documentation-url",
    ],
    "tree-preservation-zone": [
        "reference",
        "geometry",
        "tree-preservation-order",
    ],
    "listed-building-outline": [
        "reference",
        "geometry",
        "name",
        "listed-building",
    ],
    "tree": [
        "reference",
        "point",
        "geometry",
        "tree-preservation-order",
    ],
    "brownfield-land": [
        "OrganisationURI",
        "SiteReference",
        "SiteNameAddress",
        "GeoX",
        "GeoY",
    ],
    "developer-agreement": [
        "reference",
    ],
    "developer-agreement-contribution": [
        "reference",
    ],
    "developer-agreement-transaction": [
        "reference",
    ],
    "infrastructure-funding-statement": [
        "reference",
    ],
    "plan-timetable": [
        "reference",
        "plan",
        "plan-event",
        "event-date",
        "entry-date",
    ],
    "local-plan": [
        "reference",
        "name",
        "description",
        "dataset",
        "period-start-date",
        "local-planning-authorities",
        "documentation-url",
        "entry-date",
    ],
    "supplementary-plan": [
        "reference",
        "name",
        "description",
        "dataset",
        "period-start-date",
        "local-planning-authorities",
        "documentation-url",
        "entry-date",
    ],
    "minerals-plan": [
        "reference",
        "name",
        "description",
        "dataset",
        "period-start-date",
        "minerals-and-waste-planning-authorities",
        "documentation-url",
        "document-count",
        "entry-date",
    ],
    "waste-plan": [
        "reference",
        "name",
        "description",
        "dataset",
        "period-start-date",
        "minerals-and-waste-planning-authorities",
        "documentation-url",
        "document-count",
        "entry-date",
    ],
}

FAR_FUTURE_YEARS_AHEAD = 50

HECTARE_LIMITS = {
    "minimum": Decimal("0.001"),
    "soft_minimum": Decimal("0.01"),
    "soft_maximum": Decimal("100"),
    "maximum": Decimal("1000"),
}

FIELD_DECIMAL_LIMITS = {
    ("brownfield-land", "hectares"): HECTARE_LIMITS,
    ("brownfield-land", "Hectares"): HECTARE_LIMITS,
}

# (min field, max field) pairs where the max value must not be less than the min value
# brownfield-land lists both its column names and the fields they are migrated to
FIELD_MIN_MAX_PAIRS = {
    "brownfield-land": [
        ("NetDwellingsRangeFrom", "NetDwellingsRangeTo"),
        ("minimum-net-dwellings", "maximum-net-dwellings"),
    ],
}

# earliest dates allowed for a field, replacing the default far past date
# conservation areas were introduced by the Civic Amenities Act 1967
FIELD_FAR_PAST_DATES = {
    ("conservation-area", "designation-date"): date(1967, 1, 1),
}

# (earlier field, later field, issue type) where the later date must not be before the earlier date
FIELD_DATE_ORDER_PAIRS = {
    "conservation-area": [
        ("designation-date", "start-date", "start-date before designation-date"),
    ],
}


class HarmonisePhase(Phase):
    def __init__(
        self,
        field_datatype_map,
        issues=None,
        dataset=None,
        valid_category_values={},  # { field: list of valid values }
        endpoint_plugins=(),  # collector plugins of the endpoints this resource came from
    ):
        self.field_datatype_map = field_datatype_map
        self.issues = issues
        self.dataset = dataset
        self.valid_category_values = valid_category_values
        self.endpoint_plugins = set(endpoint_plugins)

    def get_field_datatype_name(self, fieldname):
        try:
            return self.field_datatype_map[fieldname]
        except KeyError:
            raise ValueError(f"field {fieldname} does not have a datatype mapping")

    def date_plugin(self):
        """The collector plugin to interpret date values with, or "" to fall back to guessing.

        A resource can be collected from more than one endpoint and those endpoints need not share
        a plugin, so this has to make a choice.
        """
        return "arcgis" if "arcgis" in self.endpoint_plugins else ""

    def decimal_limits(self, fieldname):
        """Range limits to check a decimal field against, or {} for the datatype defaults."""
        return FIELD_DECIMAL_LIMITS.get((self.dataset, fieldname), {})

    def far_past_date(self, fieldname):
        """Dates before this are logged as far-past-date and blanked."""
        return FIELD_FAR_PAST_DATES.get((self.dataset, fieldname), date(1799, 12, 31))

    def harmonise_field(self, fieldname, value):
        if not value:
            return ""

        self.issues.fieldname = fieldname
        datatype_name = self.get_field_datatype_name(fieldname)
        if datatype_name == "datetime":
            # add defaullt configuration for datetime
            far_past_date = self.far_past_date(fieldname)
            far_future_date = self._get_far_future_date(FAR_FUTURE_YEARS_AHEAD)
            datatype = datatype_factory(
                datatype_name=datatype_name,
                far_past_date=far_past_date,
                far_future_date=far_future_date,
                plugin=self.date_plugin(),
            )
        elif datatype_name == "decimal":
            datatype = datatype_factory(
                datatype_name=datatype_name,
                **self.decimal_limits(fieldname),
            )
        # for datetimes add default far past and far future issue types
        else:
            datatype = datatype_factory(datatype_name=datatype_name)

        if (
            self.dataset == "infrastructure-project"
            and fieldname in {"geometry", "point"}
            and datatype_name in {"multipolygon", "point"}
        ):
            return datatype.normalise(
                value,
                issues=self.issues,
                check_boundary=False,
            )

        return datatype.normalise(value, issues=self.issues)

    def category_values(self, value):
        return [v.strip() for v in value.split(";") if v.strip()]

    def process(self, stream):

        for block in stream:
            row = block["row"]
            self.issues.resource = block["resource"]
            self.issues.line_number = block["line-number"]
            self.issues.entry_number = block["entry-number"]

            o = {}

            # Categorical field check
            for field in row:
                if field in self.valid_category_values.keys():
                    value = row[field]
                    if value:
                        harmonised_values = []
                        for raw_value in self.category_values(value):
                            normalised_value = re.sub(
                                r"(\b\s\-+\s\b)|(\b\s\b)",
                                "-",
                                raw_value.replace(r"\s", "-"),
                            )
                            matching_value = next(
                                (
                                    v
                                    for v in self.valid_category_values[field]
                                    if v.lower() == normalised_value.lower()
                                ),
                                None,
                            )
                            if matching_value:
                                # use exact value from self.valid_category_values
                                # TODO: log a warning where we've replaced spaces to match categorical value
                                harmonised_values.append(matching_value)
                            else:
                                self.issues.log_issue(
                                    field, "invalid category value", raw_value
                                )
                                harmonised_values.append(raw_value)
                        row[field] = ";".join(harmonised_values)
                o[field] = self.harmonise_field(field, row[field])

            # remove future entry dates
            for field in ["entry-date", "LastUpdatedDate"]:
                if (
                    o.get(field, "")
                    and datetime.strptime(o[field][:10], "%Y-%m-%d").date()
                    > datetime.today().date()
                ):
                    self.issues.log_issue(
                        field,
                        "future entry-date",
                        row[field],
                        f"{field} must be today or in the past",
                    )
                    o[field] = ""

            # fix point geometry
            # TBD: generalise as a co-constraint
            if set(["GeoX", "GeoY"]).issubset(row.keys()):
                self.issues.fieldname = "GeoX,GeoY"

                point = PointDataType()
                try:
                    geometry = point.normalise(
                        [o["GeoX"], o["GeoY"]], issues=self.issues
                    )
                    if geometry:
                        point_geometry = shapely.wkt.loads(geometry)
                        x, y = point_geometry.coords[0]
                        (o["GeoX"], o["GeoY"]) = [str(x), str(y)]
                    else:
                        # Remove the invalid point
                        del o["GeoX"]
                        del o["GeoY"]
                except Exception as e:
                    logger.error(
                        f"Exception occurred while fetching geoX, geoY coordinates: {e}"
                    )
            # TODO need to identify why below exists and possibly remove
            # ensure typology fields are a CURIE
            for typology in ["organisation", "geography", "document"]:
                value = o.get(typology, "")
                if value and ":" not in value:
                    o[typology] = "%s:%s" % (self.dataset, value)

            mandatory_fields = MANDATORY_FIELDS_DICT.get(self.dataset)

            # Check for missing values in mandatory fields
            # Only checking fields given to us - not checking for missing fields
            # One of geometry or point must not be empty if either field is given
            for field in row:
                if field in ["geometry", "point"]:
                    if (row.get("geometry") == "" or row.get("geometry") is None) and (
                        row.get("point") == "" or row.get("point") is None
                    ):
                        self.issues.log_issue(
                            field,
                            "missing value",
                            "",
                            f"{field} missing",
                        )
                # a blank reference is raised as missing reference by EntityReferencePhase
                # (SiteReference is brownfield-land's name for reference until it is migrated)
                elif (
                    mandatory_fields
                    and field in mandatory_fields
                    and field not in ["reference", "SiteReference"]
                ):
                    if row.get(field) == "" or row.get(field) is None:
                        self.issues.log_issue(
                            field,
                            "missing value",
                            "",
                            f"{field} missing",
                        )

            # check max values are not less than min values
            # only when both are given - invalid values have already been blanked
            for min_field, max_field in FIELD_MIN_MAX_PAIRS.get(self.dataset, []):
                min_value = o.get(min_field, "")
                max_value = o.get(max_field, "")
                if min_value and max_value and int(max_value) < int(min_value):
                    self.issues.log_issue(
                        max_field,
                        "max less than min",
                        max_value,
                        f"{max_field} ({max_value}) must not be less than "
                        f"{min_field} ({min_value})",
                    )

            # check later dates are not before earlier dates
            # only when both are given - invalid and far past dates have already been blanked
            for earlier_field, later_field, issue_type in FIELD_DATE_ORDER_PAIRS.get(
                self.dataset, []
            ):
                earlier_value = o.get(earlier_field, "")
                later_value = o.get(later_field, "")
                # harmonised dates are YYYY-MM-DD so compare as strings
                if earlier_value and later_value and later_value < earlier_value:
                    self.issues.log_issue(
                        later_field,
                        issue_type,
                        later_value,
                        f"{later_field} ({later_value}) must not be before "
                        f"{earlier_field} ({earlier_value})",
                    )

            # migrate wikipedia URLs to a reference compatible with dbpedia CURIEs with a wikipedia-en prefix
            if row.get("wikipedia", "").startswith("http"):
                self.issues.log_issue(
                    "wikipedia", "removed URI prefix", row["wikipedia"]
                )
                o["wikipedia"] = row["wikipedia"].replace(
                    "https://en.wikipedia.org/wiki/", ""
                )
            block["row"] = o

            yield block

    def _get_far_future_date(self, number_of_years_ahead: int):
        today = date.today()
        y = today.year + number_of_years_ahead
        # keep same month/day if possible (handles Feb 29 & short months)
        last_day = monthrange(y, today.month)[1]
        day = min(today.day, last_day)
        return today.replace(year=y, day=day)
