from enum import Enum
import os
import csv
import functools
import importlib.util
import logging
import polars as pl
from pathlib import Path
from typing import Dict, List, Optional

from digital_land.utils.hash_utils import hash_file
from digital_land.utils.transform_keys import transform_keys

from digital_land.organisation import Organisation

from digital_land.phase.map import normalise
from digital_land.phase.lookup import key as lookup_key
from digital_land.schema import Schema

from digital_land.phase.combine import FactCombinePhase
from digital_land.phase.concat import ConcatFieldPhase
from digital_land.phase.convert import ConvertPhase
from digital_land.phase.default import DefaultPhase
from digital_land.phase.factor import FactorPhase
from digital_land.phase.filter import FilterPhase
from digital_land.phase.harmonise import HarmonisePhase
from digital_land.phase.lookup import EntityLookupPhase, FactLookupPhase
from digital_land.phase.map import MapPhase
from digital_land.phase.migrate import MigratePhase
from digital_land.phase.normalise import NormalisePhase
from digital_land.phase.organisation import OrganisationPhase
from digital_land.phase.parse import ParsePhase
from digital_land.phase.patch import PatchPhase
from digital_land.phase.pivot import PivotPhase
from digital_land.phase.prefix import EntityPrefixPhase
from digital_land.phase.priority import PriorityPhase
from digital_land.phase.prune import FieldPrunePhase, EntityPrunePhase, FactPrunePhase
from digital_land.phase.reference import EntityReferencePhase, FactReferencePhase
from digital_land.phase.save import SavePhase

from digital_land.log import (
    DatasetResourceLog,
    IssueLog,
    ColumnFieldLog,
    ConvertedResourceLog,
)

from digital_land.check import duplicate_reference_check


class PipelineStatus(Enum):
    INITIALISED = 1
    RUNNING = 2
    COMPLETE = 3
    ERROR = 4
    FAILED = 5


def count_distinct_entities(csv_path):
    entity = pl.col("entity").cast(pl.Utf8).str.strip_chars()

    return (
        pl.scan_csv(csv_path)
        .select(
            entity.filter(entity.is_not_null() & (entity != ""))
            .n_unique()
            .alias("entity_count")
        )
        .collect()
        .item()
    )


def chain_phases(phases):
    def add(f, g):
        return lambda x: g.process(f(x))

    return functools.reduce(add, phases, lambda phase: phase)


def run_pipeline(*args):
    """Backward compatible wrapper.

    Prefer calling `Pipeline.run(*phases)` on a configured Pipeline instance.
    """
    logging.debug(f"run_pipeline {args}")
    Pipeline.run_phases(*args)


# TODO should we remove loading from init? it makes it harder to test
# and what if you only wanted to load specific files
# TODO replace with config models to manage configuration, pipeline to move to a transform class with phases
class Pipeline:
    def __init__(self, path, dataset, specification=None, config=None):
        self.dataset = dataset
        self.name = dataset
        self.path = path
        self._status = PipelineStatus.INITIALISED

        # Pipeline configuration tables
        self.column = {}
        self.filter = {}
        self.skip_pattern = {}
        self.patch = {}
        self.default_field = {}
        self.default_value = {}
        self.combine_field = {}
        self.concat = {}
        self.migrate = {}
        self.lookup = {}
        self.lookup_rule = {}
        self.redirect_lookup = {}

        self.specification = specification
        self.config = config

        # TODO These are to be moved to config class loading and management
        self.load_column()
        self.load_skip_patterns()
        self.load_patch()
        self.load_default_fields()
        self.load_default_values()
        self.load_concat()
        self.load_combine_fields()
        self.load_migrate()
        self.load_lookup()
        self.load_lookup_rule()
        self.load_redirect_lookup()
        self.load_filter()

    def file_reader(self, filename):
        # read a file from the pipeline path, ignore if missing
        path = os.path.join(self.path, filename)
        if not os.path.isfile(path):
            return []
        logging.debug(f"load {path}")
        return csv.DictReader(open(path))

    def reader(self, filename):
        for row in self.file_reader(filename):
            row["dataset"] = row.get("dataset", "") or row.get("pipeline", "")
            if row["dataset"] and row["dataset"] != self.name:
                continue
            yield row

    def load_column(self):
        for row in self.reader("column.csv"):
            resource = row.get("resource", "")
            endpoint = row.get("endpoint", "")

            if resource:
                record = self.column.setdefault(resource, {})
            elif endpoint:
                record = self.column.setdefault(endpoint, {})
            else:
                record = self.column.setdefault("", {})

            # migrate column.csv
            row["column"] = row.get("column", "") or row["pattern"]
            row["field"] = row.get("field", "") or row["value"]

            record[normalise(row["column"])] = row["field"]

    def load_filter(self):
        for row in self.reader("filter.csv"):
            resource = row.get("resource", "")
            endpoint = row.get("endpoint", "")

            if resource:
                record = self.filter.setdefault(resource, {})
            elif endpoint:
                record = self.filter.setdefault(endpoint, {})
            else:
                record = self.filter.setdefault("", {})

            record[row["field"]] = row["pattern"]

    def load_skip_patterns(self):
        for row in self.reader("skip.csv"):
            resource = row.get("resource", "")
            endpoint = row.get("endpoint", "")

            if resource:
                record = self.skip_pattern.setdefault(resource, [])
            elif endpoint:
                record = self.skip_pattern.setdefault(endpoint, [])
            else:
                record = self.skip_pattern.setdefault("", [])

            record.append(row["pattern"])

    def load_patch(self):
        for row in self.reader("patch.csv"):
            resource = row.get("resource", "")
            endpoint = row.get("endpoint", "")

            if resource:
                record = self.patch.setdefault(resource, {})
            elif endpoint:
                record = self.patch.setdefault(endpoint, {})
            else:
                record = self.patch.setdefault("", {})

            row["field"] = row.get("field", "")
            row["pattern"] = row.get("pattern", "")

            record = record.setdefault(row["field"], {})
            record[row["pattern"]] = row["value"]

    def load_default_fields(self):
        # TBD: rename default-field.csv
        for row in self.reader("default.csv"):
            resource = row.get("resource", "")
            endpoint = row.get("endpoint", "")

            if resource:
                record = self.default_field.setdefault(resource, {})
            elif endpoint:
                record = self.default_field.setdefault(endpoint, {})
            else:
                record = self.default_field.setdefault("", {})

            record.setdefault(row["field"], []).append(row["default-field"])

    def load_default_values(self):
        for row in self.reader("default-value.csv"):
            record = self.default_value.setdefault(row.get("endpoint", ""), {})
            record[row["field"]] = row["value"]

    def load_combine_fields(self):
        for row in self.reader("combine.csv"):
            record = self.combine_field.setdefault(row.get("endpoint", ""), {})
            record[row["field"]] = row["separator"]

    def load_concat(self):
        for row in self.reader("concat.csv"):
            resource = row.get("resource", "")
            endpoint = row.get("endpoint", "")

            if resource:
                record = self.concat.setdefault(resource, {})
            elif endpoint:
                record = self.concat.setdefault(endpoint, {})
            else:
                record = self.concat.setdefault("", {})

            # record = self.concat.setdefault(row["resource"], {})
            record[row["field"]] = {
                "fields": row["fields"].split(";"),
                "separator": row["separator"],
                "prepend": row.get("prepend", ""),
                "append": row.get("append", ""),
            }

    # TBD: remove this table, should come from specification replacement-field
    def load_migrate(self):
        for row in self.reader("transform.csv"):
            if row["replacement-field"] == "":
                continue

            if row["replacement-field"] in self.migrate:
                raise ValueError(
                    "replacement-field %s has more than one entry"
                    % row["replacement-field"]
                )

            self.migrate[row["replacement-field"]] = row["field"]

    def load_lookup(self):
        for row in self.file_reader("lookup.csv"):
            # migrate old lookup.csv files
            entry_number = row.get("entry-number", "")
            prefix = (
                row.get("prefix", "")
                or row.get("dataset", "")
                or row.get("pipeline", "")
            )
            reference = row.get("reference", "") or row.get("value", "")
            organisation = row.get("organisation", "")
            # TODO  remove this replacement for local-authority-eng now that migration is complete
            organisation = organisation.replace(
                "local-authority-eng", "local-authority"
            )

            # composite key, ordered by specificity
            resource_lookup = self.lookup.setdefault(row.get("resource", ""), {})
            resource_lookup[
                lookup_key(
                    entry_number=entry_number,
                    prefix=prefix,
                    reference=reference,
                    organisation=organisation,
                )
            ] = row["entity"]

    def load_lookup_rule(self):
        # optional: collections without a lookup-rule.csv simply have no rules
        rows = list(self.file_reader("lookup-rule.csv"))
        if not rows:
            return

        # validate columns against the schema; "pipeline" is an accepted
        # legacy alias for the prefix/dataset column
        allowed_fields = set(Schema("lookup-rule").fieldnames) | {"pipeline"}
        observed_fields = set().union(*(row.keys() for row in rows))
        unexpected = observed_fields - allowed_fields
        if unexpected:
            raise RuntimeError(
                "unexpected columns in lookup-rule.csv: "
                f"{', '.join(sorted(unexpected))}"
            )

        rule_count = 0
        for row in rows:
            prefix = (
                row.get("prefix", "")
                or row.get("dataset", "")
                or row.get("pipeline", "")
            )
            organisation = row.get("organisation", "").replace(
                "local-authority-eng", "local-authority"
            )
            resource = row.get("resource", "")

            if (
                row.get("offset", "")
                and row.get("entity-minimum", "")
                and row.get("entity-maximum", "")
            ):
                rule = {
                    "prefix": prefix,
                    "organisation": organisation,
                    "offset": int(row["offset"]),
                    "entity-minimum": int(row["entity-minimum"]),
                    "entity-maximum": int(row["entity-maximum"]),
                }
                self.lookup_rule.setdefault(resource, []).append(rule)
                rule_count += 1

        if rule_count == 0:
            logging.warning(
                "lookup-rule.csv was found but produced no valid rules; "
                "check the offset, entity-minimum and entity-maximum columns"
            )

    def load_redirect_lookup(self):
        for row in self.file_reader("old-entity.csv"):
            old_entity = row.get("old-entity", "")
            entity = row.get("entity", "")
            status = row.get("status", "")
            if old_entity and status:
                self.redirect_lookup[old_entity] = {"entity": entity, "status": status}

    def filters(self, resource="", endpoints=[]):
        d = self.filter.get("", {}).copy()

        for endpoint in endpoints:
            endpoint_filters = self.filter.get(endpoint, {})
            d.update(endpoint_filters)

        if resource:
            resource_filters = self.filter.get(resource, {})
            d.update(resource_filters)

        return d

    def columns(self, resource="", endpoints=[]):
        general_columns = self.column.get("", {})
        if not resource:
            return general_columns

        resource_columns = self.column.get(resource, {})
        endpoint_columns = {}
        for endpoint in endpoints:
            endpoint_columns = {**endpoint_columns, **self.column.get(endpoint, {})}

        result = {**endpoint_columns, **resource_columns}

        for key in general_columns:
            if key in result:
                continue
            if (
                general_columns[key] in endpoint_columns.values()
                or general_columns[key] in resource_columns.values()
            ):
                continue
            result[key] = general_columns[key]
        return result

    def skip_patterns(self, resource="", endpoints=[]):
        if not resource:
            return self.skip_pattern.get("", {})
        endpoint_patterns = []
        for endpoint in endpoints:
            endpoint_patterns.extend(self.skip_pattern.get(endpoint, []))

        return (
            self.skip_pattern.get(resource, [])
            + self.skip_pattern.get("", [])
            + endpoint_patterns
        )

    def patches(self, resource="", endpoints=[]):
        general_patch = self.patch.get("", {})
        if not resource:
            return general_patch

        resource_patch = self.patch.get(resource, {})
        endpoint_patch = {}

        for endpoint in endpoints:
            endpoint_patch = {**endpoint_patch, **self.patch.get(endpoint, {})}

        result = {**endpoint_patch, **resource_patch}

        # Merge any remaining general defaults into the result
        for field, patch in general_patch.items():
            if field not in result:
                result[field] = patch
            else:
                result[field] = {**patch, **result[field]}

        return result

    def default_fields(self, resource=None, endpoints=[]):
        config = self.default_field

        d = dict(config.get("", {}))

        for key, value in config.get(resource, {}).items():
            d[key] = value

        for endpoint in endpoints:
            for key, value in config.get(endpoint, {}).items():
                d[key] = value
        return d

    def default_values(self, endpoints=None):
        if endpoints is None:
            endpoints = []
        config = self.default_value
        d = config.get("", {})
        for endpoint in endpoints:
            for key, value in config.get(endpoint, {}).items():
                d[key] = value
        return d

    def combine_fields(self, endpoints=None):
        if endpoints is None:
            endpoints = []
        config = self.combine_field
        d = config.get("", {})
        for endpoint in endpoints:
            for key, value in config.get(endpoint, {}).items():
                d[key] = value
        return d

    def concatenations(self, resource=None, endpoints=[]):
        result = self.concat.get("", {})
        if resource:
            result.update(self.concat.get(resource, {}))

        for endpoint in endpoints:
            result.update(self.concat.get(endpoint, {}))

        return result

    def migrations(self):
        return self.migrate

    def lookups(self, resource=None):
        d = self.lookup.get("", {})
        if resource:
            d.update(self.lookup.get(resource, {}))
        return d

    def lookup_rules(self, resource=None):
        rules = list(self.lookup_rule.get("", []))
        if resource:
            rules.extend(self.lookup_rule.get(resource, []))
        return rules

    def redirect_lookups(self):
        return self.redirect_lookup

    def get_pipeline_callback(self):
        file = os.path.join(self.path, "pipeline-callback.py")
        spec = importlib.util.spec_from_file_location("pipeline-callback.py", file)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.PipelineCallback

    def init_logs(self, dataset, resource, organisation_path=None):
        self._status = PipelineStatus.RUNNING
        self.issue_log = IssueLog(dataset=dataset, resource=resource)
        self.column_field_log = ColumnFieldLog(dataset=dataset, resource=resource)
        self.dataset_resource_log = DatasetResourceLog(
            dataset=dataset, resource=resource
        )
        keys = transform_keys(
            self.path,
            specification_dir=self.specification.path if self.specification else None,
            organisation_path=organisation_path,
        )
        self.dataset_resource_log.code_version = keys.code_version
        self.dataset_resource_log.config_hash = keys.config_hash
        self.dataset_resource_log.specification_hash = keys.specification_hash
        self.dataset_resource_log.transform_version = keys.transform_version
        self.dataset_resource_log.organisation_hash = keys.organisation_hash
        self.converted_resource_log = ConvertedResourceLog(
            dataset=dataset, resource=resource
        )

    def save_logs(
        self,
        issue_path=None,
        column_field_path=None,
        dataset_resource_path=None,
        converted_resource_path=None,
    ):
        """Save logs to respective paths. Only saves when path is provided (not None).

        Returns:
            bool: True if all logs saved successfully, False otherwise."""
        if (
            self._status != PipelineStatus.COMPLETE
            and self._status != PipelineStatus.ERROR
            and self._status != PipelineStatus.FAILED
        ):
            logging.error("Cannot save logs for incomplete pipeline run")
            return False
        try:
            if issue_path:
                self.issue_log.apply_entity_map()
                self.issue_log.save(issue_path)
            if column_field_path:
                self.column_field_log.save(column_field_path)
            if dataset_resource_path:
                self.dataset_resource_log.save(dataset_resource_path)
            if converted_resource_path:
                self.converted_resource_log.save(converted_resource_path)
        except Exception as e:
            logging.error(f"Error saving logs: {e}")
            return False
        return True

    @staticmethod
    def compose(phases):
        def add(f, g):
            return lambda x: g.process(f(x))

        return functools.reduce(add, phases, lambda phase: phase)

    @staticmethod
    def run_phases(*phases):
        """Execute a sequence of phases by composing their `.process()` pipelines.

        Phases are expected to be objects with a `process(iterable)` method.
        Historically the chain has been started with `None`.
        """
        chain = chain_phases([phase for phase in phases if phase])
        stream = chain(None)
        for _row in stream:
            pass

    def run(self, *phases):
        logging.debug(f"running {self.name} through {phases}")
        self.run_phases(*phases)

    def record_rowless_conversion(self, header, map_phase):
        """Record whether a resource that converted but gave no data is a valid empty
        file for the dataset, or not data at all.

        No entities from at most one line means the resource held a header, a
        one-line message, or nothing. It is a valid empty file if it is an empty
        FeatureCollection, which converts to a lone WKT column, or if map_phase maps
        at least one of its columns to a dataset field. Anything else is not data,
        for example an error message sent with a 200.
        """
        rows = self.converted_resource_log.rows
        if not rows or rows[-1]["status"] != ConvertedResourceLog.Success:
            return
        if (
            self.dataset_resource_log.entity_count != 0
            or self.dataset_resource_log.line_count > 1
        ):
            return

        header = header or []
        mapped = map_phase.headers(header)
        if header == ["WKT"] or any(field != "IGNORE" for field in mapped.values()):
            self.converted_resource_log.set_status(ConvertedResourceLog.Empty)
        else:
            self.converted_resource_log.set_status(ConvertedResourceLog.NotData)

    def transform(
        self,
        input_path: str,
        output_path: Path,
        organisation: Organisation,
        resource: str,
        valid_category_values: Dict,
        endpoints: Optional[List[str]] = None,
        endpoint_plugins: Optional[List[str]] = None,
        organisations: Optional[List[str]] = None,
        entry_date: str = "",
        converted_path: Optional[str] = None,
        harmonised_output_path: Optional[str] = None,
        save_harmonised: bool = False,
        disable_lookups: bool = False,
    ) -> IssueLog:
        """Build and run the default resource -> transformed phase list.

        This mirrors the legacy `commands.pipeline_run()` phase wiring, but keeps
        the execution responsibility inside Pipeline.

        Args:
            input_path (str): Path to the input resource CSV file to transform (i.e. collection/resource/{file-hash}).
            output_path (Path): Path where the final transformed CSV will be written (i.e. transformed/{dataset-name}/{file-hash}.csv).
            organisation (Organisation): Organisation object containing org-specific lookups and mappings.
            resource (str): Resource file identifier (hash), TBD can be removed.
            valid_category_values (dict): Dictionary of valid category values per field from the API/specification.
            endpoints (list, optional): List of endpoint hashes/identifiers for this resource. Defaults to None.
            endpoint_plugins (list, optional): Collector plugins used by those endpoints, e.g. ["arcgis"]. Lets date
                values be decoded by their known encoding instead of inferred. Defaults to None.
            organisations (list, optional): List of organisation codes/identifiers associated with the resource. Defaults to None.
                If one is passed it becomes the default organisation for every row; if more than one, no default is applied and
                EntityLookupPhase resolves the entity once per organisation.
            entry_date (str, optional): Default entry-date value to apply to all records. Defaults to "".
            converted_path (str, optional): Path to save converted (pre-normalised) resource. Defaults to None.
            harmonised_output_path (str, optional): Path to save the harmonised/intermediate output. Defaults to None.
            save_harmonised (bool, optional): Whether to save the harmonised intermediate output. Defaults to False.
            disable_lookups (bool, optional): Whether to disable entity lookups and pruning phases. Defaults to False. (useful for checking data before lookups are applied)
        Returns:
            IssueLog: The completed issue log containing all data quality issues found during transformation.
        """
        if self.specification is None:
            raise ValueError("Pipeline.specification is required to build phases")
        if self.config is None:
            logging.info("Pipeline running without config set")

        endpoints = endpoints or []
        endpoint_plugins = endpoint_plugins or []
        organisations = organisations or []

        dataset = self.name
        schema = self.specification.pipeline[dataset]["schema"]
        intermediate_fieldnames = self.specification.intermediate_fieldnames(self)

        # TODO: Future loading from config class not from init()
        # i.e self.config.get_pipeline_columns(self.dataset)

        # load pipeline configuration files
        skip_patterns = self.skip_patterns(resource, endpoints)
        columns = self.columns(resource, endpoints=endpoints)
        concats = self.concatenations(resource, endpoints=endpoints)
        patches = self.patches(resource=resource, endpoints=endpoints)
        lookups = self.lookups(resource=resource)
        lookup_rules = self.lookup_rules(resource=resource)

        default_fields = self.default_fields(resource=resource, endpoints=endpoints)
        default_values = self.default_values(endpoints=endpoints)
        combine_fields = self.combine_fields(endpoints=endpoints)
        redirect_lookups = self.redirect_lookups()

        entity_range_min = self.specification.get_dataset_entity_min(dataset)
        entity_range_max = self.specification.get_dataset_entity_max(dataset)

        # init logs for this resource run and set current runtime resource, sets pipeline status to running
        self.init_logs(
            dataset,
            resource,
            organisation_path=getattr(organisation, "organisation_path", None),
        )

        # resource specific default values
        if len(organisations) == 1:
            default_values["organisation"] = organisations[0]

        # need an entry-date for all entries and for facts
        if entry_date and "entry-date" not in default_values:
            default_values["entry-date"] = entry_date

        parse_phase = ParsePhase()
        map_phase = MapPhase(
            fieldnames=intermediate_fieldnames,
            columns=columns,
            log=self.column_field_log,
        )

        phases = [
            ConvertPhase(
                path=input_path,
                dataset_resource_log=self.dataset_resource_log,
                converted_resource_log=self.converted_resource_log,
                output_path=converted_path,
            ),
            NormalisePhase(skip_patterns=skip_patterns),
            parse_phase,
            ConcatFieldPhase(concats=concats, log=self.column_field_log),
            FilterPhase(filters=self.filters(resource)),
            map_phase,
            FilterPhase(filters=self.filters(resource, endpoints=endpoints)),
            PatchPhase(
                issues=self.issue_log,
                patches=patches,
            ),
            HarmonisePhase(
                field_datatype_map=self.specification.get_field_datatype_map(),
                issues=self.issue_log,
                dataset=dataset,
                valid_category_values=valid_category_values,
                endpoint_plugins=endpoint_plugins,
            ),
            DefaultPhase(
                default_fields=default_fields,
                default_values=default_values,
                issues=self.issue_log,
            ),
            MigratePhase(
                fields=self.specification.schema_field[schema],
                migrations=self.migrations(),
            ),
            OrganisationPhase(organisation=organisation, issues=self.issue_log),
            FieldPrunePhase(fields=self.specification.current_fieldnames(schema)),
            EntityReferencePhase(
                dataset=dataset,
                prefix=self.specification.dataset_prefix(dataset),
                issues=self.issue_log,
            ),
            EntityPrefixPhase(dataset=dataset),
        ]

        # Conditionally add EntityLookupPhase and EntityPrunePhase if not disabling lookups
        if not disable_lookups:
            phases.extend(
                [
                    EntityLookupPhase(
                        lookups=lookups,
                        redirect_lookups=redirect_lookups,
                        issue_log=self.issue_log,
                        entity_range=[entity_range_min, entity_range_max],
                        lookup_rules=lookup_rules,
                        providers=organisations,
                    ),
                ]
            )
        else:
            logging.info(
                "Skipping EntityLookupPhase and EntityPrunePhase (disable_lookups=True)"
            )

        phases.extend(
            [
                SavePhase(
                    harmonised_output_path,
                    fieldnames=intermediate_fieldnames,
                    enabled=save_harmonised,
                ),
            ]
        )

        if not disable_lookups:
            phases.append(
                EntityPrunePhase(dataset_resource_log=self.dataset_resource_log)
            )

        phases.extend(
            [
                PriorityPhase(config=self.config, providers=organisations),
                PivotPhase(),
                FactCombinePhase(issue_log=self.issue_log, fields=combine_fields),
                FactorPhase(),
                FactReferencePhase(
                    field_typology_map=self.specification.get_field_typology_map(),
                    field_prefix_map=self.specification.get_field_prefix_map(),
                ),
                FactLookupPhase(
                    lookups=lookups,
                    redirect_lookups=redirect_lookups,
                    issue_log=self.issue_log,
                    odp_collections=self.specification.get_odp_collections(),
                    package_prefixes=self.specification.get_package_prefixes(),
                    lookup_rules=lookup_rules,
                ),
                FactPrunePhase(),
                SavePhase(
                    output_path,
                    fieldnames=self.specification.factor_fieldnames(),
                ),
            ]
        )

        self.run(*phases)
        self.dataset_resource_log.entity_count = count_distinct_entities(output_path)
        self.dataset_resource_log.output_hash = hash_file(output_path)
        self.record_rowless_conversion(parse_phase.fieldnames, map_phase)

        # In the FactCombinePhase, when combine_fields has some values, we check for duplicates and combine values.
        # If we have done this then we will not call duplicate_reference_check as we have already carried out a
        # duplicate check and stop messages appearing in issues about reference values not being unique
        if combine_fields == {}:
            self.issue_log = duplicate_reference_check(
                issues=self.issue_log, csv_path=output_path
            )

        self._status = PipelineStatus.COMPLETE

        return self.issue_log


class EntityNumGen:
    def __init__(self, entity_num_state: dict = None):
        if not entity_num_state:
            entity_num_state = {
                "range_min": 0,
                "range_max": 100,
                "current": 0,
            }

        self.state = entity_num_state

    def next(self):
        current = self.state["current"]
        new_current = current + 1

        if new_current > int(self.state["range_max"]):
            new_current = int(self.state["range_min"])

        if new_current < int(self.state["range_min"]):
            new_current = int(self.state["range_min"])

        self.state["current"] = new_current

        return new_current


class Lookups:
    def __init__(self, directory=None) -> None:
        """
        Initialise an empty collection of lookup entries for a pipeline directory.
        Existing CSV files are not loaded until load_csv() is called.
        :param directory: directory used to resolve lookup.csv and old-entity.csv;
            an empty string resolves paths relative to the current directory.
        :raises TypeError: if directory is omitted, None, or not accepted by Path.
        """
        self.directory = directory or "pipeline"
        self.lookups_path = Path(directory) / "lookup.csv"
        self.old_entity_path = Path(directory) / "old-entity.csv"
        self.entries = []
        # Mirrors the (prefix, organisation, reference) of every entry in self.entries,
        # so validate_entry can check for a duplicate in O(1) instead of scanning the
        # whole list - on a large dataset (500k+ existing lookups) that scan, repeated
        # once per new entry, made entity assignment O(n^2) and dominated whole-resource
        # processing time (minutes per resource).
        self._entry_keys = set()
        self.schema = Schema("lookup")
        self.entity_num_gen = EntityNumGen()

    def add_entry(self, entry, is_new_entry=True):
        """
        Add a lookup entry, ignoring duplicates when validating a new entry.

        :param entry: lookup mapping, stored without copying it.
        :param is_new_entry: if False, skip required-field and duplicate checks to
            accept older lookups that may lack the currently required columns.
        :raises ValueError: if validation is enabled and prefix or reference is
            missing or false-valued.
        :raises TypeError: if prefix, organisation or reference is unhashable.
        """
        if is_new_entry:
            if not self.validate_entry(entry):
                return

        # Build the key before touching either collection, so self.entries and
        # self._entry_keys can never end up out of sync if this ever raises. .get(),
        # not [] - is_new_entry=False (load_csv) skips validate_entry's field check
        # above, so an older lookup.csv missing a column (e.g. no "reference") must
        # still load rather than raise here.
        key = (
            entry.get("prefix", ""),
            entry.get("organisation", ""),
            entry.get("reference", ""),
        )
        self.entries.append(entry)
        self._entry_keys.add(key)

    def load_csv(self, lookups_path=None):
        """
        load in lookups as df, not when we process pipeline but useful for other analysis
        """
        lookups_path = lookups_path or self.lookups_path
        reader = csv.DictReader(open(lookups_path, newline=""))
        extra_fields = set(reader.fieldnames) - set(self.schema.fieldnames)

        if len(extra_fields):
            raise RuntimeError(
                f"{len(extra_fields)} extra fields founds in lookup.csv ({','.join(list(extra_fields))})"
            )

        for row in reader:
            self.add_entry(row, is_new_entry=False)

    def get_max_entity(self, prefix, specification) -> int:
        """
        Find the highest entity number already assigned to this dataset, so a new
        EntityNumGen can be told where to carry on from.
        :param prefix: the dataset's own prefix, or its dataset_prefix alias, to match
            entries against.
        :param specification: Specification, used to resolve prefix's dataset_prefix.
        :return: the highest existing entity number for this dataset, or 0 if there are
            no entries, no prefix, or none of the entries have a usable entity number.
        """
        if len(self.entries) == 0:
            return 0
        if not prefix:
            return 0

        dataset_prefix = specification.dataset_prefix(prefix)
        try:
            ret_val = max(
                [
                    int(entry["entity"])
                    for entry in self.entries
                    if (entry["prefix"] == prefix or entry["prefix"] == dataset_prefix)
                    and (entry.get("entity", None))
                ]
            )
            return ret_val
        except ValueError:
            return 0

    def save_csv(self, lookups_path=None, entries=None, old_entity_path=None):
        """
        Overwrite the lookup CSV, creating its parent directories as needed.
        Assign entity numbers in place via self.entity_num_gen to entries with a
        missing or false-valued entity. Skip numbers in the existing lookup CSV,
        both old-entity and entity columns in old-entity.csv, and numbers assigned
        by this call. Existing entity values supplied only in entries are not
        reserved. Empty entries and entries for which the available number range
        is exhausted are omitted without raising.
        :param lookups_path: where to write the CSV - defaults to self.lookups_path.
        :param entries: the entries to write - None uses self.entries.
        :param old_entity_path: CSV containing retired and replacement numbers -
            defaults to self.old_entity_path.
        :return: a list of the original entry mappings assigned a new entity
            number by this call; an empty list if none were assigned.
        :raises OSError: if directory creation or file access fails. The output
            may already have been overwritten when an error occurs.
        :raises KeyError: if a row read from an existing CSV lacks a required
            entity or old-entity column.
        """
        path = lookups_path or self.lookups_path

        # A set, not a list - it's only ever used for membership testing below, and on
        # a large dataset a list made the "is this generated number already taken"
        # check (run once per new entity) O(n) each time, so O(n^2) overall.
        entity_values = set()
        if os.path.exists(path):
            reader = csv.DictReader(open(path, newline=""))
            for row in reader:
                entity_values.add(row["entity"])

        if entries is None:
            entries = self.entries

        os.makedirs(os.path.dirname(path), exist_ok=True)
        logging.debug("saving %s" % (path))
        f = open(path, "w", newline="")
        writer = csv.DictWriter(
            f, fieldnames=self.schema.fieldnames, extrasaction="ignore"
        )
        writer.writeheader()

        old_entity_file_path = old_entity_path or self.old_entity_path
        if os.path.exists(old_entity_file_path):
            old_entity_path = self.old_entity_path
            reader = csv.DictReader(open(old_entity_file_path, newline=""))

            for row in reader:
                entity_values.add(row["old-entity"])
                entity_values.add(row["entity"])

        new_entities = []
        get_entity = None
        minimum_generated_entity = None
        maximum_generated_entity = None
        for idx, entry in enumerate(entries):
            if not entry:
                continue
            else:
                if not entry.get("entity"):
                    while True:
                        generated_entity = self.entity_num_gen.next()

                        if generated_entity == get_entity:
                            print(
                                "There are no more entity numbers available within this dataset."
                            )
                            break

                        if get_entity is None:
                            get_entity = generated_entity

                        if str(generated_entity) not in entity_values:
                            entry["entity"] = generated_entity
                            if (
                                not minimum_generated_entity
                            ) or generated_entity < minimum_generated_entity:
                                minimum_generated_entity = generated_entity
                            if (
                                not maximum_generated_entity
                            ) or generated_entity > maximum_generated_entity:
                                maximum_generated_entity = generated_entity
                            new_entities.append(entry)
                            entity_values.add(str(generated_entity))
                            writer.writerow(entry)
                            break
                else:
                    writer.writerow(entry)
        if len(new_entities) > 0:
            print("Total number of new entities:", len(new_entities))
            print("Minimum generated entity number:", minimum_generated_entity)
            print("Maximum generated entity number:", maximum_generated_entity)
            print("\n")
        return new_entities

    # @staticmethod
    def validate_entry(self, entry) -> bool:
        """
        Check a new entry has the minimum required fields and isn't already present.
        :param entry: the lookup entry to check.
        :return: True if entry is new and valid; False if an entry with the same
            (prefix, organisation, reference) already exists in self.entries.
            A missing organisation is treated as an empty string.
        :raises ValueError: if entry is missing a non-empty "prefix" or "reference".
        :raises TypeError: if prefix, organisation or reference is unhashable.
        """
        # ensures minimum expected fields exist and are not empty strings
        expected_fields = ["prefix", "reference"]
        for field in expected_fields:
            if not entry.get(field, ""):
                raise ValueError(f"ERROR: expected {field} not found in lookup entry")

        # check entry does not already exist - O(1) via _entry_keys rather than scanning
        # self.entries, which on a large dataset made this (called once per new entry)
        # O(n^2) overall. entry["prefix"]/["reference"] are guaranteed present by the
        # check above, but .get() keeps this consistent with the same lookup in
        # add_entry, which can't make that guarantee for older, pre-existing entries.
        key = (
            entry.get("prefix", ""),
            entry.get("organisation", ""),
            entry.get("reference", ""),
        )
        if key in self._entry_keys:
            # print(f">>> ERROR: lookup already exists - {entry['organisation']} {entry['reference']}")
            return False

        return True
