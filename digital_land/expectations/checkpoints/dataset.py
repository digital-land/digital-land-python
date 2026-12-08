import inspect
import json
import logging
import pyarrow.parquet as pq
import spatialite
from datetime import datetime
from pathlib import Path
from jinja2 import Template

from digital_land.organisation import Organisation

from .base import BaseCheckpoint
from ..log import ExpectationLog
from ..operations.dataset import (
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


class DatasetCheckpoint(BaseCheckpoint):
    def __init__(self, dataset, file_path, organisations: Organisation):

        self.dataset = dataset
        self.dataset_path = Path(file_path)
        self.organisations = organisations
        self.log = ExpectationLog(dataset=dataset)
        self.skipped_rule_names = []

    def operation_factory(self, operation_string: str):
        """
        conevrts a string into an operation, available operations are specific
        to the checkpoint

        Args
            operation: a string representing an operation
        """
        operation_map = {
            "check_fields_required_after_plan_event": check_fields_required_after_plan_event,
            "check_overdue_plan_events": check_overdue_plan_events,
            "check_stale_data": check_stale_data,
            "count_lpa_boundary": count_lpa_boundary,
            "count_deleted_entities": count_deleted_entities,
            "duplicate_geometry_check": duplicate_geometry_check,
            "duplicate_name_check": duplicate_name_check,
            "name_is_a_code_check": name_is_a_code_check,
            "name_is_a_placeholder_check": name_is_a_placeholder_check,
            "lbos_have_no_ended_date_check": lbos_have_no_ended_date_check,
        }
        operation = operation_map[operation_string]
        return operation

    def get_rule_orgs(self, rule: dict) -> list:
        """
        for each rule we need to get a list of the organisations that the rule
        applies to this is a semi colon separated list of individual orgs, org datasets
        or org prefixes which are a key of the inputted dict

        Args:
            - rule: a single expectation rule
        """
        final_rule_orgs = []
        for org in rule["organisations"].split(";"):
            org_lookup = self.organisations.lookup(org)
            if org_lookup:
                final_rule_orgs.append(self.organisations.get(org_lookup))
            else:
                # try get orgs by dataset
                dataset_orgs = self.organisations.get_orgs_by_dataset(org)
                if dataset_orgs:
                    final_rule_orgs.extend(dataset_orgs)
                else:
                    raise ValueError(
                        f"Cannot attribute organisations to the provided value {org}"
                    )

        return [
            {key.replace("-", "_"): value for key, value in rule_org.items()}
            for rule_org in final_rule_orgs
        ]

    def parse_rule(self, rule, org=None) -> dict:
        """
        turn a rule into an expectation given an org it will format text strings using jinja templating
        """
        expectation = {}
        # set the operation riase error if it doesn't exist
        if org:
            operation = self.operation_factory(rule["operation"])
            expectation["operation"] = operation
            expectation["name"] = Template(rule["name"]).render(organisation=org)
            expectation["description"] = Template(rule.get("description", "")).render(
                organisation=org
            )
            expectation["organisation"] = org
            expectation["dataset"] = self.dataset
            expectation["severity"] = rule.get("severity", "")
            expectation["responsibility"] = rule.get("responsibility", "")

            # params are different string needs to be rendered and then loaded from json
            expectation["parameters"] = json.loads(
                Template(rule["parameters"]).render(organisation=org)
            )
        else:
            operation = self.operation_factory(rule["operation"])
            expectation["operation"] = operation
            expectation["name"] = rule["name"]
            expectation["description"] = rule.get("description", "")
            expectation["organisation"] = ""
            expectation["dataset"] = self.dataset
            expectation["severity"] = rule.get("severity", "")
            expectation["responsibility"] = rule.get("responsibility", "")

            # params are different it's read in from a json, onlly format the values
            expectation["parameters"] = json.loads(rule["parameters"])

        return expectation

    def load(self, rules):
        """
        given a set of rules this function loads them into the checkpoint
        for the dataset checkpoint we antiipates rules contain organisations with which
        expectations need parsing
        """
        self.expectations = []
        self.skipped_rule_names = []
        today = datetime.now().strftime("%A").lower()
        for rule in rules:
            schedule = rule.get("schedule", "")
            # skip rule if today does not match scheduled day of the week.
            if schedule and schedule.lower() != today:
                self.skipped_rule_names.append(rule["name"])
                continue
            if rule["organisations"]:
                rule_orgs = self.get_rule_orgs(rule)

                for rule_org in rule_orgs:
                    expectation = self.parse_rule(rule, rule_org)
                    self.expectations.append(expectation)

            else:
                expectation = self.parse_rule(rule)
                self.expectations.append(expectation)

    def run_expectation(self, expectation, extra_params=None) -> tuple:
        """
        runs a given expectation returning the result, description and message
        a log can be provided to record this information
        extra_params are passed to the operation but not stored in the expectation,
        so they don't end up in the logged parameters
        """
        params = {**expectation["parameters"], **(extra_params or {})}
        with spatialite.connect(self.dataset_path) as conn:
            passed, msg, details = expectation["operation"](conn=conn, **params)

        return passed, msg, details

    def run(self, prefetch_resources=False):
        """
        run the set of expectations that have been loaded into the checkpoint
        results will be stored in the log and can be saved used .save
        """
        # TODO implement faillure on critical errors, this is also the zombie code below
        # self.failed_expectation_with_error_severity = 0

        logger = logging.getLogger(__name__)
        logger.warning(
            f"[expectations] Starting run for dataset '{self.dataset}' with {len(self.expectations)} expectations"
        )

        caches = {}
        if prefetch_resources:
            # only fetch the caches that a loaded operation accepts
            accepted = set()
            for expectation in self.expectations:
                accepted.update(inspect.signature(expectation["operation"]).parameters)
            if "resources_cache" in accepted:
                caches["resources_cache"] = fetch_active_resources_for_dataset(
                    self.dataset
                )
            if "all_resources_cache" in accepted:
                caches["all_resources_cache"] = fetch_all_resources_for_dataset(
                    self.dataset
                )
            if "latest_endpoint_resources_cache" in accepted:
                caches["latest_endpoint_resources_cache"] = (
                    fetch_latest_endpoint_resources_for_dataset(self.dataset)
                )
            if "update_frequencies_cache" in accepted:
                caches["update_frequencies_cache"] = fetch_dataset_update_frequencies()
            logger.warning(
                f"[expectations] Prefetched {', '.join(caches) or 'no'} caches"
            )

        for i, expectation in enumerate(self.expectations):
            # the caches hold every organisation's resources for the dataset, so they're
            # passed to the operation separately rather than added to the expectation's
            # parameters, which are logged for every row. only operations that
            # explicitly accept a cache are given it
            operation_parameters = inspect.signature(
                expectation["operation"]
            ).parameters
            extra_params = {
                name: cache
                for name, cache in caches.items()
                if name in operation_parameters
            }

            passed, message, details = self.run_expectation(expectation, extra_params)

            # generating logging statements for each expectation per orgaisation
            org = expectation.get("organisation", {})
            org_name = org.get("organisation", "") if org else ""
            label = f"{expectation['operation'].__name__}({org_name})"
            logger.warning(
                f"[expectations] {i + 1}/{len(self.expectations)} {label} — {'PASSED' if passed else 'FAILED'}"
            )

            self.log.add(
                {
                    "organisation": (
                        expectation["organisation"]["organisation"]
                        if expectation.get("organisation", "")
                        else ""
                    ),
                    "name": expectation["name"],
                    "passed": passed,
                    "message": message,
                    "details": details,
                    "description": expectation["description"],
                    "severity": expectation["severity"],
                    "responsibility": expectation["responsibility"],
                    "operation": expectation["operation"].__name__,
                    "parameters": expectation["parameters"],
                }
            )
            # self.failed_expectation_with_error_severity

        # if self.failed_expectation_with_error_severity > 0:
        #     # raise DataQualityException(
        #     #     "One or more expectations with severity RaiseError failed, see results for more details"
        #     # )

    def save(self, output_dir: Path):
        """
        save the outputs as a file, the file is named based the the dataset
        and stored in the provided directory
        """
        if self.skipped_rule_names:
            existing_path = (
                Path(output_dir) / self.log.pq_partition / (self.dataset + ".parquet")
            )
            if existing_path.exists():
                previous = pq.ParquetFile(existing_path).read().to_pylist()
                for row in previous:
                    if row.get("name") in self.skipped_rule_names:
                        self.log.entries.append(row)

        self.log.save_parquet(output_dir)
