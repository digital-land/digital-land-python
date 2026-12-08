#!/usr/bin/env python3

#
#  collect resource
#
import csv
import hashlib
import logging
import json
import os
import re
import shutil
from datetime import datetime
from enum import Enum
from timeit import default_timer as timer

import canonicaljson
import requests
from pydantic import ValidationError

from .plugins.sparql import get as sparql_get
from .plugins.wfs import WFSFileResource
from .plugins.wfs import WFSParameters
from .plugins.wfs import get as wfs_get
from .plugins.arcgis import ArcGISParameters
from .plugins.arcgis import get as arcgis_get

from .utils.safe_fetch import untrusted_fetches
from .utils.url_safety import UnsafeUrlError, check_fetch_url

logger = logging.getLogger(__name__)

PLUGIN_PARAMETER_MODELS = {
    "arcgis": ("ArcGIS", ArcGISParameters),
    "wfs": ("WFS", WFSParameters),
}


def hash_file(path):
    """Returns the hash of a file as a hex digest."""
    # Read the file in 32MB chunks
    _chunk_size = 32 * 1024 * 1024
    hasher = hashlib.sha1()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(_chunk_size), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


class FetchStatus(Enum):
    OK = 1
    EXPIRED = 2
    HASH_FAILURE = 3
    ALREADY_FETCHED = 4
    FAILED = 5


class Collector:
    user_agent = "MHCLG Planning Data Collector"

    def __init__(self, resource_dir, log_dir=None):
        if not resource_dir:
            raise ValueError("resource_dir must be set and not empty")
        self.resource_dir = resource_dir
        # Log directory is optional for check tool
        self.log_dir = log_dir
        self.session = requests.Session()
        self.endpoint = {}

    def collection_dir_file_hashes(self, collection_dir=None):
        logger.setLevel(logging.INFO)
        if collection_dir:
            for csv_file in collection_dir.glob("*.csv"):
                if csv_file.is_file():
                    file_hash = hash_file(csv_file)
                    logger.info(f"CSV file: {csv_file.name} | hash: {file_hash}")
                else:
                    logger.info(f"Skipped non-file: {csv_file}")

    def url_endpoint(self, url):
        return hashlib.sha256(url.encode("utf-8")).hexdigest()

    def log_path(self, log_datetime, endpoint):
        log_date = log_datetime.isoformat()[:10]
        return os.path.join(self.log_dir, log_date, endpoint + ".json")

    def save_log(self, path, log, refill_todays_logs=False):
        self.save(
            path,
            canonicaljson.encode_canonical_json(log),
            refill_todays_logs=refill_todays_logs,
        )

    def save_content(self, content):
        if isinstance(content, WFSFileResource):
            hasher = hashlib.sha256()
            with open(content.path, "rb") as f:
                for chunk in iter(lambda: f.read(32 * 1024 * 1024), b""):
                    hasher.update(chunk)

            resource = hasher.hexdigest()
            path = os.path.join(self.resource_dir, resource)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            if not os.path.exists(path):
                logging.info(path)
                shutil.copyfile(content.path, path)
            return resource

        resource = hashlib.sha256(content).hexdigest()
        path = os.path.join(self.resource_dir, resource)
        self.save(path, content)
        return resource

    def save(self, path, data, refill_todays_logs=False):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        # if refill_todays_logs=True then files in log_path need to be overwritten
        if not os.path.exists(path) or refill_todays_logs:
            logging.info(path)
            with open(path, "wb") as f:
                f.write(data)

    def strip_variable_content(self, content):
        # Define patterns for stripping timestamp and time
        strip_exps = [
            (re.compile(rb'"timeStamp"\s*:\s*"[^"]*"\s*,?'), rb""),
            (re.compile(rb'timeStamp="[^"]*" '), rb""),
            (re.compile(rb'"timeStamp":"[^"]*",'), rb""),
        ]

        for strip_exp, replacement in strip_exps:
            content = strip_exp.sub(replacement, content)

        # Clean up any trailing commas in the JSON content
        content = re.sub(rb",\s*}", b"}", content)

        return content

    def get(self, url, log={}, verify_ssl=True, plugin="get"):
        logging.info("%s %s" % (plugin, url))
        log["ssl-verify"] = verify_ssl

        try:
            response = self.session.get(
                url,
                headers={"User-Agent": self.user_agent},
                timeout=120,
                verify=verify_ssl,
            )
        except (requests.RequestException,) as exception:
            logging.warning(exception)
            log["exception"] = type(exception).__name__
            response = None

        content = None

        if response is not None:
            log["status"] = str(response.status_code)
            log["request-headers"] = dict(response.request.headers)
            log["response-headers"] = dict(response.headers)
            if log["status"] == "200" and not response.headers.get(
                "Content-Type", ""
            ).startswith("text/html"):
                content = response.content
                # Apply timestamp stripping for JSON/GeoJSON/XML formats
                content_type = (
                    response.headers.get("Content-Type", "").lower().replace(" ", "")
                )
                if content_type.startswith(
                    ("application/json", "application/geo+json", "application/xml")
                ):
                    content = self.strip_variable_content(content)
            elif log["status"] == "200":
                # a web page, not data, so it is not saved
                log["exception"] = "HTMLResponse"
        return log, content

    def fetch(
        self,
        url,
        endpoint=None,
        log_datetime=datetime.utcnow(),
        end_date="",
        plugin="",
        parameters=None,
        refill_todays_logs=False,
    ):
        log = {
            "endpoint-url": url,
            "entry-date": log_datetime.isoformat(),
        }

        if end_date and datetime.strptime(end_date, "%Y-%m-%d") < log_datetime:
            return FetchStatus.EXPIRED, None

        url_endpoint = self.url_endpoint(url)
        if not endpoint:
            endpoint = url_endpoint
        elif endpoint != url_endpoint:
            logging.error(
                "url '%s' given endpoint %s expected %s" % (url, endpoint, url_endpoint)
            )
            return FetchStatus.HASH_FAILURE, None

        if self.log_dir:
            log_path = self.log_path(log_datetime, endpoint)

        # fetch each source at most once per-day, though with an option to re-collect the latest day's sources, disable for check tool use
        if not refill_todays_logs and self.log_dir:
            if os.path.isfile(log_path):
                logging.debug(f"{log_path} exists")
                return FetchStatus.ALREADY_FETCHED, None

        start = timer()

        # TBD: use pluggy and move modules to digital-land.plugin.xxx namespace?

        parameters = self._validate_plugin_parameters(plugin, parameters)
        content = None
        try:
            check_fetch_url(url)
        except UnsafeUrlError as exception:
            logging.warning("refusing to fetch %s: %s" % (url, exception))
            log["exception"] = type(exception).__name__
        else:
            with untrusted_fetches():
                log, content = self._fetch_with_plugin(
                    url, log, plugin, parameters, endpoint
                )

        log["elapsed"] = str(round(timer() - start, 3))

        fetch_status = self.save_resource(content, url, log)
        if self.log_dir:
            self.save_log(log_path, log, refill_todays_logs=refill_todays_logs)

        return fetch_status, log

    def _fetch_with_plugin(self, url, log, plugin, parameters, endpoint):
        if not plugin:
            return self.get(url, log)
        if plugin == "arcgis":
            return arcgis_get(self, url, log, parameters=parameters)
        if plugin == "wfs":
            return wfs_get(self, url, log, parameters=parameters)
        if plugin == "sparql":
            return sparql_get(self, url, log)
        logging.error("unknown plugin '%s' for endpoint %s" % (plugin, endpoint))
        return log, None

    def save_resource(self, content, url, log):
        if content:
            try:
                log["resource"] = self.save_content(content)
                if isinstance(content, WFSFileResource) and content.cleanup:
                    os.unlink(content.path)
                return FetchStatus.OK
            except Exception as exception:
                logging.warning(f"Failed to save data from '{url} ({exception})")
                log["exception"] = type(exception).__name__
        elif log.get("status") == "200" and not log.get("exception"):
            log["exception"] = "EmptyResponse"

        return FetchStatus.FAILED

    def collect(self, endpoint_path, refill_todays_logs=False):
        if not self.log_dir:
            raise ValueError(
                "log_dir must be set in the Collector class and not empty to be used in the collect function"
            )
        for row in csv.DictReader(open(endpoint_path, newline="")):
            endpoint = row["endpoint"]
            url = row["endpoint-url"]
            plugin = row.get("plugin", "")
            parameters = self.parse_parameters(
                row.get("parameters", ""),
                endpoint=endpoint,
            )

            # skip manually added files ..
            if not url:
                continue

            self.fetch(
                url,
                endpoint=endpoint,
                end_date=row.get("end-date", ""),
                plugin=plugin,
                parameters=parameters,
                refill_todays_logs=refill_todays_logs,
            )

    def parse_parameters(self, raw_parameters, endpoint=""):
        if not raw_parameters:
            return None

        try:
            parameters = json.loads(raw_parameters)
        except json.JSONDecodeError as exc:
            logging.warning(
                f"Invalid parameters JSON for endpoint {endpoint}: {raw_parameters}. "
                f"Error: {exc}. Falling back to defaults."
            )
            return None

        if not isinstance(parameters, dict):
            logging.warning(
                f"Parameters must be a JSON object for endpoint {endpoint}: {raw_parameters}. "
                "Falling back to defaults."
            )
            return None

        return parameters

    def _validate_plugin_parameters(self, plugin, parameters):

        if parameters is None:
            return None

        config = PLUGIN_PARAMETER_MODELS.get(plugin)
        if not config:
            return parameters

        plugin_name, parameter_model = config

        if not isinstance(parameters, dict):
            logging.warning(
                f"{plugin_name} parameters must be a dictionary. Falling back to defaults"
            )
            return None
        try:
            return parameter_model(**parameters)
        except ValidationError as exc:
            logging.warning(
                f"Invalid {plugin_name} parameters. Falling back to defaults. Errors: {exc.errors()}"
            )
            return None
