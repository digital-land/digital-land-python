import hashlib
import json
import csv
import os
import pathlib
from datetime import datetime, timedelta
import xml.etree.ElementTree as ET

import pytest
import responses
import requests

from digital_land.collect import Collector, FetchStatus
from digital_land.plugins.arcgis import ArcGISParameters
from digital_land.plugins.wfs import WFSFileResource
from digital_land.plugins.wfs import WFSParameters


@pytest.fixture
def collector(tmp_path):
    collector = Collector(
        resource_dir=str(tmp_path / "resource"), log_dir=str(tmp_path / "log")
    )
    return collector


@pytest.fixture
def prepared_response():
    responses.add(responses.GET, "http://some.url", body="some data")


@pytest.fixture
def prepared_exception(exception_class):
    responses.add(
        responses.GET,
        "http://mock.url",
        body=exception_class(f"Test {exception_class.__name__} Error"),
    )


def sha_digest(string):
    return hashlib.sha256(string.encode("utf-8")).hexdigest()


def test_no_resource_dir_raises_error():
    with pytest.raises(ValueError, match="resource_dir must be set and not empty"):
        Collector(resource_dir=None)


def test_empty_resource_dir_raises_error():
    with pytest.raises(ValueError, match="resource_dir must be set and not empty"):
        Collector(resource_dir="")


@responses.activate
def test_fetch(collector, prepared_response, tmp_path):
    url = "http://some.url"
    status, log = collector.fetch(url)

    assert status == FetchStatus.OK
    assert log is not None, "Log should not be None after successful fetch"
    output_path = tmp_path / f"resource/{sha_digest('some data')}"
    assert os.path.isfile(output_path)
    assert open(output_path).read() == "some data"
    assert os.path.isfile(pathlib.Path(collector.log_dir) / log_file(url))


@responses.activate
def test_already_fetched(collector, prepared_response):
    status, log = collector.fetch("http://some.url")
    assert status == FetchStatus.OK
    assert log is not None, "Log should not be None after successful fetch"

    new_status, new_log = collector.fetch("http://some.url")
    assert new_status == FetchStatus.ALREADY_FETCHED
    assert new_log is None, "Log should be None when already fetched"


@responses.activate
def test_refill_todays_logs(collector, prepared_response):
    status, log = collector.fetch("http://some.url")
    assert status == FetchStatus.OK
    assert log is not None, "Log should not be None after successful fetch"

    new_status, new_log = collector.fetch("http://some.url", refill_todays_logs=True)
    assert new_status == FetchStatus.OK
    assert new_log is not None, "Log should not be None after successful fetch"


@responses.activate
def test_expired(collector):
    yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")

    status, log = collector.fetch("http://some.url", end_date=yesterday)

    assert status == FetchStatus.EXPIRED
    assert log is None, "Log should be None when expired"


@responses.activate
def test_hash_check(collector, prepared_response):
    url = "http://some.url"
    status, log = collector.fetch(url, endpoint=sha_digest(url))

    assert log is not None, "Log should not be None after successful fetch"
    assert status == FetchStatus.OK


@responses.activate
def test_hash_failure(collector, prepared_response):
    status, log = collector.fetch("http://some.url", endpoint="http://other.url")

    assert log is None, "Log should not be None after hash failure fetch"
    assert status == FetchStatus.HASH_FAILURE


def read_log(collector, url):
    return json.load(open(pathlib.Path(collector.log_dir) / log_file(url)))


def log_file(url):
    return f"{datetime.now().strftime('%Y-%m-%d')}/{sha_digest(url)}.json"


@responses.activate
@pytest.mark.parametrize(
    "exception_class",
    [
        requests.exceptions.SSLError,
        requests.ConnectionError,
        requests.HTTPError,
        requests.Timeout,
        requests.TooManyRedirects,
        requests.exceptions.MissingSchema,
        requests.exceptions.ChunkedEncodingError,
        requests.ConnectionError,
        requests.exceptions.ContentDecodingError,
    ],
)
def test_get(collector, prepared_exception, exception_class):
    url = "http://mock.url"
    log, content = collector.get(url)

    assert "status" not in log
    assert log.get("exception") == exception_class.__name__
    assert content is None


@responses.activate
def test_strip_timestamp(collector, tmp_path):
    url = "http://test.timestamp"
    json_with_timestamp = '{"data": "some data", "timeStamp": "2023-06-03T12:00:00Z"}'
    responses.add(
        responses.GET,
        url,
        json=json.loads(json_with_timestamp),
        content_type="application/json",
    )

    fetch_status, log = collector.fetch(url)

    assert fetch_status == FetchStatus.OK
    # Check that the timestamp is removed
    expected_content = '{"data": "some data"}'
    expected_hash = sha_digest(expected_content)
    output_path = tmp_path / f"resource/{expected_hash}"

    assert os.path.isfile(output_path)
    assert open(output_path).read() == expected_content

    log_content = read_log(collector, url)
    assert log_content["resource"] == expected_hash


@responses.activate
def test_strip_timestamp_xml(collector, tmp_path):
    url = "http://test.timestamp"
    xml_with_timestamp = (
        '<root timeStamp="2024-10-02T13:41:59Z" numberMatched="unknown" />'
    )
    xml_parsed = ET.fromstring(xml_with_timestamp)

    responses.add(
        responses.GET,
        url,
        body=ET.tostring(xml_parsed, encoding="unicode"),
        content_type="application/xml;charset=UTF-8",
    )

    fetch_status, log = collector.fetch(url)

    assert fetch_status == FetchStatus.OK
    # Check that the timestamp is removed
    expected_content = '<root numberMatched="unknown" />'
    expected_hash = sha_digest(expected_content)
    output_path = tmp_path / f"resource/{expected_hash}"

    assert os.path.isfile(output_path)
    assert open(output_path).read() == expected_content

    log_content = read_log(collector, url)
    assert log_content["resource"] == expected_hash


def test_save_resource(collector, tmp_path):
    log = {}
    url = "http://some.url"
    status = collector.save_resource(b"some data", url, log)

    assert status == FetchStatus.OK
    output_path = tmp_path / f"resource/{sha_digest('some data')}"
    assert os.path.isfile(output_path)
    assert open(output_path).read() == "some data"


def test_resource_not_bytes(collector):
    log = {}
    url = "http://other.url"
    status = collector.save_resource("Unicode data", url, log)

    assert status == FetchStatus.FAILED
    assert log["exception"] == "TypeError"


@responses.activate
def test_fetch_html_response_is_not_saved_and_says_why(collector):
    url = "http://some.url"
    responses.add(
        responses.GET, url, body="<html>Not found</html>", content_type="text/html"
    )

    status, log = collector.fetch(url)

    assert status == FetchStatus.FAILED
    assert log["status"] == "200"
    assert log["exception"] == "HTMLResponse"
    assert "resource" not in log


@responses.activate
def test_fetch_empty_response_says_why(collector):
    url = "http://some.url"
    responses.add(responses.GET, url, body="")

    status, log = collector.fetch(url)

    assert status == FetchStatus.FAILED
    assert log["status"] == "200"
    assert log["exception"] == "EmptyResponse"
    assert "resource" not in log


@responses.activate
def test_fetch_error_status_has_no_exception(collector):
    url = "http://some.url"
    responses.add(responses.GET, url, body="", status=404)

    status, log = collector.fetch(url)

    assert status == FetchStatus.FAILED
    assert log["status"] == "404"
    assert "exception" not in log


def test_fetch_passes_parameters_to_arcgis_plugin(collector, mocker):
    captured = {}

    def fake_arcgis_get(collector_obj, url, log, parameters=None, plugin="arcgis"):
        captured["collector"] = collector_obj
        captured["url"] = url
        captured["parameters"] = parameters
        return log, b'{"type":"FeatureCollection","features":[]}'

    mocker.patch("digital_land.collect.arcgis_get", side_effect=fake_arcgis_get)

    url = "http://some.arcgis.url"
    status, log = collector.fetch(
        url,
        endpoint=sha_digest(url),
        plugin="arcgis",
        parameters={"max_page_size": 20},
        refill_todays_logs=True,
    )

    assert status == FetchStatus.OK
    assert captured["url"] == url
    assert captured["parameters"] == ArcGISParameters(max_page_size=20)


def test_fetch_passes_parameters_to_wfs_plugin(collector, mocker):
    captured = {}

    def fake_wfs_get(collector_obj, url, log, parameters=None, plugin="wfs"):
        captured["collector"] = collector_obj
        captured["url"] = url
        captured["parameters"] = parameters
        return log, b"wfs data"

    mocker.patch("digital_land.collect.wfs_get", side_effect=fake_wfs_get)

    url = "http://some.wfs.url"
    status, log = collector.fetch(
        url,
        endpoint=sha_digest(url),
        plugin="wfs",
        parameters={"page_size": 500},
        refill_todays_logs=True,
    )

    assert status == FetchStatus.OK
    assert captured["url"] == url
    assert captured["parameters"] == WFSParameters(page_size=500)


def test_save_resource_saves_file_resource_without_loading_content(collector, tmp_path):
    source_path = tmp_path / "source.gpkg"
    source_path.write_bytes(b"geopackage")

    log = {}
    status = collector.save_resource(
        WFSFileResource(str(source_path)),
        "http://some.wfs.url",
        log,
    )

    resource_path = pathlib.Path(collector.resource_dir) / log["resource"]

    assert status == FetchStatus.OK
    assert resource_path.read_bytes() == b"geopackage"
    assert not source_path.exists()


def test_collect_reads_parameters_from_csv(tmp_path, mocker):
    collector = Collector(
        resource_dir=str(tmp_path / "resource"),
        log_dir=str(tmp_path / "log"),
    )

    url = "http://some.arcgis.url"
    endpoint = sha_digest(url)

    endpoint_csv = tmp_path / "endpoints.csv"
    with open(endpoint_csv, "w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["endpoint", "endpoint-url", "plugin", "parameters"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "endpoint": endpoint,
                "endpoint-url": url,
                "plugin": "arcgis",
                "parameters": '{"max_page_size": 20}',
            }
        )

    captured = {}

    def fake_fetch(
        self,
        url,
        endpoint=None,
        log_datetime=datetime.utcnow(),
        end_date="",
        plugin="",
        parameters=None,
        refill_todays_logs=False,
    ):
        captured["url"] = url
        captured["endpoint"] = endpoint
        captured["plugin"] = plugin
        captured["parameters"] = parameters
        return FetchStatus.OK, {"status": "200"}

    mocker.patch.object(Collector, "fetch", new=fake_fetch)

    collector.collect(endpoint_csv)

    assert captured["url"] == url
    assert captured["endpoint"] == endpoint
    assert captured["plugin"] == "arcgis"
    assert captured["parameters"] == {"max_page_size": 20}


def test_collect_falls_back_to_default_parameters_for_invalid_parameters_json(
    tmp_path, mocker
):
    collector = Collector(
        resource_dir=str(tmp_path / "resource"),
        log_dir=str(tmp_path / "log"),
    )

    url = "http://some.arcgis.url"
    endpoint = sha_digest(url)

    endpoint_csv = tmp_path / "endpoints.csv"
    with open(endpoint_csv, "w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["endpoint", "endpoint-url", "plugin", "parameters"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "endpoint": endpoint,
                "endpoint-url": url,
                "plugin": "arcgis",
                "parameters": "{max_page_size: 20}",  # invalid JSON
            }
        )

    captured = {}

    def fake_fetch(
        self,
        url,
        endpoint=None,
        log_datetime=datetime.utcnow(),
        end_date="",
        plugin="",
        parameters=None,
        refill_todays_logs=False,
    ):
        captured["url"] = url
        captured["endpoint"] = endpoint
        captured["plugin"] = plugin
        captured["parameters"] = parameters
        return FetchStatus.OK, {"status": "200"}

    mocker.patch.object(Collector, "fetch", new=fake_fetch)

    collector.collect(endpoint_csv)

    assert captured["url"] == url
    assert captured["endpoint"] == endpoint
    assert captured["plugin"] == "arcgis"
    assert captured["parameters"] is None


class TestCollector:
    def test_fetch_passes_parameters_to_arcgis_plugin(self, collector, mocker):
        captured = {}

        def fake_arcgis_get(collector_obj, url, log, parameters=None, plugin="arcgis"):
            captured["collector"] = collector_obj
            captured["url"] = url
            captured["parameters"] = parameters
            return log, b'{"type":"FeatureCollection","features":[]}'

        mocker.patch("digital_land.collect.arcgis_get", side_effect=fake_arcgis_get)

        url = "http://some.arcgis.url"
        status, log = collector.fetch(
            url,
            endpoint=sha_digest(url),
            plugin="arcgis",
            parameters={"max_page_size": 20},
            refill_todays_logs=True,
        )

        assert status == FetchStatus.OK
        assert captured["url"] == url
        assert captured["parameters"] == ArcGISParameters(max_page_size=20)


@pytest.mark.parametrize(
    "url",
    [
        "file:///etc/passwd",
        "http://169.254.169.254/latest/meta-data/",
        "http://localhost:8080/",
    ],
)
def test_fetch_refuses_unsafe_url(collector, tmp_path, url):
    status, log = collector.fetch(url)

    assert status == FetchStatus.FAILED
    assert log["exception"] == "UnsafeUrlError"
    assert read_log(collector, url)["exception"] == "UnsafeUrlError"
    assert not (tmp_path / "resource").exists()


@responses.activate
def test_fetch_does_not_follow_redirect_to_file_url(collector, tmp_path):
    responses.add(
        responses.GET,
        "http://some.url",
        status=302,
        headers={"Location": "file:///etc/passwd"},
    )

    status, log = collector.fetch("http://some.url")

    assert status == FetchStatus.FAILED
    assert log["exception"] == "InvalidSchema"
    assert not (tmp_path / "resource").exists()


@pytest.mark.parametrize("plugin", ["", "arcgis", "wfs"])
def test_fetch_runs_plugins_inside_untrusted_fetches(collector, mocker, plugin):
    entered = []

    class FakeUntrustedFetches:
        def __enter__(self):
            entered.append(True)

        def __exit__(self, *args):
            return False

    mocker.patch(
        "digital_land.collect.untrusted_fetches", side_effect=FakeUntrustedFetches
    )

    def fake_fetch(*args, **kwargs):
        assert entered, "fetch ran outside untrusted_fetches"
        return {}, b"data"

    mocker.patch.object(collector, "_fetch_with_plugin", side_effect=fake_fetch)

    status, log = collector.fetch("http://some.url", plugin=plugin)

    assert status == FetchStatus.OK
    assert entered == [True]
