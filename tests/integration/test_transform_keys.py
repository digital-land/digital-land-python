import pytest

from digital_land.utils import transform_keys as tk
from digital_land.utils.hash_utils import hash_directory, hash_file


@pytest.fixture
def package_dir(tmp_path):
    package = tmp_path / "digital_land"
    (package / "phase").mkdir(parents=True)
    (package / "expectations").mkdir()
    (package / "phase" / "__pycache__").mkdir()
    (package / "phase" / "map.py").write_text("map")
    (package / "expectations" / "check.py").write_text("check")
    (package / "phase" / "__pycache__" / "map.cpython-313.pyc").write_bytes(b"pyc")
    (package / "_version.py").write_text("version = '0.1.1.dev1'")
    return package


class FakeDistribution:
    def __init__(self, name, version):
        self.metadata = {"Name": name}
        self.version = version


@pytest.fixture
def distributions(monkeypatch):
    installed = {}

    def fake_distributions():
        return [FakeDistribution(name, version) for name, version in installed.items()]

    monkeypatch.setattr(tk.importlib.metadata, "distributions", fake_distributions)
    tk.transform_version.cache_clear()
    yield installed
    tk.transform_version.cache_clear()


def test_package_source_hash_changes_with_transform_code(package_dir):
    before = tk.package_source_hash(package_dir)
    (package_dir / "phase" / "map.py").write_text("map changed")
    assert tk.package_source_hash(package_dir) != before


@pytest.mark.parametrize(
    "path",
    [
        "expectations/check.py",
        "_version.py",
        "phase/__pycache__/map.cpython-313.pyc",
    ],
)
def test_package_source_hash_ignores_excluded_files(package_dir, path):
    before = tk.package_source_hash(package_dir)
    (package_dir / path).write_text("changed")
    assert tk.package_source_hash(package_dir) == before


def test_distribution_versions_excludes_and_normalises_names(distributions):
    distributions.update({"Shapely": "2.0.7", "boto3": "1.40.1", "digital_land": "1"})
    assert tk.distribution_versions() == ["shapely==2.0.7"]


def test_transform_version_changes_with_counted_distribution(distributions):
    distributions.update({"pandas": "3.0.5"})
    before = tk.transform_version()
    tk.transform_version.cache_clear()
    distributions.update({"pandas": "3.0.6"})
    assert tk.transform_version() != before


def test_transform_version_ignores_excluded_distribution(distributions):
    distributions.update({"pandas": "3.0.5", "botocore": "1.40.1"})
    before = tk.transform_version()
    tk.transform_version.cache_clear()
    distributions.update({"botocore": "1.40.2"})
    assert tk.transform_version() == before


def test_transform_keys_hashes_directories_and_organisation(tmp_path):
    pipeline_dir = tmp_path / "pipeline"
    specification_dir = tmp_path / "specification"
    pipeline_dir.mkdir()
    specification_dir.mkdir()
    (pipeline_dir / "lookup.csv").write_text("prefix,reference")
    (specification_dir / "dataset.csv").write_text("dataset")
    organisation_path = tmp_path / "organisation.csv"
    organisation_path.write_text("organisation")

    keys = tk.transform_keys(
        str(pipeline_dir), str(specification_dir), str(organisation_path)
    )

    assert keys.code_version == tk.__version__
    assert keys.config_hash == hash_directory(str(pipeline_dir))
    assert keys.specification_hash == hash_directory(str(specification_dir))
    assert keys.transform_version == tk.transform_version()
    assert keys.organisation_hash == hash_file(str(organisation_path))


def test_transform_keys_blank_when_inputs_missing(tmp_path):
    keys = tk.transform_keys(
        str(tmp_path / "missing"),
        str(tmp_path / "missing"),
        str(tmp_path / "missing.csv"),
    )
    assert keys.config_hash == ""
    assert keys.specification_hash == ""
    assert keys.organisation_hash == ""


def test_transform_keys_strict_raises_when_directory_missing(tmp_path):
    with pytest.raises(RuntimeError):
        tk.transform_keys(str(tmp_path / "missing"), str(tmp_path), strict=True)
