"""Keys that decide whether a resource needs transforming again.

A resource is skipped when the keys in its dataset-resource log match the current
ones. The log writer, the skip check and state.json all take their keys from
transform_keys, so they always agree.
"""

import hashlib
import importlib.metadata
import logging
import platform
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from digital_land import __version__
from digital_land.utils.gdal_utils import get_gdal_version
from digital_land.utils.hash_utils import hash_directory, hash_file

PACKAGE_DIR = Path(__file__).resolve().parents[1]

# Package paths that cannot change transformed output. _version.py is rewritten
# with the commit on every install.
EXCLUDED_SOURCE_PATHS = ("_version.py", "expectations/")

# Installed distributions that cannot change transformed output: S3 transfer,
# install tooling and test mocks. digital-land itself is covered by its source hash.
EXCLUDED_DISTRIBUTIONS = frozenset(
    {
        "awscli",
        "boto3",
        "botocore",
        "digital-land",
        "moto",
        "pip",
        "s3transfer",
        "setuptools",
        "wheel",
    }
)


@dataclass(frozen=True)
class TransformKeys:
    code_version: str
    config_hash: str
    specification_hash: str
    transform_version: str
    organisation_hash: str


def transform_keys(
    pipeline_dir, specification_dir=None, organisation_path=None, strict=False
):
    """Compute the transform keys for a pipeline directory and specification.

    A key that cannot be computed is blank, unless strict is set, when a missing
    pipeline or specification directory raises.
    """
    return TransformKeys(
        code_version=__version__,
        config_hash=_directory_hash(pipeline_dir, strict),
        specification_hash=_directory_hash(specification_dir, strict),
        transform_version=transform_version(),
        organisation_hash=_organisation_hash(organisation_path),
    )


@lru_cache(maxsize=None)
def transform_version():
    """Hash of everything that runs the transform: package source, Python,
    installed distributions and GDAL."""
    hash = hashlib.sha1()
    for part in [
        package_source_hash(PACKAGE_DIR),
        f"python=={platform.python_version()}",
        *distribution_versions(),
        f"gdal=={_gdal_version()}",
    ]:
        hash.update(part.encode() + b"\n")
    return hash.digest().hex()


def package_source_hash(package_dir):
    """Hash every file in the package, apart from EXCLUDED_SOURCE_PATHS and
    compiled bytecode."""
    package_dir = Path(package_dir)
    hash = hashlib.sha1()
    files = sorted(
        path.relative_to(package_dir).as_posix()
        for path in package_dir.rglob("*")
        if path.is_file()
        and "__pycache__" not in path.relative_to(package_dir).parts
        and not path.relative_to(package_dir)
        .as_posix()
        .startswith(EXCLUDED_SOURCE_PATHS)
    )
    for file in files:
        hash.update(file.encode() + b"\n")
        hash.update((package_dir / file).read_bytes())
    return hash.digest().hex()


def distribution_versions():
    """Sorted name==version of each installed distribution, apart from
    EXCLUDED_DISTRIBUTIONS."""
    versions = set()
    for distribution in importlib.metadata.distributions():
        name = re.sub(r"[-_.]+", "-", distribution.metadata["Name"] or "").lower()
        if name and name not in EXCLUDED_DISTRIBUTIONS:
            versions.add(f"{name}=={distribution.version}")
    return sorted(versions)


def _gdal_version():
    try:
        return str(get_gdal_version())
    except Exception:
        logging.warning("Could not read the GDAL version for the transform version")
        return ""


def _directory_hash(directory, strict):
    if directory is None:
        return ""
    try:
        return hash_directory(directory)
    except Exception:
        if strict:
            raise
        logging.warning(f"Could not hash directory: {directory}")
        return ""


def _organisation_hash(organisation_path):
    if organisation_path is None:
        return ""
    try:
        return hash_file(organisation_path)
    except OSError:
        logging.warning(f"Could not hash organisation file: {organisation_path}")
        return ""
