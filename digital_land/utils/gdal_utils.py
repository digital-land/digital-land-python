import re
import subprocess
from packaging.version import Version


def get_gdal_version():
    out, _ = subprocess.Popen(
        ["ogr2ogr", "--version"],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ).communicate()

    match = re.match(rb"GDAL\s+([^,\s]+)", out)
    if not match:
        raise ValueError("Could not parse the version from ogr2ogr --version")
    return Version(match.group(1).decode("ascii"))
