from unittest.mock import patch

import pytest
from packaging.version import Version

from digital_land.utils.gdal_utils import get_gdal_version


@pytest.mark.parametrize(
    "output, expected",
    [
        (b"GDAL 3.10.3, released 2025/04/01\n", "3.10.3"),
        (b'GDAL 3.12.3 "Chicoutimi", released 2026/03/17\n', "3.12.3"),
    ],
)
def test_get_gdal_version(output, expected):
    with patch("digital_land.utils.gdal_utils.subprocess.Popen") as process:
        process.return_value.communicate.return_value = (output, None)
        assert get_gdal_version() == Version(expected)
