"""Tests for the update_clusters module.

Covers folder type identification, directory scanning, cluster ini file
read/write/round-trip, str_to_bool conversion, library cluster dataframe
creation, and library structure validation.

All file system tests use tmp_path or real assets — no mocking of internal
business logic.
"""

from configparser import ConfigParser
from datetime import datetime
from multiprocessing.pool import ThreadPool
from pathlib import Path
from shutil import copy

import pandas as pd
import pytest

from filecluster.catalog import LibraryCatalog
from filecluster.update_clusters import (
    _parse_datetime,
    dict_from_ini_range_section,
    fast_scandir,
    get_or_create_library_cluster_ini_as_dataframe,
    get_this_ini,
    identify_folder_types,
    initialize_cluster_info_dict,
    is_event,
    is_event_folder,
    is_event_subcategory_folder,
    is_sel_folder,
    is_year_folder,
    read_cluster_ini_as_dict,
    save_cluster_ini,
    str_to_bool,
    validate_library_structure,
)


# ---------------------------------------------------------------------------
# _parse_datetime
# ---------------------------------------------------------------------------
class TestParseDatetime:
    """Tests for the datetime parser that handles nanosecond-precision strings.

    Business rule: pandas Timestamps serialised with str() can carry 9
    fractional digits (nanoseconds), but datetime.strptime %f only handles 6.
    """

    def test_plain_seconds(self):
        result = _parse_datetime("2020-01-15 10:30:45")
        assert result == datetime(2020, 1, 15, 10, 30, 45)

    def test_microseconds(self):
        result = _parse_datetime("2020-01-15 10:30:45.123456")
        assert result == datetime(2020, 1, 15, 10, 30, 45, 123456)

    def test_nanoseconds_trailing_zeros(self):
        """9-digit fractional part with trailing zeros (e.g. .500000000)."""
        result = _parse_datetime("2020-01-15 10:30:45.500000000")
        assert result == datetime(2020, 1, 15, 10, 30, 45, 500000)

    def test_nanoseconds_nonzero_tail(self):
        """9-digit fractional part where the last 3 digits are nonzero.

        This is the exact case that caused 'unconverted data remains: 552'.
        """
        result = _parse_datetime("2020-01-15 10:30:45.000000552")
        assert result == datetime(2020, 1, 15, 10, 30, 45, 0)

    def test_seven_digit_fractional(self):
        """7-digit fractional seconds (between micro and nano)."""
        result = _parse_datetime("2020-01-15 10:30:45.1234567")
        assert result == datetime(2020, 1, 15, 10, 30, 45, 123456)

    def test_garbage_returns_none(self):
        assert _parse_datetime("not-a-date") is None

    def test_empty_string_returns_none(self):
        assert _parse_datetime("") is None


# ---------------------------------------------------------------------------
# str_to_bool
# ---------------------------------------------------------------------------
class TestStrToBool:
    """Tests for string-to-boolean conversion.

    Business rule: cluster ini files store booleans as 'True'/'False' strings.
    """

    def test_true_string(self):
        assert str_to_bool("True") is True

    def test_false_string(self):
        assert str_to_bool("False") is False

    @pytest.mark.parametrize("value", ["true", "false", "yes", "no", "1", "0", ""])
    def test_invalid_strings_raise_value_error(self, value):
        """
        Test Description: Only exact 'True'/'False' are accepted.

        Purpose: Loose parsing could silently corrupt cluster continuity flags.
        """
        with pytest.raises(ValueError):
            str_to_bool(value)


# ---------------------------------------------------------------------------
# initialize_cluster_info_dict
# ---------------------------------------------------------------------------
class TestInitializeClusterInfoDict:
    """Tests for creating a ConfigParser object from cluster stats."""

    def test_produces_configparser_with_range_section(self):
        """
        Test Description: Output is a ConfigParser with 'Range' section
        containing start_date, end_date, is_continuous, median, file_count.

        Purpose: save_cluster_ini relies on this structure.
        """
        result = initialize_cluster_info_dict(
            start="2020-01-01 12:00:00",
            stop="2020-01-02 12:00:00",
            is_continuous=True,
            median="2020-01-01 18:00:00",
            file_count=10,
        )
        assert isinstance(result, ConfigParser)
        assert "Range" in result
        assert result["Range"]["start_date"] == "2020-01-01 12:00:00"
        assert result["Range"]["end_date"] == "2020-01-02 12:00:00"
        assert result["Range"]["is_continuous"] == "True"
        assert result["Range"]["file_count"] == "10"


# ---------------------------------------------------------------------------
# save / read cluster ini (round-trip)
# ---------------------------------------------------------------------------
class TestClusterIniRoundTrip:
    """Tests for saving and reading cluster ini files.

    No mocking of FileClusterSettings — uses real settings with real tmp_path.
    """

    def _create_test_ini(self, tmp_path):
        """Helper: save a test ini to tmp_path."""
        ini = initialize_cluster_info_dict(
            start="2020-01-01 12:00:00",
            stop="2020-01-02 12:00:00",
            is_continuous=True,
            median="2020-01-01 18:00:00",
            file_count=10,
        )
        save_cluster_ini(ini, tmp_path)
        return tmp_path / ".cluster.ini"

    def test_save_creates_ini_file(self, tmp_path):
        """save_cluster_ini writes a .cluster.ini file to disk."""
        ini_path = self._create_test_ini(tmp_path)
        assert ini_path.exists()

    def test_read_returns_dict_with_range_section(self, tmp_path):
        """
        Test Description: After saving, reading the ini returns a dict with
        'Range' section and correctly parsed dates.

        Purpose: Round-trip integrity is essential — the ini is the persistent
        cache of cluster info.
        """
        self._create_test_ini(tmp_path)
        result = read_cluster_ini_as_dict(tmp_path)
        assert result is not None
        assert "Range" in result
        assert isinstance(result["Range"]["start_date"], datetime)
        assert result["Range"]["start_date"].year == 2020

    def test_read_nonexistent_returns_none(self, tmp_path):
        """Reading from a directory without .cluster.ini returns None."""
        result = read_cluster_ini_as_dict(tmp_path)
        assert result is None

    def test_full_roundtrip_preserves_data(self, tmp_path):
        """
        Test Description: save then read then convert yields the original values.

        Purpose: Any data loss or type corruption in the round-trip would cause
        incorrect cluster boundaries.
        """
        self._create_test_ini(tmp_path)
        raw = read_cluster_ini_as_dict(tmp_path)
        result = dict_from_ini_range_section(raw, tmp_path)
        assert result["is_continuous"] is True
        assert isinstance(result["median"], datetime)
        assert result["file_count"] == 10
        assert result["path"] == tmp_path


# ---------------------------------------------------------------------------
# dict_from_ini_range_section
# ---------------------------------------------------------------------------
class TestDictFromIniRangeSection:
    """Tests for type conversion of ini range data."""

    def test_converts_types_correctly(self):
        """
        Test Description: is_continuous becomes bool, median becomes datetime,
        file_count becomes int, and path is attached.

        Purpose: Consumers expect Python types, not ini-file strings.
        """
        ini_data = {
            "Range": {
                "start_date": "2020-01-01 12:00:00",
                "end_date": "2020-01-02 12:00:00",
                "is_continuous": "True",
                "median": "2020-01-01 18:00:00",
                "file_count": "10",
            }
        }
        result = dict_from_ini_range_section(ini_data, Path("/test"))
        assert result["is_continuous"] is True
        assert isinstance(result["median"], datetime)
        assert result["file_count"] == 10
        assert result["path"] == Path("/test")

    def test_handles_microsecond_median(self):
        """Median with microseconds is still parsed correctly."""
        ini_data = {
            "Range": {
                "start_date": "2020-01-01 12:00:00",
                "end_date": "2020-01-02 12:00:00",
                "is_continuous": "False",
                "median": "2020-01-01 18:00:00.123456",
                "file_count": "5",
            }
        }
        result = dict_from_ini_range_section(ini_data, Path("/test"))
        assert result["is_continuous"] is False
        assert result["median"].microsecond == 123456

    def test_handles_nanosecond_median(self):
        """Median with 9-digit nanoseconds no longer crashes."""
        ini_data = {
            "Range": {
                "start_date": "2020-01-01 12:00:00.000000552",
                "end_date": "2020-01-02 12:00:00.500000000",
                "is_continuous": "True",
                "median": "2020-01-01 18:00:00.000000552",
                "file_count": "3",
            }
        }
        result = dict_from_ini_range_section(ini_data, Path("/test"))
        assert isinstance(result["median"], datetime)

    def test_nanosecond_ini_roundtrip(self, tmp_path):
        """Save a cluster ini with a pandas Timestamp median, then read it back.

        This reproduces the original 'unconverted data remains: 552' crash.
        """
        import pandas as pd

        ts = pd.Timestamp("2020-06-15 14:30:00.000000552")
        ini = initialize_cluster_info_dict(
            start=str(ts),
            stop=str(ts),
            is_continuous=True,
            median=ts,
            file_count=1,
        )
        save_cluster_ini(ini, tmp_path)

        raw = read_cluster_ini_as_dict(tmp_path)
        assert raw is not None
        assert isinstance(raw["Range"]["start_date"], datetime)

        result = dict_from_ini_range_section(raw, tmp_path)
        assert isinstance(result["median"], datetime)


# ---------------------------------------------------------------------------
# fast_scandir
# ---------------------------------------------------------------------------
class TestFastScandir:
    """Tests for recursive directory scanning."""

    def test_empty_directory(self, tmp_path):
        """Empty directory returns empty list."""
        assert fast_scandir(str(tmp_path)) == []

    def test_with_subdirectories(self, tmp_path):
        """Recursively finds all subdirectories."""
        (tmp_path / "a").mkdir()
        (tmp_path / "a" / "b").mkdir()
        (tmp_path / "c").mkdir()
        # Also create a file to verify it's ignored
        (tmp_path / "file.txt").touch()

        result = fast_scandir(str(tmp_path))
        paths = {Path(p) for p in result}
        assert tmp_path / "a" in paths
        assert tmp_path / "a" / "b" in paths
        assert tmp_path / "c" in paths
        assert len(paths) == 3

    def test_empty_string_returns_empty(self):
        """Empty dirname returns empty list."""
        assert fast_scandir("") == []


# ---------------------------------------------------------------------------
# Folder type identification
# ---------------------------------------------------------------------------
class TestFolderTypeIdentification:
    """Tests for is_year_folder, is_event_folder, is_sel_folder, etc.

    Business rules:
    - Year folders match pattern (19|20)XX as the last path component
    - Event folders are directly under a year folder
    - Sel folders have basename 'sel'
    """

    @pytest.mark.parametrize(
        "path, expected",
        [
            ("2020", True),
            ("1999", True),
            ("2099", True),
            ("/home/2019", True),
            ("3000", False),
            ("20202", False),
            ("abcd", False),
            ("202", False),
            ("photos/2019/[2019_01_02]_event", False),
            ("/home/2019/[2019_01_02]_event", False),
        ],
    )
    def test_is_year_folder(self, path, expected):
        assert is_year_folder(path) is expected

    @pytest.mark.parametrize(
        "path, expected",
        [
            ("2020/event_name", True),
            ("not_year/event_name", False),
            ("2020", False),
            ("2020/sub/deeper", False),
        ],
    )
    def test_is_event_folder(self, path, expected):
        assert is_event_folder(path) is expected

    def test_is_sel_folder(self):
        assert is_sel_folder("path/to/sel") is True
        assert is_sel_folder("selection") is False
        assert is_sel_folder("sel/subfolder") is False

    def test_is_event_subcategory_folder_always_false(self):
        """Currently unimplemented — always returns False."""
        assert is_event_subcategory_folder("any/path") is False

    def test_identify_folder_types_labels_correctly(self):
        """
        Test Description: Real folder names are labelled as year/event/sel/unknown
        without mocking the identification functions.

        Purpose: This is the routing logic that determines which folders get
        scanned for cluster info.
        """
        folders = [
            "2020",
            "2020/[2020_01_01]_event",
            "2020/[2020_01_01]_event/sel",
            "random_folder",
        ]
        result = identify_folder_types(folders)
        types = dict(result)
        assert types["2020"] == "year"
        assert types["2020/[2020_01_01]_event"] == "event"
        assert types["2020/[2020_01_01]_event/sel"] == "sel"
        assert types["random_folder"] == "unknown"

    def test_is_event_filters_tuples(self):
        """is_event returns True only for event-type tuples."""
        assert is_event(("2020/event", "event")) is True
        assert is_event(("2020", "year")) is False
        assert is_event(("path/sel", "sel")) is False


# ---------------------------------------------------------------------------
# validate_library_structure
# ---------------------------------------------------------------------------
class TestValidateLibraryStructure:
    """Tests for library structure validation."""

    def test_valid_structure(self, tmp_path):
        """A well-formed library with year/event/sel passes validation."""
        year = tmp_path / "2020"
        year.mkdir()
        event = year / "[2020_01_01]_event"
        event.mkdir()
        sel = event / "sel"
        sel.mkdir()
        assert validate_library_structure(tmp_path) is True

    def test_invalid_structure(self, tmp_path):
        """A library with unknown folder types fails validation."""
        (tmp_path / "random").mkdir()
        assert validate_library_structure(tmp_path) is False

    def test_empty_library_passes(self, tmp_path):
        """An empty directory has no unknown folders => valid."""
        assert validate_library_structure(tmp_path) is True


# ---------------------------------------------------------------------------
# Stale ini detection in get_this_ini
# ---------------------------------------------------------------------------
class TestStaleIniDetection:
    """Verify that get_this_ini rescans when the folder is newer than the ini."""

    def test_rescan_when_folder_newer_than_ini(self, tmp_path):
        """Simulates the user adding files to a cluster folder after a scan.

        1. Create an event folder with a .cluster.ini (file_count=1)
        2. Add a file so the folder mtime advances past the ini mtime
        3. Call get_this_ini without force_deep_scan
        4. The ini should be refreshed with file_count=2
        """
        import time

        # Build a minimal library: year/event with one image
        year = tmp_path / "2020"
        year.mkdir()
        event = year / "[2020_06_15]_event"
        event.mkdir()

        # Copy a real JPEG from test assets so EXIF reading works
        assets = Path(__file__).parent / "assets" / "set_1"
        import shutil

        shutil.copy(assets / "IMG_4026.JPG", event / "IMG_4026.JPG")

        # Write an ini claiming file_count=1
        ini = initialize_cluster_info_dict(
            start="2020-06-15 10:00:00",
            stop="2020-06-15 10:00:00",
            is_continuous=True,
            median="2020-06-15 10:00:00",
            file_count=1,
        )
        save_cluster_ini(ini, event)

        # Ensure the ini mtime is older than the folder after we add a file
        time.sleep(0.05)

        # "User adds a file" — folder mtime advances
        shutil.copy(assets / "IMG_4029.JPG", event / "IMG_4029.JPG")

        # Rescan WITHOUT force_deep_scan
        result = get_this_ini(
            event_dir=("[2020_06_15]_event", "event"),
            force_deep_scan=False,
            library_path=str(year),
        )

        assert isinstance(result, dict)
        assert result["file_count"] == 2  # refreshed, not stale 1


# ---------------------------------------------------------------------------
# Integration: get_or_create_library_cluster_ini_as_dataframe
# ---------------------------------------------------------------------------
class TestGetOrCreateLibraryClusterIni:
    """Integration test using real test assets — no mocking."""

    def test_scans_real_library(self, assets_dir):
        """
        Test Description: Scanning the test library (assets/zdjecia) produces
        a DataFrame with cluster info rows.

        Purpose: End-to-end verification that library scanning, ini reading,
        and DataFrame construction work together.

        Mocking Strategy: None — uses real files and multiprocessing.
        """
        import multiprocessing

        library = assets_dir / "zdjecia"
        with multiprocessing.Pool(processes=1) as pool:
            df, _empty_dirs = get_or_create_library_cluster_ini_as_dataframe(
                library_path=str(library),
                pool=pool,
                force_deep_scan=True,
            )
        assert isinstance(df, pd.DataFrame)
        assert len(df) > 0
        assert "target_path" in df.columns
        assert "new_file_count" in df.columns

    def test_scans_without_catalog_when_catalog_cannot_open(
        self, tmp_path, assets_dir, monkeypatch
    ):
        """Catalog open failures fall back to scanning event folders directly."""
        library = tmp_path / "library"
        event = library / "2020" / "[2020_06_15]_event"
        event.mkdir(parents=True)
        copy(assets_dir / "set_1" / "IMG_4026.JPG", event / "IMG_4026.JPG")

        def unavailable_catalog(*_args, **_kwargs):
            raise OSError("catalog unavailable")

        monkeypatch.setattr(LibraryCatalog, "open", classmethod(unavailable_catalog))
        with ThreadPool(processes=1) as pool:
            df, empty_dirs = get_or_create_library_cluster_ini_as_dataframe(
                library_path=library,
                pool=pool,
            )

        assert empty_dirs == []
        assert df["path"].tolist() == [event]
        assert df["file_count"].tolist() == [1]
        assert (event / ".cluster.ini").is_file()
        assert not (library / LibraryCatalog.DB_FILENAME).exists()
