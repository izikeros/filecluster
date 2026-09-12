"""Platform-safe media filesystem behavior."""

from pathlib import Path

import pytest
from PIL import Image

from filecluster import initialize_image_support
from filecluster.file_operations import DestinationAllocator
from filecluster.utlis import find_sidecar_files, walk_media_files

pytestmark = pytest.mark.platform


def _write_file(path: Path, content: bytes = b"synthetic media") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def test_walk_media_files_discovers_unicode_media_names(tmp_path):
    root = tmp_path / "inbox"
    photo = _write_file(root / "旅行" / "猫の写真.JPG")
    video = _write_file(root / "مقاطع" / "فيديو.MoV")
    _write_file(root / "旅行" / "notes.txt")

    found = walk_media_files(root, [".jpg", ".mov"])

    assert set(found) == {photo, video}


def test_destination_allocator_treats_existing_names_case_insensitively(tmp_path):
    destination = tmp_path / "library" / "2024"
    destination.mkdir(parents=True)
    _write_file(destination / "Holiday.JPG")

    allocator = DestinationAllocator()

    first = allocator.allocate(destination, "holiday.jpg")
    second = allocator.allocate(destination, "HOLIDAY.JPG")

    assert first.name == "holiday (1).jpg"
    assert second.name == "HOLIDAY (2).JPG"
    assert {name.lower() for name in allocator.claimed_for(destination)} == {
        "holiday.jpg",
        "holiday (1).jpg",
        "holiday (2).jpg",
    }


def test_sidecars_are_discovered_for_unicode_media_in_nested_paths(tmp_path):
    media = _write_file(tmp_path / "inbox" / "旅行" / "猫の写真.JPG")
    replaced = _write_file(media.with_suffix(".xmp"), b"<xmp />")
    appended = _write_file(media.with_name(f"{media.name}.aae"), b"adjustment")
    _write_file(media.parent / "nested" / "猫の写真.xmp", b"not a sibling")

    assert find_sidecar_files(media) == sorted([replaced, appended])


def test_heif_opener_is_registered_when_available():
    initialize_image_support()
    extensions = {extension.lower() for extension in Image.registered_extensions()}

    if ".heic" not in extensions and ".heif" not in extensions:
        pytest.skip("HEIF support is unavailable in this Pillow installation")

    assert {".heic", ".heif"} & extensions
