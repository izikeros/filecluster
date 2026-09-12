"""Focused resilience and scale invariants for public file workflows."""

import sqlite3

import pytest

from filecluster.catalog import LibraryCatalog
from filecluster.file_operations import DestinationAllocator
from filecluster.reconcile import FileStatus, reconcile


def test_reconcile_plans_new_file_when_catalog_open_fails(tmp_path, monkeypatch):
    """An unavailable SQLite cache must not prevent a safe reconciliation plan."""
    source = tmp_path / "source"
    library = tmp_path / "library"
    duplicates = tmp_path / "duplicates"
    source.mkdir()
    library.mkdir()
    duplicates.mkdir()
    incoming = source / "incoming.jpg"
    incoming.write_bytes(b"new media")

    def unavailable_catalog(*_args, **_kwargs):
        raise sqlite3.OperationalError("injected catalog failure")

    monkeypatch.setattr(LibraryCatalog, "open", classmethod(unavailable_catalog))

    plan = reconcile(source, library, duplicates)

    assert [match.status for match in plan.file_matches] == [FileStatus.NEW]
    assert plan.n_moves == 1
    assert incoming.exists()
    assert not (library / LibraryCatalog.DB_FILENAME).exists()


def test_catalog_build_skips_file_that_disappears_after_discovery(
    tmp_path, monkeypatch
):
    """A file removed between discovery and stat must not abort catalog building."""
    media = tmp_path / "vanishing.jpg"
    media.write_bytes(b"temporary media")

    def discover_then_remove(*_args, **_kwargs):
        media.unlink()
        return [media]

    monkeypatch.setattr("filecluster.catalog.walk_media_files", discover_then_remove)

    result = LibraryCatalog.build(tmp_path, read_exif=False)

    assert result["scanned"] == 1
    assert result["added"] == 0
    with LibraryCatalog.open(tmp_path, read_only=True) as catalog:
        assert catalog.get_file_records() == {}


@pytest.mark.performance
def test_ten_thousand_destination_allocations_are_collision_free(tmp_path):
    """A large plan claims each generated name without creating media files."""
    allocator = DestinationAllocator()
    allocated = [
        allocator.allocate(tmp_path, f"IMG_{index % 1_000:04d}.JPG")
        for index in range(10_000)
    ]

    names = [path.name for path in allocated]
    assert len({name.lower() for name in names}) == len(names)
    assert names[0] == "IMG_0000.JPG"
    assert names[-1] == "IMG_0999 (9).JPG"
    assert list(tmp_path.iterdir()) == []
