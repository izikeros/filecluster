"""Black-box acceptance coverage for the installed command-line workflows."""

from __future__ import annotations

import base64
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration


def _installed_filecluster_command() -> list[str]:
    """Locate the console script installed beside the active Python."""
    script_dir = Path(sys.executable).parent
    script_names = (
        ("filecluster.exe", "filecluster.cmd", "filecluster")
        if os.name == "nt"
        else ("filecluster",)
    )
    for name in script_names:
        candidate = script_dir / name
        if candidate.is_file():
            return [str(candidate)]

    command = shutil.which("filecluster")
    if command is not None:
        return [command]

    pytest.fail(f"Installed filecluster command not found beside {sys.executable}")


@pytest.fixture(scope="session")
def filecluster_command() -> list[str]:
    return _installed_filecluster_command()


def run_command(
    command: list[str], working_dir: Path, *arguments: str | Path
) -> subprocess.CompletedProcess[str]:
    """Run an installed CLI without involving a shell."""
    result = subprocess.run(
        [*command, *(os.fspath(argument) for argument in arguments)],
        cwd=working_dir,
        capture_output=True,
        check=False,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, (
        f"Command failed ({result.returncode}): {[*command, *arguments]!r}\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    return result


def write_media(path: Path, content: bytes = b"synthetic media") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def test_run_dry_run_emits_json_and_leaves_files_untouched(
    filecluster_command, tmp_path
):
    inbox = tmp_path / "inbox"
    output = tmp_path / "output"
    photo = write_media(inbox / "photo.jpg")
    output.mkdir()

    result = run_command(
        filecluster_command,
        tmp_path,
        "run",
        "--inbox-dir",
        inbox,
        "--output-dir",
        output,
        "--no-operation",
        "--json",
    )

    payload = json.loads(result.stdout)
    assert payload["files_read"] == 1
    assert payload["mode"] == "DRY RUN"
    assert photo.exists()
    assert list(output.iterdir()) == []


def test_reconcile_scan_only_emits_json_without_moving_source(
    filecluster_command, tmp_path
):
    source = tmp_path / "source"
    library = tmp_path / "library"
    photo = write_media(source / "incoming.jpg")
    library.mkdir()

    result = run_command(
        filecluster_command,
        tmp_path,
        "reconcile",
        "--source",
        source,
        "--library",
        library,
        "--scan-only",
        "--json",
    )

    payload = json.loads(result.stdout)
    assert payload["action"] == "scan"
    assert payload["new"] == 1
    assert photo.exists()
    assert not list(library.rglob("incoming.jpg"))


def test_dedup_scan_emits_json_without_creating_catalog(filecluster_command, tmp_path):
    library = tmp_path / "library"
    write_media(library / "first.jpg", b"identical bytes")
    write_media(library / "nested" / "second.jpg", b"identical bytes")

    result = run_command(
        filecluster_command,
        tmp_path,
        "dedup",
        "--dir",
        library,
        "--json",
    )

    payload = json.loads(result.stdout)
    assert payload["action"] == "report"
    assert payload["duplicate_groups"] == 1
    assert payload["duplicate_files"] == 1
    assert not list(library.glob(".filecluster*"))


def test_catalog_build_then_stats_emit_json(filecluster_command, tmp_path):
    library = tmp_path / "library"
    write_media(library / "2024" / "[2024_01_02]_trip" / "photo.jpg")

    build = run_command(
        filecluster_command,
        tmp_path,
        "catalog",
        "build",
        "--library",
        library,
        "--no-exif",
        "--json",
    )
    build_payload = json.loads(build.stdout)

    stats = run_command(
        filecluster_command,
        tmp_path,
        "catalog",
        "stats",
        "--library",
        library,
        "--json",
    )
    stats_payload = json.loads(stats.stdout)

    assert build_payload["added"] == 1
    assert build_payload["clusters_added"] == 1
    assert stats_payload["files"] == 1
    assert stats_payload["clusters"] == 1


def test_curation_module_dry_run_emits_json_without_cache(tmp_path):
    inbox = tmp_path / "inbox"
    output = tmp_path / "output"
    output.mkdir()
    write_media(
        inbox / "pixel.png",
        base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ"
            "AAAADUlEQVQIHWP4z8DwHwAFgAI/ScL5WAAAAABJRU5ErkJggg=="
        ),
    )

    result = run_command(
        [sys.executable, "-m", "filecluster.curation"],
        tmp_path,
        "--inbox-dir",
        inbox,
        "--output-dir",
        output,
        "--no-cache",
        "--json",
    )

    payload = json.loads(result.stdout)
    assert payload["files"] == 1
    assert payload["executed"] is False
    assert not (inbox / ".filecluster-curation.db").exists()
    assert list(output.iterdir()) == []
