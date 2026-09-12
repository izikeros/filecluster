"""Source layout detection and content matching for reconciliation."""

from __future__ import annotations

from pathlib import Path
from typing import Protocol

from filecluster.configuration import FileClusterSettings
from filecluster.content_index import ContentIndex
from filecluster.reconcile_models import FileMatch, FileStatus, SourceMode
from filecluster.utils import (
    EVENT_FOLDER_RE,
    get_partial_hash,
    hash_file,
    walk_media_files,
)

_settings = FileClusterSettings()
_ALL_EXTENSIONS = _settings.image_extensions + _settings.video_extensions


class LibraryContentIndex(Protocol):
    """The library queries required to reconcile one source file."""

    def candidates_by_size(
        self, size: int
    ) -> list[tuple[Path, str | None, str | None]]: ...

    def files_by_name(self, name: str) -> list[Path]: ...

    def partial_hash(self, filepath: Path) -> str | None: ...

    def full_hash(self, filepath: Path) -> str | None: ...


def event_folder_for(path: Path, source: Path) -> Path | None:
    """Return the nearest event-folder ancestor of *path* within *source*."""
    try:
        rel_parts = path.relative_to(source).parts[:-1]
    except ValueError:
        return None
    current = source
    found: Path | None = None
    for part in rel_parts:
        current = current / part
        if EVENT_FOLDER_RE.match(part):
            found = current
    return found


def detect_source_mode(
    source: Path,
    *,
    extensions: list[str] | None = None,
    recursive: bool = True,
) -> SourceMode:
    """Detect whether *source* holds event folders, loose files, or both."""
    extensions = extensions or _ALL_EXTENSIONS
    files = walk_media_files(source, extensions, recursive=recursive)
    has_event = False
    has_loose = False
    for path in files:
        if event_folder_for(path, source) is not None:
            has_event = True
        else:
            has_loose = True
        if has_event and has_loose:
            return SourceMode.MIXED

    if has_event:
        return SourceMode.EVENT_FOLDERS
    if has_loose:
        return SourceMode.FLAT

    for entry in source.iterdir():
        if entry.is_dir() and EVENT_FOLDER_RE.match(entry.name):
            return SourceMode.EVENT_FOLDERS
    return SourceMode.FLAT


def match_file(
    source_file: Path,
    index: LibraryContentIndex,
    seen: ContentIndex | None = None,
) -> FileMatch:
    """Match one source file against the library and already-seen source files."""
    try:
        source_size = source_file.stat().st_size
    except OSError:
        return FileMatch(source_path=source_file, status=FileStatus.NEW)

    library_matches = find_library_matches(source_file, source_size, index)
    if library_matches:
        return FileMatch(
            source_path=source_file,
            status=FileStatus.DUPLICATE,
            library_match=library_matches[0],
            library_matches=library_matches,
            size=source_size,
        )

    if seen is not None:
        source_matches = seen.find_matches(source_file, source_size)
        if source_matches:
            return FileMatch(
                source_path=source_file,
                status=FileStatus.SOURCE_DUPLICATE,
                source_duplicate_of=source_matches[0],
                size=source_size,
            )

    name_matches = index.files_by_name(source_file.name)
    return FileMatch(
        source_path=source_file,
        status=FileStatus.NEW,
        name_collision_path=name_matches[0] if name_matches else None,
        size=source_size,
    )


def find_library_matches(
    source_file: Path, source_size: int, index: LibraryContentIndex
) -> list[Path]:
    """Return every indexed library file with content equal to *source_file*."""
    candidates = index.candidates_by_size(source_size)
    if not candidates:
        return []

    source_partial = get_partial_hash(str(source_file))
    if source_partial is None:
        return []

    source_full: str | None = None
    matches: list[Path] = []
    for library_path, _cached_partial, _cached_full in candidates:
        if index.partial_hash(library_path) != source_partial:
            continue
        if source_full is None:
            try:
                source_full = hash_file(str(source_file))
            except OSError:
                return []
        if index.full_hash(library_path) == source_full:
            matches.append(library_path)
    return matches
