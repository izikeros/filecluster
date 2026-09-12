"""Public result models for the reconciliation workflow."""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any

from filecluster.file_operations import CopyOp, MkdirOp, MoveOp, SkipOp


class FileStatus(StrEnum):
    """Classification of a single source file."""

    DUPLICATE = "DUPLICATE"
    NEW = "NEW"
    SOURCE_DUPLICATE = "SOURCE_DUPLICATE"
    NAME_COLLISION = "NAME_COLLISION"


class FolderStatus(StrEnum):
    """Aggregate classification of an event folder."""

    ALL_DUPLICATE = "ALL_DUPLICATE"
    ALL_NEW = "ALL_NEW"
    PARTIAL = "PARTIAL"


class SourceMode(StrEnum):
    """How the source directory is structured."""

    EVENT_FOLDERS = "event-folders"
    FLAT = "flat"
    MIXED = "mixed"


class ReconcileAction(StrEnum):
    """What to do with the files that were classified."""

    MOVE = "move"
    COPY = "copy"
    SCAN = "scan"


@dataclass
class FileMatch:
    """Result of matching one source file against the library."""

    source_path: Path
    status: FileStatus
    library_match: Path | None = None
    name_collision_path: Path | None = None
    library_matches: list[Path] = field(default_factory=list)
    source_duplicate_of: Path | None = None
    sidecars: list[Path] = field(default_factory=list)
    size: int = 0

    @property
    def is_duplicate(self) -> bool:
        """Whether this file is a duplicate of anything already accounted for."""
        return self.status in (FileStatus.DUPLICATE, FileStatus.SOURCE_DUPLICATE)

    @property
    def n_library_matches(self) -> int:
        return len(self.library_matches)


@dataclass
class FolderResult:
    """Aggregate result for one event folder."""

    folder_name: str
    folder_path: Path
    status: FolderStatus
    files: list[FileMatch] = field(default_factory=list)

    @property
    def n_duplicates(self) -> int:
        return sum(1 for file in self.files if file.status == FileStatus.DUPLICATE)

    @property
    def n_source_duplicates(self) -> int:
        return sum(
            1 for file in self.files if file.status == FileStatus.SOURCE_DUPLICATE
        )

    @property
    def n_new(self) -> int:
        return sum(1 for file in self.files if file.status == FileStatus.NEW)

    @property
    def n_name_collisions(self) -> int:
        return sum(1 for file in self.files if file.name_collision_path is not None)


ReconcileOp = MoveOp | CopyOp | SkipOp | MkdirOp


@dataclass
class ReconcilePlan:
    """An ordered list of file operations produced by reconciliation."""

    ops: list[ReconcileOp] = field(default_factory=list)
    file_matches: list[FileMatch] = field(default_factory=list)
    folder_results: list[FolderResult] = field(default_factory=list)
    source_mode: SourceMode = SourceMode.FLAT
    action: ReconcileAction = ReconcileAction.MOVE
    libraries: list[Path] = field(default_factory=list)
    n_sidecars: int = 0
    n_extra_files: int = 0

    @property
    def n_duplicates(self) -> int:
        return sum(
            1 for match in self.file_matches if match.status == FileStatus.DUPLICATE
        )

    @property
    def n_source_duplicates(self) -> int:
        return sum(
            1
            for match in self.file_matches
            if match.status == FileStatus.SOURCE_DUPLICATE
        )

    @property
    def n_new(self) -> int:
        return sum(1 for match in self.file_matches if match.status == FileStatus.NEW)

    @property
    def n_name_collisions(self) -> int:
        return sum(
            1 for match in self.file_matches if match.name_collision_path is not None
        )

    @property
    def n_renamed(self) -> int:
        """Files whose destination name had to change to avoid a collision."""
        return sum(
            1
            for op in self.ops
            if isinstance(op, MoveOp | CopyOp) and op.src.name != op.dst.name
        )

    @property
    def n_moves(self) -> int:
        return sum(1 for op in self.ops if isinstance(op, MoveOp))

    @property
    def n_copies(self) -> int:
        return sum(1 for op in self.ops if isinstance(op, CopyOp))

    @property
    def n_skips(self) -> int:
        return sum(1 for op in self.ops if isinstance(op, SkipOp))

    @property
    def n_mkdirs(self) -> int:
        return sum(1 for op in self.ops if isinstance(op, MkdirOp))

    @property
    def move_destinations(self) -> list[tuple[str, str, str]]:
        """``(target_folder, source_name, destination_name)`` per file operation."""
        out: list[tuple[str, str, str]] = []
        for op in self.ops:
            if isinstance(op, MoveOp | CopyOp | SkipOp) and op.dst is not None:
                out.append((str(op.dst.parent), op.src.name, op.dst.name))
        return out

    def summary_dict(self) -> dict[str, Any]:
        """Return a machine-readable reconciliation summary."""
        return {
            "source_mode": self.source_mode.value,
            "action": self.action.value,
            "libraries": [str(path) for path in self.libraries],
            "total_files": len(self.file_matches),
            "duplicates": self.n_duplicates,
            "source_duplicates": self.n_source_duplicates,
            "new": self.n_new,
            "name_collisions": self.n_name_collisions,
            "renamed": self.n_renamed,
            "sidecars": self.n_sidecars,
            "extra_files": self.n_extra_files,
            "moves": self.n_moves,
            "copies": self.n_copies,
            "skips": self.n_skips,
            "folders_created": self.n_mkdirs,
        }

    def write_csv(self, path: Path | str) -> int:
        """Write per-file results to *path* as CSV and return the row count."""
        with open(path, "w", newline="", encoding="utf-8") as file_handle:
            writer = csv.writer(file_handle)
            writer.writerow(
                [
                    "source_path",
                    "status",
                    "size",
                    "library_match",
                    "n_library_matches",
                    "all_library_matches",
                    "source_duplicate_of",
                    "name_collision",
                    "sidecars",
                ]
            )
            for match in self.file_matches:
                writer.writerow(
                    [
                        str(match.source_path),
                        match.status.value,
                        match.size,
                        str(match.library_match) if match.library_match else "",
                        match.n_library_matches,
                        "|".join(str(path) for path in match.library_matches),
                        (
                            str(match.source_duplicate_of)
                            if match.source_duplicate_of
                            else ""
                        ),
                        (
                            str(match.name_collision_path)
                            if match.name_collision_path
                            else ""
                        ),
                        "|".join(path.name for path in match.sidecars),
                    ]
                )
        return len(self.file_matches)
