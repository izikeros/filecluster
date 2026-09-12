"""Module for keeping configuration-related code for the filecluster.

- Comprehensive settings class using Pydantic for validation and environment variable support
- ConfigFactory for creating and manipulating configurations
- Centralized enums for better code readability
- Path objects instead of string concatenation for improved path handling
- Improved docstrings with detailed explanations
- Type hints throughout for better IDE support and static analysis
- Field validator to ensure extensions are lowercase
- Backwards compatibility functions for easier transition
- Better error handling with specific error messages
- Default instances for simpler access to common functionality
"""

import os
from dataclasses import replace
from datetime import timedelta
from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import field_validator
from pydantic.dataclasses import dataclass
from pydantic_settings import BaseSettings, SettingsConfigDict

from filecluster import logger


class AssignDateToClusterMethod(Enum):
    """Method for selecting a representative date for the cluster.

    RANDOM - coming from a random file in the cluster
    MEDIAN - median datetime from the cluster
    """

    RANDOM = 1
    MEDIAN = 2


class ClusteringMethod(Enum):
    """Method used to decide whether media files are from the same event."""

    TIME_GAP = 1


class CopyMode(Enum):
    """Mode of operation for the finalization of clustering.

    Attributes:
        COPY: make copy of inbox files in the output directory
        MOVE: move inbox files to the proper location in the output directory
        NOP: 'no operation' - do nothing, useful for testing and development
    """

    COPY = 1
    MOVE = 2
    NOP = 3


class Status(Enum):
    """Cluster status."""

    UNKNOWN = 0
    NEW_CLUSTER = 1
    EXISTING_CLUSTER = 2
    DUPLICATE = 3


class FileClusterSettings(BaseSettings):
    """Settings for filecluster application.

    Can be overridden via environment variables with FILECLUSTER_ prefix.
    """

    model_config = SettingsConfigDict(
        env_prefix="FILECLUSTER_",
        env_file=".env",
        extra="ignore",
    )

    # Common file settings
    ini_filename: str = ".cluster.ini"
    image_extensions: list[str] = [
        ".jpg",
        ".jpeg",
        ".dng",
        ".cr2",
        ".tif",
        ".tiff",
        ".heic",
    ]
    video_extensions: list[str] = [".mp4", ".3gp", "mov"]

    # Path settings (production)
    inbox_dir: Path = Path("inbox")
    outbox_dir: Path = Path("outbox_clust")

    # Windows paths
    windows_base_path: Path = Path("h:\\incomming\\")
    windows_library_paths: list[Path] = [Path("h:\\zdjecia\\")]

    # Linux paths
    linux_base_path: Path = Path("/media/root/Foto/incomming/")
    linux_library_paths: list[Path] = [Path("/media/root/Foto/zdjecia/")]

    # Development settings
    dev_inbox_dir: Path = Path("set_1")
    dev_outbox_dir: Path = Path("inbox_clust_test")
    dev_windows_base_path: Path = Path("h:\\incomming")
    dev_windows_library_paths: list[Path] = [Path("")]
    dev_linux_base_path: Path = Path("./")
    dev_linux_library_paths: list[Path] = [Path("zdjecia"), Path("clusters")]

    # Feature flags
    force_deep_scan: bool = False
    assign_to_clusters_existing_in_libs: bool = False
    skip_duplicated_existing_in_libs: bool = False
    restore_original_names: bool = False
    recursive_inbox: bool = True

    # Time settings
    time_granularity_minutes: int = 60

    # Default methods
    default_assign_date_method: AssignDateToClusterMethod = (
        AssignDateToClusterMethod.MEDIAN
    )
    default_clustering_method: ClusteringMethod = ClusteringMethod.TIME_GAP

    # Columns definitions
    cluster_df_columns: list[str] = [
        "cluster_id",
        "start_date",
        "end_date",
        "median",
        "is_continuous",
        "path",
        "target_path",
        "file_count",
        "new_file_count",
    ]

    media_df_columns: list[str] = [
        "file_name",
        "m_date",
        "c_date",
        "exif_date",
        "date",
        "size",
        "hash_value",
        "image",
        "is_image",
        "status",
        "duplicated_to",
        "duplicated_cluster",
    ]

    @field_validator("image_extensions", "video_extensions", mode="after")
    @classmethod
    def lowercase_extensions(cls, extensions: list[str]) -> list[str]:
        """Ensure all extensions are lowercase."""
        return [ext.lower() for ext in extensions]


@dataclass
class Config:
    """Configuration for a filecluster application.

    Attributes:
        in_dir_name: Path to input directory containing media files
        out_dir_name: Path to output directory for clustered media
        watch_folders: List of paths to monitor for existing clusters
        image_extensions: List of recognized image file extensions
        video_extensions: List of recognized video file extensions
        time_granularity: Time gap that separates different events
        assign_date_to_clusters_method: Method for determining cluster dates
        clustering_method: Algorithm for clustering media files
        mode: Operation mode (copy, move, or no operation)
        force_deep_scan: Whether to perform deep scanning of files
        assign_to_clusters_existing_in_libs: Whether to use existing clusters
        skip_duplicated_existing_in_libs: Whether to skip duplicated files
        restore_original_names: Whether to revert copy-suffixed file names to
            their originals when moving/copying into cluster folders
        inbox_limit: Maximum number of inbox files to ingest, or None for all
        recursive_inbox: Whether to recursively scan subdirectories in the inbox
    """

    in_dir_name: Path
    out_dir_name: Path
    watch_folders: list[Path]
    image_extensions: list[str]
    video_extensions: list[str]
    time_granularity: timedelta
    assign_date_to_clusters_method: AssignDateToClusterMethod
    clustering_method: ClusteringMethod
    mode: CopyMode
    force_deep_scan: bool
    assign_to_clusters_existing_in_libs: bool
    skip_duplicated_existing_in_libs: bool
    restore_original_names: bool = False
    inbox_limit: int | None = None
    recursive_inbox: bool = True

    def __repr__(self) -> str:
        rep = [f"{p}:\t{self.__getattribute__(p)}" for p in self.__dataclass_fields__]
        return "\n".join(rep)

    def __getitem__(self, key: str) -> Any:
        return getattr(self, key)

    def __setitem__(self, key: str, value: Any) -> None:
        setattr(self, key, value)


class ConfigFactory:
    """Factory for creating and manipulating Config objects."""

    def __init__(self, settings: FileClusterSettings | None = None):
        """Initialize with optional settings override.

        Args:
            settings: Custom settings to use (defaults to FileClusterSettings())
        """
        self.settings = settings or FileClusterSettings()

    def get_config(self, is_development_mode: bool = False) -> Config:
        """Get appropriate configuration based on mode.

        Args:
            is_development_mode: Whether to use development configuration

        Returns:
            Appropriate Config object for the specified mode
        """
        return self._create_config(is_development_mode, os.name)

    def _create_config(self, is_development_mode: bool, os_name: str) -> Config:
        """Create configuration for the specified mode and OS.

        Args:
            is_development_mode: Whether to use development configuration
            os_name: Operating system name ('nt' for Windows, other for Linux/Unix)

        Returns:
            Config object for the specified mode and OS
        """
        # Determine base path and library paths based on OS and mode
        if os_name == "nt":  # Windows
            base_path = (
                self.settings.dev_windows_base_path
                if is_development_mode
                else self.settings.windows_base_path
            )
            library_paths = (
                self.settings.dev_windows_library_paths
                if is_development_mode
                else self.settings.windows_library_paths
            )
        else:  # Linux/Unix
            base_path = (
                self.settings.dev_linux_base_path
                if is_development_mode
                else self.settings.linux_base_path
            )
            library_paths = (
                self.settings.dev_linux_library_paths
                if is_development_mode
                else self.settings.linux_library_paths
            )

        # Determine directory names based on mode
        inbox_dir = (
            self.settings.dev_inbox_dir
            if is_development_mode
            else self.settings.inbox_dir
        )
        outbox_dir = (
            self.settings.dev_outbox_dir
            if is_development_mode
            else self.settings.outbox_dir
        )

        # Build full paths
        inbox_path = Path(base_path) / inbox_dir
        outbox_path = Path(base_path) / outbox_dir

        # Set operation mode based on development status
        mode = CopyMode.COPY if is_development_mode else CopyMode.MOVE

        # Debug logging in development mode
        if is_development_mode:
            logger.warning("Using development configuration")

        return Config(
            in_dir_name=inbox_path,
            out_dir_name=outbox_path,
            watch_folders=library_paths,
            image_extensions=self.settings.image_extensions,
            video_extensions=self.settings.video_extensions,
            time_granularity=timedelta(minutes=self.settings.time_granularity_minutes),
            assign_date_to_clusters_method=self.settings.default_assign_date_method,
            clustering_method=self.settings.default_clustering_method,
            mode=mode,
            force_deep_scan=self.settings.force_deep_scan,
            assign_to_clusters_existing_in_libs=self.settings.assign_to_clusters_existing_in_libs,
            skip_duplicated_existing_in_libs=self.settings.skip_duplicated_existing_in_libs,
            restore_original_names=self.settings.restore_original_names,
            recursive_inbox=self.settings.recursive_inbox,
        )

    @staticmethod
    def resolve(config: Config, **overrides: Any) -> Config:
        """Return a resolved copy of *config* with explicit overrides applied.

        This is the preferred configuration boundary for application services:
        callers retain their base configuration and receive an independent
        resolved configuration for one run.
        """
        return ConfigFactory.override_from_cli(config, **overrides)

    @staticmethod
    def override_from_cli(  # noqa: C901 too complex
        config: Config,
        inbox_dir: str | Path | None = None,
        output_dir: str | Path | None = None,
        watch_dir_list: list[str] | list[Path] | None = None,
        force_deep_scan: bool | None = None,
        no_operation: bool | None = None,
        copy_mode: bool | None = None,
        drop_duplicates: bool | None = None,
        use_existing_clusters: bool | None = None,
        restore_original_names: bool | None = None,
        limit: int | None = None,
        flat: bool | None = None,
        recursive: bool | None = None,
        **kwargs: Any,
    ) -> Config:
        """Return a copy of *config* with CLI arguments applied.

        Args:
            config: Base configuration to resolve without modifying it
            inbox_dir: Override for input directory
            output_dir: Override for output directory
            watch_dir_list: Override for watched directories
            force_deep_scan: Whether to force deep scanning
            no_operation: Whether to use no-operation mode
            copy_mode: Whether to use copy mode
            drop_duplicates: Whether to skip duplicated files
            use_existing_clusters: Whether to use existing clusters
            restore_original_names: Whether to revert copy-suffixed file names
            limit: Maximum number of inbox files to ingest
            **kwargs: Additional overrides

        Returns:
            Updated configuration

        Raises:
            ValueError: When configuration constraints are violated
        """
        config = replace(
            config,
            watch_folders=list(config.watch_folders),
            image_extensions=list(config.image_extensions),
            video_extensions=list(config.video_extensions),
        )

        # Apply specific CLI overrides
        if inbox_dir is not None:
            config.in_dir_name = Path(inbox_dir)
        if output_dir is not None:
            config.out_dir_name = Path(output_dir)
        if watch_dir_list is not None:
            config.watch_folders = [Path(w) for w in watch_dir_list]
        if force_deep_scan is not None:
            config.force_deep_scan = force_deep_scan
        if drop_duplicates is not None:
            config.skip_duplicated_existing_in_libs = drop_duplicates
        if use_existing_clusters is not None:
            config.assign_to_clusters_existing_in_libs = use_existing_clusters
        if restore_original_names is not None:
            config.restore_original_names = restore_original_names
        if flat is not None:
            config.recursive_inbox = not flat
        if recursive is not None:
            config.recursive_inbox = recursive
        if limit is not None:
            if limit < 1:
                raise ValueError("Limit must be a positive number of files")
            config.inbox_limit = limit

        # Handle operation mode overrides
        if copy_mode:
            config.mode = CopyMode.COPY
        # No-operation takes precedence over copy mode
        if no_operation:
            config.mode = CopyMode.NOP

        # Apply any additional kwargs
        for key, value in kwargs.items():
            if hasattr(config, key) and value is not None:
                setattr(config, key, value)

        # Validate configuration
        if (
            config.skip_duplicated_existing_in_libs
            or config.assign_to_clusters_existing_in_libs
        ) and not config.watch_folders:
            raise ValueError(
                "Watch folders are required when using duplicate detection or existing clusters"
            )

        return config


# Create default instances for simpler API access
default_settings = FileClusterSettings()
default_factory = ConfigFactory(default_settings)


# Backwards compatibility functions
def get_default_config() -> Config:
    """Provide a default production configuration."""
    return default_factory.get_config(is_development_mode=False)


def get_development_config(os_name: str = os.name) -> Config:
    """Provide a default development configuration."""
    return default_factory._create_config(is_development_mode=True, os_name=os_name)


def get_proper_mode_config(is_development_mode: bool) -> Config:
    """Get config for development or production mode."""
    return default_factory.get_config(is_development_mode=is_development_mode)


def override_config_with_cli_params(
    config: Config,
    inbox_dir: str | None = None,
    no_operation: bool | None = None,
    copy_mode: bool | None = None,
    output_dir: str | None = None,
    watch_dir_list: list[str] | None = None,
    force_deep_scan: bool | None = None,
    drop_duplicates: bool | None = None,
    use_existing_clusters: bool | None = None,
    restore_original_names: bool | None = None,
    flat: bool | None = None,
    recursive: bool | None = None,
) -> Config:
    """Override config with CLI parameters (backwards compatibility)."""
    return default_factory.override_from_cli(
        config,
        inbox_dir=inbox_dir,
        output_dir=output_dir,
        watch_dir_list=watch_dir_list,
        force_deep_scan=force_deep_scan,
        no_operation=no_operation,
        copy_mode=copy_mode,
        drop_duplicates=drop_duplicates,
        use_existing_clusters=use_existing_clusters,
        restore_original_names=restore_original_names,
        flat=flat,
        recursive=recursive,
    )
