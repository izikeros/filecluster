"""Property-based invariants for collision-safe naming and time-gap clustering."""

import string
from datetime import timedelta
from pathlib import Path

import pandas as pd
from hypothesis import given, settings
from hypothesis import strategies as st

from filecluster.configuration import (
    AssignDateToClusterMethod,
    ClusteringMethod,
    Config,
    CopyMode,
    Status,
    default_settings,
)
from filecluster.file_operations import (
    DestinationAllocator,
    numbered_name,
    unique_name,
)
from filecluster.filecluster_types import ClustersDataFrame
from filecluster.image_grouper import ImageGrouper

PROPERTY_SETTINGS = settings(max_examples=40, deadline=None, derandomize=True)
TIME_GAP = timedelta(minutes=60)


@st.composite
def file_names(draw):
    stem = draw(
        st.text(
            alphabet=string.ascii_letters + string.digits + "_-",
            min_size=1,
            max_size=12,
        )
    )
    extension = draw(st.sampled_from(["", ".jpg", ".JPG", ".tar.gz"]))
    return f"{stem}{extension}"


@st.composite
def timestamp_sequences(draw):
    increments = draw(
        st.lists(
            st.integers(min_value=1, max_value=180),
            min_size=1,
            max_size=12,
        )
    )
    timestamps = [pd.Timestamp("2024-01-01 09:00:00")]
    for increment in increments:
        timestamps.append(timestamps[-1] + timedelta(minutes=increment))
    order = draw(st.permutations(range(len(timestamps))))
    return timestamps, order


def _clustering_config() -> Config:
    return Config(
        in_dir_name=Path("inbox"),
        out_dir_name=Path("outbox"),
        watch_folders=[],
        image_extensions=default_settings.image_extensions,
        video_extensions=default_settings.video_extensions,
        time_granularity=TIME_GAP,
        assign_date_to_clusters_method=AssignDateToClusterMethod.MEDIAN,
        clustering_method=ClusteringMethod.TIME_GAP,
        mode=CopyMode.NOP,
        force_deep_scan=False,
        assign_to_clusters_existing_in_libs=False,
        skip_duplicated_existing_in_libs=False,
    )


def _cluster(timestamps, order):
    media_df = pd.DataFrame(
        {
            "file_name": [f"image-{index}.jpg" for index in order],
            "date": [timestamps[index] for index in order],
            "cluster_id": [None] * len(order),
            "status": [Status.UNKNOWN] * len(order),
            "is_image": [True] * len(order),
        }
    )
    grouper = ImageGrouper(
        configuration=_clustering_config(),
        df_clusters=ClustersDataFrame(
            pd.DataFrame(columns=default_settings.cluster_df_columns)
        ),
        inbox_media_df=media_df,
    )
    grouper.calculate_gaps()
    clusters = grouper.run_clustering()

    members = tuple(
        frozenset(group["file_name"])
        for _, group in grouper.inbox_media_df.groupby("cluster_id", sort=True)
    )
    boundaries = tuple(
        (row.start_date, row.end_date) for row in clusters.itertuples(index=False)
    )
    return members, boundaries


@PROPERTY_SETTINGS
@given(name=file_names(), claimed_slots=st.sets(st.integers(0, 12), max_size=12))
def test_unique_name_returns_the_first_case_insensitive_free_name(name, claimed_slots):
    claimed = {
        (name if slot == 0 else numbered_name(name, slot)).swapcase().lower()
        for slot in claimed_slots
    }
    first_free_slot = next(slot for slot in range(13) if slot not in claimed_slots)

    chosen = unique_name(name, claimed)

    expected = name if first_free_slot == 0 else numbered_name(name, first_free_slot)
    assert chosen == expected
    assert chosen.lower() not in claimed


@PROPERTY_SETTINGS
@given(name=file_names(), allocation_count=st.integers(min_value=1, max_value=10))
def test_destination_allocator_claims_case_insensitive_numbered_names(
    name, allocation_count
):
    allocator = DestinationAllocator()
    directory = Path("property-test-destination")
    allocator.reserve(directory / name.swapcase())

    allocated = [
        allocator.allocate(directory, name).name for _ in range(allocation_count)
    ]

    assert allocated == [
        numbered_name(name, counter) for counter in range(1, allocation_count + 1)
    ]
    assert len({allocated_name.lower() for allocated_name in allocated}) == len(
        allocated
    )
    assert all(
        allocated_name.lower() in allocator.claimed_for(directory)
        for allocated_name in allocated
    )


@PROPERTY_SETTINGS
@given(sequence=timestamp_sequences())
def test_time_gap_clustering_is_an_exact_deterministic_partition(sequence):
    timestamps, order = sequence

    members, boundaries = _cluster(timestamps, order)
    reversed_members, reversed_boundaries = _cluster(timestamps, tuple(reversed(order)))

    expected_members = []
    expected_boundaries = []
    start = 0
    for index in range(1, len(timestamps) + 1):
        if (
            index == len(timestamps)
            or timestamps[index] - timestamps[index - 1] > TIME_GAP
        ):
            expected_members.append(
                frozenset(f"image-{member}.jpg" for member in range(start, index))
            )
            expected_boundaries.append((timestamps[start], timestamps[index - 1]))
            start = index

    assert members == tuple(expected_members)
    assert boundaries == tuple(expected_boundaries)
    assert members == reversed_members
    assert boundaries == reversed_boundaries
    assert set().union(*members) == {
        f"image-{index}.jpg" for index in range(len(timestamps))
    }
