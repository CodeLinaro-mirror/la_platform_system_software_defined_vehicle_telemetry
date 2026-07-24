# Copyright (C) 2026 The Android Open Source Project
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import List, Tuple

from run_e2e_test_utils.colors import GREEN, NC, RED


@dataclass(frozen=True)
class MountEntry:
    dev: str
    root: Path
    mount_point: Path
    mount_source: str
    fs_type: str


@lru_cache(maxsize=1)
def parse_mountinfo() -> List[MountEntry]:
    """Parses /proc/self/mountinfo into structured MountEntry objects."""
    entries = []
    mountinfo_path = Path("/proc/self/mountinfo")
    if not mountinfo_path.exists():
        return entries

    with mountinfo_path.open("r", encoding="utf-8") as f:
        for line in f:
            fields = line.strip().split()
            if len(fields) < 7:
                continue
            dev = fields[2]
            root = Path(fields[3])
            mount_point = Path(fields[4])
            try:
                sep_idx = fields.index("-", 6)
                fs_type = fields[sep_idx + 1]
                mount_source = fields[sep_idx + 2]
            except (ValueError, IndexError):
                fs_type = ""
                mount_source = ""

            entries.append(
                MountEntry(dev, root, mount_point, mount_source, fs_type)
            )
    return entries


def get_unnamespaced_path(path: Path) -> Path:
    """Translates a path inside a mount namespace / bind mount to the host path.

    Args:
        path: The filesystem path to resolve.

    Returns:
        The real un-namespaced host path, or normalized absolute path if not
        remapped.
    """
    entries = parse_mountinfo()
    if not entries:
        return path

    abs_path = path.resolve()

    # Find mount points in current namespace that contain target path
    matching_mounts = [
        e
        for e in entries
        if abs_path == e.mount_point or e.mount_point in abs_path.parents
    ]
    if not matching_mounts:
        return path

    # Pick longest matching mount point (most specific mount enclosing target path)
    target_mount = max(matching_mounts, key=lambda e: len(e.mount_point.parts))

    # If mount root superblock is '/', path is already unnamespaced on host
    if str(target_mount.root) == "/":
        return path

    # Find root base mount point on host filesystem (where root superblock == '/')
    base_mounts = [
        e
        for e in entries
        if (
            e.dev == target_mount.dev
            or (e.mount_source and e.mount_source == target_mount.mount_source)
        )
        and str(e.root) == "/"
    ]

    rel_subpath = abs_path.relative_to(target_mount.mount_point)

    # Reconstruct canonical host path by joining base host mount, superblock root, and subpath
    if base_mounts:
        base_mount = min(base_mounts, key=lambda e: len(e.mount_point.parts))
        real_mount_point = base_mount.mount_point / str(
            target_mount.root
        ).lstrip("/")
    else:
        real_mount_point = target_mount.root

    return (real_mount_point / rel_subpath).resolve()


def diff_paths(old_path: Path, new_path: Path) -> Tuple[str, str]:
    """Returns a tuple of (formatted_old, formatted_new) paths with changed segments highlighted in red/green."""
    old_parts = old_path.parts
    new_parts = new_path.parts

    prefix_len = 0
    min_parts = min(len(old_parts), len(new_parts))
    while (
        prefix_len < min_parts
        and old_parts[prefix_len] == new_parts[prefix_len]
    ):
        prefix_len += 1

    suffix_len = 0
    max_suffix = min_parts - prefix_len
    while (
        suffix_len < max_suffix
        and old_parts[len(old_parts) - 1 - suffix_len]
        == new_parts[len(new_parts) - 1 - suffix_len]
    ):
        suffix_len += 1

    common_prefix_parts = old_parts[:prefix_len]
    old_diff_parts = old_parts[prefix_len : len(old_parts) - suffix_len]
    new_diff_parts = new_parts[prefix_len : len(new_parts) - suffix_len]
    common_suffix_parts = (
        old_parts[len(old_parts) - suffix_len :] if suffix_len > 0 else ()
    )

    prefix_str = str(Path(*common_prefix_parts)) if common_prefix_parts else ""
    if prefix_str and not prefix_str.endswith("/"):
        prefix_str += "/"

    suffix_str = str(Path(*common_suffix_parts)) if common_suffix_parts else ""
    if suffix_str and not suffix_str.startswith("/"):
        suffix_str = "/" + suffix_str

    old_diff_str = "/".join(old_diff_parts)
    new_diff_str = "/".join(new_diff_parts)

    old_fmt = (
        f"{prefix_str}{RED}{old_diff_str}{NC}{suffix_str}"
        if old_diff_str
        else f"{prefix_str.rstrip('/')}{suffix_str}"
    )
    new_fmt = (
        f"{prefix_str}{GREEN}{new_diff_str}{NC}{suffix_str}"
        if new_diff_str
        else f"{prefix_str.rstrip('/')}{suffix_str}"
    )
    return old_fmt, new_fmt
