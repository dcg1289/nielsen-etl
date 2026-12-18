"""Helpers for Nielsen DDM delivery folders (e.g. 2026_12)."""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

PERIOD_FOLDER_PATTERN = re.compile(r"^(\d{4})_(\d{2})$")


def period_folder_key(path: Path) -> tuple[int, int] | None:
    match = PERIOD_FOLDER_PATTERN.match(path.name)
    if not match:
        return None
    return int(match.group(1)), int(match.group(2))


def iter_category_folders(
    categoria_path: Path,
    *,
    latest_only: bool,
) -> Iterator[Path]:
    dirs = sorted(p for p in categoria_path.iterdir() if p.is_dir())

    if not latest_only:
        yield from dirs
        return

    candidates: list[tuple[tuple[int, int], Path]] = []
    for folder in dirs:
        key = period_folder_key(folder)
        if key is not None:
            candidates.append((key, folder))

    if not candidates:
        return

    yield max(candidates, key=lambda item: item[0])[1]