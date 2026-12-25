"""Safe replacement of networks on disk.

A network is first written to a temporary directory, and only then moved to its final
place. A network can therefore be saved over the files it is read from, and a failed save
leaves the existing network intact.
"""

import logging
import os
import re
import shutil
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

logger = logging.getLogger(__name__)


def find_network(dir: Path) -> list[Path]:
    """
    Find the files and directories of a saved multiplex or multiplex series.

    Args:
        - dir: the directory to search.

    Returns:
        - List of the paths that belong to the network. Other files in the directory are
          not included. The list is empty if there is no network.
    """
    # only directories named after a period, others may contain a separate network
    periods = [p for p in dir.glob("*") if re.fullmatch(r"-?\d+", p.name)]
    paths = [
        parent / name
        for parent in [dir, *periods]
        for name in ["edges", "vertices.parquet", "relationtype.csv"]
    ]
    # written by muxpack.py up to 1.0.1
    paths += [dir / "relationtypes.parquet", dir / "relationtypes.csv"]
    return [path for path in paths if os.path.lexists(path)]


def find_bipartite(dir: Path) -> list[Path]:
    """
    Find the files of a saved bipartite graph.

    Args:
        - dir: the directory to search.

    Returns:
        - List of the paths that belong to the bipartite graph.
    """
    paths = [dir / "edges.parquet", dir / "metadata.json"]
    return [path for path in paths if os.path.lexists(path)]


@contextmanager
def replace_network(
    dir: Path, overwrite: bool, find: Callable[[Path], list[Path]] = find_network
) -> Iterator[Path]:
    """
    Provide an empty directory to write a network to, and move it to ``dir`` afterwards.
    If an error occurs, ``dir`` keeps its original content.

    Args:
        - dir: the final directory. It is created if it does not exist.
        - overwrite: whether an existing network in ``dir`` may be replaced.
        - find: function that lists the paths of a network in a directory.

    Yields:
        - Path of the directory to write to.

    Raises:
        - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
    """
    if find(dir) and not overwrite:
        raise FileExistsError(
            f"Directory '{dir}' already contains a network. "
            "Use overwrite=True to replace it."
        )

    os.makedirs(dir, exist_ok=True)
    # inside dir, so that moving is a rename on the same file system
    tmp = Path(tempfile.mkdtemp(prefix=".muxpack-", dir=dir))
    new = tmp / "new"
    old = tmp / "old"
    new.mkdir()
    old.mkdir()
    replaced = False
    try:
        yield new
        _swap(dir, new, old, find)
        replaced = True
    finally:
        if replaced or not find(old):
            shutil.rmtree(tmp, ignore_errors=True)
        else:
            logger.error(f"The original network could not be restored, see '{old}'")


def _swap(dir: Path, new: Path, old: Path, find: Callable[[Path], list[Path]]) -> None:
    """
    Move the network in ``dir`` to ``old``, and the one in ``new`` to ``dir``.
    All moves are undone if one of them fails.
    """
    existing = find(dir)
    moves = [(path, old / path.relative_to(dir)) for path in existing]
    moves += [(path, dir / path.relative_to(new)) for path in find(new)]

    started = []
    try:
        for source, target in moves:
            os.makedirs(target.parent, exist_ok=True)
            started.append((source, target))
            source.rename(target)
    except BaseException:
        for source, target in reversed(started):
            # the last move may not have happened
            if not os.path.lexists(source):
                target.rename(source)
        _remove_empty({target.parent for _source, target in started} - {dir})
        raise

    _remove_empty({path.parent for path in existing} - {dir})


def _remove_empty(dirs: set[Path]) -> None:
    """
    Remove the directories that are empty.
    """
    for dir in dirs:
        if dir.is_dir() and not any(dir.iterdir()):
            dir.rmdir()
