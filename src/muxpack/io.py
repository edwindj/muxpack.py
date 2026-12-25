"""Reading networks from disk, and saving them.

The functions that save tables are in ``tables.py``, and can be imported from here as well.
"""

import json
import logging
from pathlib import Path

import ibis

from .bipartite import Bipartite
from .multiplex import Multiplex
from .multiplexseries import MultiplexSeries
from .relationtypes import read_relationtypes
from .tables import (
    read_series_tables,
    save_bipartite,
    save_multiplex,
    save_multiplexseries,
)

__all__ = [
    "read_bipartite",
    "read_multiplex",
    "read_multiplexseries",
    "save_bipartite",
    "save_multiplex",
    "save_multiplexseries",
]

logger = logging.getLogger(__name__)


def read_multiplexseries(dir: Path | str) -> MultiplexSeries:
    """
    Open a saved network with several periods.

    This does not load the edges: they stay on disk until you ask for a result. The directory must
    have a subdirectory for each period::

        dir/
            2020/
                edges/
                    <layer>/
                        *.parquet
                vertices.parquet
                relationtype.csv
            2021/
                ...

    ``vertices.parquet`` and ``relationtype.csv`` are optional. A file ``relationtypes.parquet`` or
    ``relationtypes.csv`` in ``dir`` itself, as written by older versions of muxpack, is read as well.

    Args:
        - dir: the directory of the network.

    Returns:
        - ``MultiplexSeries``. Its ``vertices`` or ``relationtypes`` are ``None`` if there are no
          files for them.

    Raises:
        - FileNotFoundError: if the directory does not exist, or contains no series.

    Example:
        >>> ms.save("my_network")
        >>> opened = mp.read_multiplexseries("my_network")
        >>> opened.periods()
        [2020, 2021]
    """
    edges, vertices, relationtypes = read_series_tables(dir)
    return MultiplexSeries(edges=edges, vertices=vertices, relationtypes=relationtypes)


def read_multiplex(dir: Path | str) -> Multiplex:
    """
    Open a saved network of one period, or without periods.

    Use this for a network saved with ``Multiplex.save`` or ``MultiplexSeries.collapse_to``, or for one
    period of a saved series. This does not load the edges: they stay on disk until you ask for a
    result. The directory must have this structure::

        dir/
            edges/
                <layer>/
                    *.parquet
            vertices.parquet
            relationtype.csv

    ``vertices.parquet`` and ``relationtype.csv`` are optional.

    Args:
        - dir: the directory of the network.

    Returns:
        - ``Multiplex``. Its ``period`` comes from the column ``period``, and is ``None`` if there is no
          such column. Its ``vertices`` or ``relationtypes`` are ``None`` if there is no file for them.

    Raises:
        - FileNotFoundError: if the directory does not exist, or contains no multiplex.

    Example:
        >>> ms.save("my_network")
        >>> opened = mp.read_multiplex("my_network/2021")
        >>> opened.period
        2021
    """
    dir = Path(dir)
    if not dir.is_dir():
        raise FileNotFoundError(f"Directory '{dir}' does not exist")
    if not (dir / "edges").is_dir():
        is_series = any(dir.glob("*/edges"))
        hint = ". Use read_multiplexseries for a series" if is_series else ""
        raise FileNotFoundError(f"No multiplex found in '{dir}'{hint}")

    logger.info(f"Loading multiplex from {dir}...")
    con = ibis.duckdb.connect()
    edges = con.read_parquet(f"{dir}/edges/**/*.parquet", table_name="edges")

    vertices = None
    vertices_file = dir / "vertices.parquet"
    if vertices_file.exists():
        vertices = con.read_parquet(str(vertices_file), table_name="vertices")

    relationtypes = None
    relationtypes_file = dir / "relationtype.csv"
    if relationtypes_file.exists():
        relationtypes = read_relationtypes(con, [relationtypes_file])

    period = None
    if "period" in edges.columns:
        periods = edges.select("period").distinct().limit(2).period.to_list()
        # a multiplex saved with period=None can contain several periods
        if len(periods) == 1:
            period = periods[0]

    return Multiplex(
        edges=edges, vertices=vertices, period=period, relationtypes=relationtypes
    )


def read_bipartite(dir: Path | str) -> Bipartite:
    """
    Open a saved bipartite network.

    Args:
        - dir: the directory of the network, with the files ``edges.parquet`` and
          ``metadata.json``.

    Returns:
        - ``Bipartite`` with a lazy table that uses the saved file.

    Example:
        >>> from muxpack.io import read_bipartite
        >>> pupils = ibis.memtable({"person": [1], "school": [70], "relationtype": [4]})
        >>> mp.Bipartite(pupils, role_src="person", role_dst="school").save("pupils")
        >>> read_bipartite("pupils").role_dst
        'school'
    """
    dir = Path(dir)
    edges = ibis.read_parquet(dir / "edges.parquet")
    with open(dir / "metadata.json") as f:
        metadata = json.load(f)
    role_src = metadata["role_src"]
    role_dst = metadata["role_dst"]
    relationtype = metadata["relationtype"]
    return Bipartite(
        edges=edges, role_src=role_src, role_dst=role_dst, relationtype=relationtype
    )
