"""Input and output helpers for the muxpack on-disk layout.

This module provides low-level read/write functions used by high-level classes
such as :class:`muxpack.Multiplex` and :class:`muxpack.MultiplexSeries`.
"""

import ibis
import pandas as pd

from .bipartite import Bipartite
from .multiplexseries import MultiplexSeries
from .relationtypes import (
    complete_relationtypes,
    find_relationtypes,
    write_relationtypes,
)
from .storage import find_bipartite, replace_network
from pathlib import Path
import json
import os
import logging
from typing import Tuple
from ibis import _

logger = logging.getLogger(__name__)


def read_multiplexseries(dir: Path | str) -> MultiplexSeries:
    """
    Load a multiplex series from a directory containing Parquet files.

    The expected directory structure is::

        dir/
            <period>/
                edges/
                    <layer>/
                        *.parquet
                vertices.parquet
                relationtype.csv

    Relationtypes in ``relationtypes.parquet`` or ``relationtypes.csv`` in the root
    directory, as written by older versions of muxpack, are read as well.

    Args:
        - dir: path to the root directory containing the Parquet files.

    Returns:
        - MultiplexSeries loaded from the directory. Its ``vertices`` are ``None`` if
          there are no ``vertices.parquet`` files.

    Raises:
        - FileNotFoundError: if the directory does not exist.
    """
    dir = Path(dir)
    if not dir.is_dir():
        raise FileNotFoundError(f"Directory '{dir}' does not exist")

    logger.info(f"Loading data from {dir}...")
    # all tables must use the same connection, otherwise they cannot be joined
    con = ibis.duckdb.connect()

    logger.info("Loading edges...")
    edges = con.read_parquet(f"{dir}/*/edges/**/*.parquet", table_name="edges")

    logger.info("Loading vertices")
    vertices = None
    if any(dir.glob("*/vertices.parquet")):
        vertices = con.read_parquet(f"{dir}/*/vertices.parquet", table_name="vertices")
    else:
        logger.info("No vertices found")

    relationtypes = find_relationtypes(con, dir)

    m = MultiplexSeries(edges=edges, vertices=vertices, relationtypes=relationtypes)
    return m


def filter_or_add_period(table: ibis.Table, period: int) -> ibis.Table:
    """
    Restrict a table to one period, or add the period if the table has no such column.

    Args:
        - table: an edges or vertices table.
        - period: the period to keep or add.

    Returns:
        - Table with a column ``period`` that only contains ``period``.
    """
    if "period" in table.columns:
        return table.filter(_.period == period)
    return table.mutate(period=ibis.literal(period, "int32"))


def _write_multiplex(
    edges: ibis.Table,
    vertices: ibis.Table,
    relationtypes: pd.DataFrame,
    dir: Path,
    period: int | None,
    **kwargs,
) -> None:
    """
    Write the edges and vertices of one multiplex to an empty or new directory.
    """
    # We do a manual partitioning to have maximum control.
    # alternative and potentially more efficient would be partitioning using
    # duckdb, however, that would pose some problems:
    # - Hive naming convention does not follow the muxpack specification
    # - Hive partitioning removes columns that are partitioned.
    if period is not None:
        edges = filter_or_add_period(edges, period)
        vertices = filter_or_add_period(vertices, period)

    os.makedirs(dir, exist_ok=True)
    vertices.to_parquet(dir / "vertices.parquet")
    write_relationtypes(relationtypes, dir)

    layers = edges[["layer"]].distinct().layer.to_list()
    logger.info(f"layers: {layers}")
    if len(layers) == 0:
        raise ValueError("Cannot save a network without edges")

    # the specification requires numbered files, with the edges sorted by src
    options = {"basename_template": "{i}.parquet", "preserve_order": True, **kwargs}
    for layer in layers:
        layer_dir = dir / "edges" / f"{layer}"
        # TODO further partition?
        os.makedirs(layer_dir, exist_ok=True)
        E = edges.filter(_.layer == layer).order_by(["src", "relationtype", "dst"])
        E.to_parquet_dir(layer_dir, **options)
        logger.info(f"\t\tSaved layer {layer}")


def save_multiplex(
    edges: ibis.Table,
    vertices: ibis.Table,
    dir: Path | str,
    period: int | None,
    existing_data_behavior="delete_matching",
    overwrite: bool = False,
    relationtypes: ibis.Table | None = None,
    **kwargs,
) -> Tuple[ibis.Table, ibis.Table]:
    """
    Save a single-period multiplex to disk following the muxpack directory structure.
    The directory and all sub-directories are created if they do not exist.
    Edges and vertices are not validated for consistency.

    Args:
        - edges: edge table to save.
        - vertices: vertex table to save.
        - dir: root path where the multiplex will be saved.
        - period: period for this multiplex. If ``None``, all rows in ``edges`` are
          written. Otherwise only the rows of this period are written, and a ``period``
          column is added to tables that do not have one.
        - existing_data_behavior: passed through to ``pyarrow.dataset.write_dataset``. It
          has no effect on an existing network, use ``overwrite`` for that.
        - overwrite: whether to replace a network that is already in ``dir``. Files that
          are not part of a network are kept.
        - relationtypes: optional table that describes the relationtypes, with columns
          ``layer``, ``relationtype`` and ``label``. Relationtypes that are missing get a
          default label.
        - **kwargs: additional keyword arguments forwarded to ``pyarrow.dataset.write_dataset``.

    Returns:
        - Tuple of ``(edges, vertices)`` table objects pointing to the saved files.

    Raises:
        - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
        - ValueError: if there are no edges to save.
    """
    dir = Path(dir)

    logger.info(f"Saving multiplex to {dir}...")
    with replace_network(dir, overwrite) as new:
        _write_multiplex(
            edges,
            vertices,
            complete_relationtypes(edges, relationtypes),
            new,
            period,
            existing_data_behavior=existing_data_behavior,
            **kwargs,
        )
    logger.info("\tFinished saving")

    con = ibis.duckdb.connect()
    edges = con.read_parquet(f"{dir}/edges/**/*.parquet", table_name="edges")
    vertices = con.read_parquet(f"{dir}/vertices.parquet", table_name="vertices")
    return edges, vertices


def save_multiplexseries(
    edges: ibis.Table,
    vertices: ibis.Table,
    dir: Path | str,
    relationtypes: ibis.Table | None = None,
    existing_data_behavior="delete_matching",
    overwrite: bool = False,
    **kwargs,
) -> Tuple[ibis.Table, ibis.Table]:
    """
    Save edges and vertices to disk following the muxpack directory structure.
    The directory and all sub-directories are created if they do not exist.
    Edges and vertices are not validated for consistency.

    Args:
        - edges: edge table to save.
        - vertices: vertex table to save.
        - dir: root path where the network will be saved.
        - relationtypes: optional table that describes the relationtypes, with columns
          ``layer``, ``relationtype`` and ``label``. Relationtypes that are missing get a
          default label. The table is saved with every period.
        - existing_data_behavior: passed through to ``pyarrow.dataset.write_dataset``. It
          has no effect on an existing network, use ``overwrite`` for that.
        - overwrite: whether to replace a network that is already in ``dir``, including
          all its periods. Files that are not part of a network are kept.
        - **kwargs: additional keyword arguments forwarded to ``pyarrow.dataset.write_dataset``.

    Returns:
        - Tuple of ``(edges, vertices)`` table objects pointing to the saved files.

    Raises:
        - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
        - ValueError: if there are no edges to save.
    """
    dir = Path(dir)

    logger.info(f"Saving multiplex series to {dir}...")
    with replace_network(dir, overwrite) as new:
        periods: list[int] = (
            edges.select("period").distinct().order_by("period").period.to_list()
        )
        if len(periods) == 0:
            raise ValueError("Cannot save a network without edges")

        described = complete_relationtypes(edges, relationtypes)
        for period in periods:
            _write_multiplex(
                edges,
                vertices,
                described,
                new / f"{period}",
                period,
                existing_data_behavior=existing_data_behavior,
                **kwargs,
            )
            logger.info(f"\tFinished saving period {period}")

    mp = read_multiplexseries(dir)
    return mp.edges, mp.vertices


def save_bipartite(
    edges: ibis.Table,
    role_src: str,
    role_dst: str,
    relationtype: str,
    dir: Path | str,
    overwrite: bool = False,
) -> None:
    """
    Save a bipartite graph to disk as a Parquet file plus a JSON metadata file.

    Args:
        - edges: edge table to save.
        - role_src: column name used for the source role.
        - role_dst: column name used for the destination role.
        - relationtype: column name used for the relation type.
        - dir: path to the directory where the files will be saved.
        - overwrite: whether to replace a bipartite graph that is already in ``dir``.

    Raises:
        - FileExistsError: if ``dir`` contains ``edges.parquet`` or ``metadata.json`` and
          ``overwrite`` is ``False``.
    """
    json_content = {
        "role_src": role_src,
        "role_dst": role_dst,
        "relationtype": relationtype,
    }
    with replace_network(Path(dir), overwrite, find=find_bipartite) as new:
        edges.to_parquet(new / "edges.parquet")
        with open(new / "metadata.json", "w") as f:
            json.dump(json_content, f)


def read_bipartite(dir: Path | str) -> Bipartite:
    """
    Load a bipartite graph from disk.

    Args:
        - dir: path to the directory containing ``edges.parquet`` and ``metadata.json``.

    Returns:
        - BiPartite object with edges and metadata loaded from disk.
    """
    dir = Path(dir)
    edges = ibis.read_parquet(dir / "edges.parquet")
    with open(dir / "metadata.json", "r") as f:
        metadata = json.load(f)
    role_src = metadata["role_src"]
    role_dst = metadata["role_dst"]
    relationtype = metadata["relationtype"]
    return Bipartite(
        edges=edges, role_src=role_src, role_dst=role_dst, relationtype=relationtype
    )
