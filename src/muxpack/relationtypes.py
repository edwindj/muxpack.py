"""Reading and writing the table that describes the relationtypes of a network.

According to the MuxPack specification every multiplex contains a file
``relationtype.csv``, with a row for each combination of layer and relationtype.
"""

import csv
import logging
from pathlib import Path

import ibis
import pandas as pd

logger = logging.getLogger(__name__)

KEYS = ["layer", "relationtype"]


def default_relationtypes(edges: ibis.Table) -> pd.DataFrame:
    """
    Derive the relationtypes from the edges, with labels such as ``family_301``.

    Args:
        - edges: table with columns ``layer`` and ``relationtype``.

    Returns:
        - Data frame with columns ``layer``, ``relationtype`` and ``label``.
    """
    relationtypes = edges.select(KEYS).distinct().order_by(KEYS).to_pandas()
    return _add_label(relationtypes)


def complete_relationtypes(
    edges: ibis.Table, relationtypes: ibis.Table | None
) -> pd.DataFrame:
    """
    Make a table that describes all relationtypes in the edges.

    Args:
        - edges: table with columns ``layer`` and ``relationtype``.
        - relationtypes: known relationtypes, or ``None``.

    Returns:
        - Data frame with columns ``layer``, ``relationtype``, ``label`` and any other
          columns of ``relationtypes``. Relationtypes that are only in the edges are added
          with a default label.

    Raises:
        - ValueError: if ``relationtypes`` has no column ``layer`` or ``relationtype``, or
          describes a relationtype more than once.
    """
    used = default_relationtypes(edges)
    if relationtypes is None:
        return used

    missing = set(KEYS) - set(relationtypes.columns)
    if missing:
        raise ValueError(f"Columns {sorted(missing)} not found in relationtypes table")

    known = relationtypes.distinct().order_by(KEYS).to_pandas()
    if known.duplicated(KEYS).any():
        raise ValueError("The relationtypes table describes a relationtype twice")
    if "label" not in known.columns:
        known = _add_label(known)

    is_known = pd.MultiIndex.from_frame(used[KEYS]).isin(
        pd.MultiIndex.from_frame(known[KEYS])
    )
    if not is_known.all():
        logger.info("Adding default labels for unknown relationtypes")
        known = pd.concat([known, used[~is_known]], ignore_index=True)

    columns = [*KEYS, "label"]
    return known[columns + [c for c in known.columns if c not in columns]]


def write_relationtypes(relationtypes: pd.DataFrame, dir: Path) -> None:
    """
    Write ``relationtype.csv`` to the directory of a multiplex.

    Args:
        - relationtypes: data frame made by ``complete_relationtypes``.
        - dir: directory of the multiplex.
    """
    relationtypes.to_csv(
        dir / "relationtype.csv",
        index=False,
        quoting=csv.QUOTE_NONNUMERIC,
        encoding="utf-8",
    )


def read_relationtypes(
    con: ibis.BaseBackend, files: list[Path] | list[str]
) -> ibis.Table:
    """
    Read one or more ``relationtype.csv`` files.

    Args:
        - con: the DuckDB connection to use.
        - files: the files to read. They may have different optional columns.

    Returns:
        - Table with the distinct rows of all files.
    """
    return con.read_csv(
        [str(file) for file in files],
        table_name="relationtypes",
        header=True,
        delim=",",
        union_by_name=True,
        # otherwise a layer called "1" is read as a number
        types={"layer": "string"},
    ).distinct()


def find_relationtypes(con: ibis.BaseBackend, dir: Path) -> ibis.Table | None:
    """
    Read the relationtypes of a multiplex series.

    Args:
        - con: the DuckDB connection to use.
        - dir: directory of the multiplex series.

    Returns:
        - The relationtypes of all periods, or ``None`` if there are none.
    """
    files = sorted(dir.glob("*/relationtype.csv"))
    if files:
        return read_relationtypes(con, files)

    # muxpack.py up to 1.0.1 wrote one file for all periods
    file = dir / "relationtypes.parquet"
    if file.exists():
        return con.read_parquet(str(file), table_name="relationtypes")

    for file in [dir / "relationtypes.csv", dir / "relationtype.csv"]:
        if file.exists():
            return read_relationtypes(con, [file])

    logger.info("No relationtypes found")
    return None


def _add_label(relationtypes: pd.DataFrame) -> pd.DataFrame:
    """
    Add a column ``label`` that combines the layer and relationtype.
    """
    label = (
        relationtypes["layer"].astype(str)
        + "_"
        + relationtypes["relationtype"].astype(str)
    )
    return relationtypes.assign(label=label)
