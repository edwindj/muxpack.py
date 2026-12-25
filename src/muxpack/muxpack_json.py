"""Readers for networks that are described by a muxpack JSON file."""

from .multiplexseries import MultiplexSeries
from .multiplex import Multiplex
from .relationtypes import read_relationtypes
import ibis

from pathlib import Path
import json
import logging

logger = logging.getLogger(__name__)


def extract_muxpack_json(path: str | Path) -> tuple[str, list[str], str]:
    """
    Read the file locations from a muxpack JSON file.

    Args:
        - path: path to the muxpack JSON file.

    Returns:
        - Tuple with the path of the vertices, a list with a path pattern for each layer,
          and the path of the relationtypes.

    Raises:
        - ValueError: if the file has another type, or does not list any layers.
    """
    logger.info(f"Loading file paths from {path}...")

    path = Path(path)
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)

    if not data["type"] == "muxpack":
        raise ValueError(f"Invalid multiplex JSON type: {data['type']}")

    dir = path.parent
    vertices = f"{dir / data['vertices']}"

    logger.info("Loading edges...")
    layers = data["layers"]
    if not layers:
        raise ValueError(f"No layers found in '{path}'")
    layers = [f"{dir / layer['path']}/*.parquet" for layer in layers]

    relationtypes = f"{dir / data['relationtype']}"
    return vertices, layers, relationtypes


def read_muxpack_json(path: str | Path, period: int | None = None):
    """
    Read a muxpack JSON file and return a Multiplex object.

    Args:
        path: Path to the muxpack JSON file.
        period: Optional period to set the period variable.

    Returns:
        A Multiplex object containing the loaded data.

    Raises:
        ValueError: If the file has another type, or does not list any layers.
    """
    vertices, layers, relationtypes_file = extract_muxpack_json(path)

    con = ibis.duckdb.connect()
    logger.info(f"Loading edges from {layers}...")
    edges = con.read_parquet(layers, table_name="edges")

    logger.info("Loading vertices")
    if Path(vertices).exists():
        vertices = con.read_parquet(vertices, table_name="vertices")
    else:
        logger.info(f"No vertices found at {vertices}")
        vertices = None

    if Path(relationtypes_file).exists():
        relationtypes = read_relationtypes(con, [relationtypes_file])
    else:
        logger.info(f"No relationtypes found at {relationtypes_file}")
        relationtypes = None

    m = Multiplex(
        edges=edges, vertices=vertices, period=period, relationtypes=relationtypes
    )
    return m


def read_muxpackseries_json(path: str | Path, periods: list[int] | None = None):
    """
    Read a muxpack series JSON file and return a MultiplexSeries object.
    A muxpack json file allows for specifying multiple periods, each containing its own multiplex data.

    Args:
        path: Path to the muxpack series JSON file.
        periods: Optional list of periods to filter the data.

    Returns:
        A MultiplexSeries object containing the loaded data.

    Raises:
        ValueError: If the file has another type, or if there are no matching periods.
    """
    path = Path(path)
    dir = path.parent
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)

    if not data["type"] == "muxpackseries":
        raise ValueError(f"Invalid multiplex series JSON type: {data['type']}")

    lperiods = data["periods"] if "periods" in data else []

    lvertices: list[str] = []
    ledges: list[str] = []
    lrelationtypes: list[str] = []
    for period in lperiods:
        p = period["period"]
        if periods is not None and p not in periods:
            continue
        ppath = f"{dir / period['path'] / 'muxpack.json'}"
        v, e, r = extract_muxpack_json(ppath)
        lvertices.append(v)
        ledges.extend(e)
        lrelationtypes.append(r)

    if len(ledges) == 0:
        raise ValueError(f"No periods found in '{path}' for periods={periods}")

    con = ibis.duckdb.connect()

    logger.info(f"Loading vertices from {lvertices}...")
    vertices = con.read_parquet(lvertices, table_name="vertices")

    logger.info(f"Loading edges from {ledges}...")
    edges = con.read_parquet(ledges, table_name="edges")

    relationtypes = read_relationtypes(con, lrelationtypes)

    m = MultiplexSeries(edges, vertices, relationtypes)
    return m
