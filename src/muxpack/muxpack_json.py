"""Reading networks that are described by a JSON file."""

from .multiplexseries import MultiplexSeries
from .multiplex import Multiplex
from .relationtypes import read_relationtypes
import ibis

from pathlib import Path
import json
import logging

logger = logging.getLogger(__name__)


def _extract_muxpack_json(path: str | Path) -> tuple[str, list[str], str]:
    """
    Read the locations of the files from the JSON description of a multiplex.

    Args:
        - path: the JSON file.

    Returns:
        - Tuple with the path of the vertices, a list with a path pattern for each layer, and the
          path of the relationtypes.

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


def read_muxpack_json(path: str | Path, period: int | None = None) -> Multiplex:
    """
    Open a network of one period that is described by a JSON file.

    Use this if the files are not in the standard directories, for example because several networks
    share the same files. The JSON file says where they are. Paths are relative to the JSON file, and
    the path of a layer is a directory with parquet files::

        {
          "type": "muxpack",
          "vertices": "vertices.parquet",
          "relationtype": "relationtype.csv",
          "layers": [
            {"name": "family", "path": "../family/2020"},
            {"name": "school", "path": "../school/2020"}
          ]
        }

    Args:
        - path: the JSON file.
        - period: the period to give to the network. It is not read from the file.

    Returns:
        - ``Multiplex``. Its ``vertices`` or ``relationtypes`` are ``None`` if the file for them does not
          exist.

    Raises:
        - ValueError: if the ``type`` is not ``muxpack``, or if there are no layers.

    Example::

        m = mp.read_muxpack_json("example/data_json/2020/muxpack.json", period=2020)
    """
    vertices, layers, relationtypes_file = _extract_muxpack_json(path)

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


def read_muxpackseries_json(
    path: str | Path, periods: list[int] | None = None
) -> MultiplexSeries:
    """
    Open a network with several periods that is described by a JSON file.

    The JSON file lists the periods. The path of a period is a directory, relative to the JSON file,
    that contains a file ``muxpack.json``. See ``read_muxpack_json`` for the content of that file::

        {
          "type": "muxpackseries",
          "periods": [
            {"period": 2020, "path": "2020"},
            {"period": 2021, "path": "2021"}
          ]
        }

    Args:
        - path: the JSON file.
        - periods: the periods to open. If ``None``, all periods.

    Returns:
        - ``MultiplexSeries`` with the selected periods.

    Raises:
        - ValueError: if the ``type`` is not ``muxpackseries``, or if none of the periods is in the file.

    Example::

        ms = mp.read_muxpackseries_json("example/data_json/muxpackseries.json", periods=[2020])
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
        v, e, r = _extract_muxpack_json(ppath)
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
