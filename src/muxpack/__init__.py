"""Tools for large networks with several layers and periods.

Start with :func:`read_multiplexseries` to open a network::

    import muxpack as mp

    ms = mp.read_multiplexseries("my_network")
    print(ms)
    matrix = ms.get_multiplex(2020).to_csr_matrix()

The main classes are :class:`MultiplexSeries` (several periods), :class:`Multiplex` (one
period) and :class:`Bipartite` (links between two kinds of things).
"""

from importlib.metadata import PackageNotFoundError, version
import argparse

from .check import check_edges, check_vertices
from .io import read_multiplex, read_multiplexseries, save_multiplexseries
from .multiplexseries import MultiplexSeries
from .multiplex import Multiplex
from .to_csr_matrix import to_csr_matrix
from .bipartite import Bipartite

from .muxpack_json import read_muxpackseries_json
from .muxpack_json import read_muxpack_json

try:
    __version__ = version("muxpack")
except PackageNotFoundError:
    __version__ = "0+unknown"


def main(argv: list[str] | None = None) -> int:
    """
    Run the command ``muxpack``, which shows the version and help.

    Args:
        - argv: the arguments. If ``None``, those of the command line.

    Returns:
        - Exit code, 0 for success.
    """
    parser = argparse.ArgumentParser(
        prog="muxpack", description="Tools to handle multiplex network data."
    )
    parser.add_argument(
        "--version", action="version", version=f"%(prog)s {__version__}"
    )

    parser.parse_args(argv)
    parser.print_help()
    return 0


__all__ = [
    "check_edges",
    "check_vertices",
    "read_multiplex",
    "read_multiplexseries",
    "read_muxpack_json",
    "read_muxpackseries_json",
    "Multiplex",
    "MultiplexSeries",
    "save_multiplexseries",
    "to_csr_matrix",
    "Bipartite",
    "main",
]
