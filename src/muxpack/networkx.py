"""Conversion helpers from muxpack data structures to NetworkX graphs."""

from collections.abc import Iterator
from typing import Any

import networkx as nx
import ibis
from .to_csr_matrix import to_csr_matrix


def to_MultiDiGraph(edges: ibis.Table, vertices: ibis.Table) -> nx.MultiDiGraph:
    """
    Convert an edge list and vertex table to an untyped NetworkX graph.
    All edges from one vertex to another are merged into one, without attributes such as
    layer and relationtype. Use ``to_typed_MultiDiGraph`` to keep them.

    Args:
        - edges: table with ``src`` and ``dst`` columns.
        - vertices: table with an ``id`` column.

    Returns:
        - NetworkX MultiDiGraph. The nodes are positions in ``vertex_index(vertices)``, not
          vertex ids.
    """
    csr = to_csr_matrix(edges, vertices)
    mdg = nx.MultiDiGraph(csr)
    return mdg


def to_typed_MultiDiGraph(edges: ibis.Table, vertices: ibis.Table) -> nx.MultiDiGraph:
    """
    Convert an edge list and vertex table to a NetworkX graph that keeps all information.

    Args:
        - edges: table with ``src`` and ``dst`` columns. Every row becomes an edge, except
          rows with a vertex that is not in ``vertices``.
        - vertices: table with an ``id`` column.

    Returns:
        - NetworkX MultiDiGraph with vertex ids as nodes. The other columns of ``edges`` and
          ``vertices`` are edge and node attributes.
    """
    ids = vertices.select("id").distinct()
    edges = edges.semi_join(ids.rename(src="id"), "src")
    edges = edges.semi_join(ids.rename(dst="id"), "dst")
    # sorted, so that the graph is the same every time
    keys = ["src", "dst", "layer", "relationtype"]
    edges = edges.order_by([key for key in keys if key in edges.columns])

    g = nx.MultiDiGraph()
    for row in _rows(vertices.order_by("id")):
        g.add_nodes_from([(row.pop("id"), row)])
    for row in _rows(edges):
        g.add_edges_from([(row.pop("src"), row.pop("dst"), row)])
    return g


def _rows(table: ibis.Table) -> Iterator[dict[str, Any]]:
    """
    Yield the rows of a table as dictionaries with Python values.
    """
    # per batch, because Python values take much more memory than the table itself
    for batch in table.to_pyarrow().to_batches():
        yield from batch.to_pylist()
