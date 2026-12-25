"""Conversion of edges and vertices tables to NetworkX graphs."""

from collections.abc import Iterator
from typing import Any

import networkx as nx
import ibis
from .to_csr_matrix import to_csr_matrix


def to_MultiDiGraph(edges: ibis.Table, vertices: ibis.Table) -> nx.MultiDiGraph:
    """
    Make an untyped NetworkX graph from tables.

    All edges from one vertex to another are merged into one, without layer and relationtype. Use
    ``to_typed_MultiDiGraph`` to keep them.

    Args:
        - edges: table with the columns ``src`` and ``dst``.
        - vertices: table with the column ``id``. Edges with other vertices are left out.

    Returns:
        - ``networkx.MultiDiGraph``. The nodes are the positions from ``vertex_index(vertices)``, not
          vertex ids.

    Example:
        >>> from muxpack.networkx import to_MultiDiGraph
        >>> sorted(to_MultiDiGraph(m.edges, m.vertices).edges())
        [(0, 1), (1, 0), (1, 2), (2, 1)]
    """
    csr = to_csr_matrix(edges, vertices)
    mdg = nx.MultiDiGraph(csr)
    return mdg


def to_typed_MultiDiGraph(edges: ibis.Table, vertices: ibis.Table) -> nx.MultiDiGraph:
    """
    Make a NetworkX graph from tables that keeps all information.

    Args:
        - edges: table with the columns ``src`` and ``dst``. Every row becomes an edge, and the other
          columns become attributes of the edge.
        - vertices: table with the column ``id``. The other columns become attributes of the node.
          Edges with vertices that are not in this table are left out.

    Returns:
        - ``networkx.MultiDiGraph`` with vertex ids as nodes.

    Example:
        >>> from muxpack.networkx import to_typed_MultiDiGraph
        >>> graph = to_typed_MultiDiGraph(m.edges, m.vertices)
        >>> graph.number_of_edges(1, 2)
        2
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
