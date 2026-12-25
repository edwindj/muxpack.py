"""Single-period multiplex graph representation.

This module defines :class:`Multiplex`, a validated container around ibis edge
and vertex tables with helpers for conversions and degree summaries.
"""

import ibis

from .check import check_edges, check_vertices
from pathlib import Path
from . import io
from .networkx import to_MultiDiGraph, to_typed_MultiDiGraph
from .to_csr_matrix import (
    idx_to_csr_matrix,
    resolve_weight,
    to_row_col_idx,
    vertex_index,
    vertex_ids_from_edges,
)
import logging
from scipy.sparse import csr_matrix
import networkx as nx

logger = logging.getLogger(__name__)


class Multiplex:
    """
    A multiplex is a graph with multiple layers.
    Each layer represents a different type of relationship between the same set of vertices, during one period.
    For example, in a social network, one layer could represent friendships, while
    another layer could represent professional connections.
    For multiple periods, use MultiplexSeries.
    """

    #: The edges of the multiplex. This is a table with columns "src", "dst", "layer","relationtype" and optionally weight.
    edges: ibis.Table

    #: The vertices of the multiplex. This is a table with a column "id" and optional additional columns.
    vertices: ibis.Table | None

    period: int | None

    def __init__(
        self,
        edges: ibis.Table,
        vertices: ibis.Table | None = None,
        period: int | None = None,
    ) -> None:
        """
        Initialize a multiplex with the given edges and vertices tables.

        Args:
            - edges: table with columns ``src``, ``dst``, ``layer``, and ``relationtype``.
            - vertices: table with column ``id`` and optional additional columns. If
              ``None``, conversions derive the vertices from the edges.
            - period: the period this multiplex belongs to, or ``None`` if not applicable.

        Raises:
            - ValueError: if the edges table does not satisfy the required schema.
            - ValueError: if the vertices table does not satisfy the required schema.
        """
        if not check_edges(edges, check_period=False):
            raise ValueError("Invalid edges table")

        if vertices is not None and not check_vertices(vertices, check_period=False):
            raise ValueError("Invalid vertices table")

        self.period = period
        self.edges = edges
        self.vertices = vertices

    def _vertices_or_derived(self) -> ibis.Table:
        """
        Return the vertices table, or derive the vertices from the edges without one.
        """
        if self.vertices is None:
            return vertex_ids_from_edges(self.edges)
        return self.vertices

    def vertex_index(self) -> ibis.Table:
        """
        Show which vertex belongs to which row and column of the matrices.
        The nodes of ``to_networkx`` have the same numbers.
        The numbers only apply to this network: they can differ from those of the
        ``MultiplexSeries`` it was taken from.

        Returns:
            - Table with columns ``id`` (vertex id) and ``idx`` (position, starting at 0),
              sorted by ``id``.

        Example::

            index = m.vertex_index().to_pandas()
            index.id[5]  # the vertex id of row 5
        """
        return vertex_index(self._vertices_or_derived())

    def layers(self) -> list[str]:
        """
        Get the list of layers present in the multiplex.

        Returns:
            - List of layer names.
        """
        layers = self.edges[["layer"]].distinct().layer.to_list()
        return layers

    def update_vertices(self) -> None:
        """
        Update the vertices table by deriving it from the edges table.
        This is useful when the vertices table was not provided at initialization.
        ``self.vertices`` is updated in place.
        """
        self.vertices = ibis.memtable(vertex_ids_from_edges(self.edges).to_pyarrow())

    def to_csr_matrix(
        self, use_weight: bool | str | ibis.Value | ibis.Deferred = False
    ) -> csr_matrix:
        """
        Transform the multiplex into a sparse matrix, collapsing all layers into one.
        To keep layers separate, use ``to_csr_matrices`` instead.

        Args:
            - use_weight: what to use as matrix values. ``False`` gives a boolean matrix,
              ``True`` uses the column ``weight``. It can also be the name of another
              column, or an ibis expression. Weights of edges between the same two
              vertices are summed.

        Returns:
            - Sparse matrix of shape ``(n_vertices, n_vertices)``: boolean, or
              ``float64`` if weights are used. Use ``vertex_index`` to look up which
              vertex a row or column belongs to.

        Raises:
            - ValueError: if the weight column does not exist.
        """
        E = resolve_weight(self.edges, use_weight)
        V = self._vertices_or_derived()
        weighted = use_weight is not False

        if "weight" in E.columns and not weighted:
            logger.warning(
                "Weight column 'weight' found in edges table, but use_weight is False. Ignoring weight column."
            )

        idx = to_row_col_idx(E, V, use_weight=weighted)
        M = idx_to_csr_matrix(idx, V, use_weight=weighted)
        return M

    def to_csr_matrices(
        self,
        layers: list[str] | None = None,
        use_weight: bool | str | ibis.Value | ibis.Deferred = False,
    ) -> dict[str, csr_matrix]:
        """
        Transform the multiplex into a dictionary of sparse matrices, one per layer.

        Args:
            - layers: optional list of layer names to include. If None, all layers are included.
            - use_weight: what to use as matrix values, see ``to_csr_matrix``.

        Returns:
            - Dictionary mapping layer name to a sparse matrix of shape
              ``(n_vertices, n_vertices)``: boolean, or ``float64`` if weights are used.
              All matrices have the same rows and columns, see ``vertex_index``.

        Raises:
            - ValueError: if the weight column does not exist.
        """
        # Maybe turn this into a Iterator instead of a dict, to avoid loading all matrices into memory at once.

        E = resolve_weight(self.edges, use_weight)
        V = self._vertices_or_derived()
        weighted = use_weight is not False

        layers = self.layers() if layers is None else layers
        matrices = {}
        for layer in layers:
            idx = to_row_col_idx(E.filter(E.layer == layer), V, use_weight=weighted)
            M = idx_to_csr_matrix(idx, V, use_weight=weighted)
            matrices[layer] = M
        return matrices

    def outdegree(self, by_layer: bool = False) -> ibis.Table:
        """
        Compute the out-degree of each vertex in the multiplex.

        Args:
            - by_layer: if True, compute the out-degree separately for each layer.

        Returns:
            - by_layer=False: Table with columns "id" and "out_degree", where "id" is the vertex id and "out_degree" is the total number of outgoing edges from that vertex across all layers.
            - by_layer=True: Table with columns "id", "layer", and "out_degree", where "id" is the vertex id, "layer" is the layer name, and "out_degree" is the number of outgoing edges from that vertex in that layer.
        """
        E = self.edges

        gb = ["src"]
        if by_layer:
            gb.append("layer")

        outdegree = E.group_by(gb).aggregate(outdegree=E.count()).rename(id="src")
        return outdegree

    def to_networkx(self) -> nx.MultiDiGraph:
        """
        Convert the multiplex to an untyped NetworkX graph.
        This is a projection: layers and relationtypes are dropped, and all edges from one
        vertex to another are merged into one. Use ``to_typed_networkx`` to keep them.

        Returns:
            - NetworkX MultiDiGraph. The nodes are positions, not vertex ids; use
              ``vertex_index`` to look up the ids.
        """
        return to_MultiDiGraph(self.edges, self._vertices_or_derived())

    def to_typed_networkx(self) -> nx.MultiDiGraph:
        """
        Convert the multiplex to a NetworkX graph that keeps layers and relationtypes.
        Every row in ``edges`` becomes a separate edge, so two vertices can be linked by
        several edges. This takes more memory than ``to_networkx``.

        Returns:
            - NetworkX MultiDiGraph with vertex ids as nodes. Edges have the attributes
              ``layer``, ``relationtype`` and any other columns of ``edges``, such as
              ``weight``. Nodes have the other columns of ``vertices`` as attributes.

        Example::

            g = m.to_typed_networkx()
            for src, dst, attributes in g.edges(data=True):
                print(src, dst, attributes["layer"])
        """
        return to_typed_MultiDiGraph(self.edges, self._vertices_or_derived())

    def save(self, dir: Path | str, overwrite: bool = False, **kw_args) -> None:
        """
        Save the multiplex to disk.
        The directory is created if it does not exist. If it already contains a network, that
        is only replaced with ``overwrite=True``; the old network is then removed completely,
        but other files in the directory are kept. It is safe to save to the directory that
        the network was read from.
        Saving also evaluates the lazy ``edges`` and ``vertices`` expressions and
        updates them to point at the saved files, which can improve subsequent performance.

        Args:
            - dir: path to the directory where the Multiplex will be saved.
            - overwrite: whether to replace a network that is already in ``dir``.
            - **kw_args: additional keyword arguments forwarded to ``io.save_multiplex``.

        Raises:
            - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
            - ValueError: if there are no edges to save.
        """
        edges = self.edges
        vertices = self.vertices
        if vertices is None:
            self.update_vertices()
            vertices = self.vertices
        period = self.period
        edges, vertices = io.save_multiplex(
            edges=edges,
            vertices=vertices,
            dir=dir,
            period=period,
            overwrite=overwrite,
            **kw_args,
        )
        self.edges = edges
        self.vertices = vertices
