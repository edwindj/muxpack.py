"""Networks with several layers, in one period.

This module defines :class:`Multiplex`.
"""

import ibis
from ibis import _

from .check import check_edges, check_vertices
from pathlib import Path
from .networkx import to_MultiDiGraph, to_typed_MultiDiGraph
from .relationtypes import read_relationtypes
from .tables import save_multiplex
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
    A network with several layers, in one period.

    Each layer contains a different kind of link between the same vertices, such as ``family`` or
    ``school``. You usually get a ``Multiplex`` from ``MultiplexSeries.get_multiplex`` or
    ``read_multiplex``. The tables are lazy: data stays on disk until you ask for a result.

    For several periods, use ``MultiplexSeries``.
    """

    #: Table with a row for each edge: ``src``, ``dst``, ``layer``, ``relationtype``, and
    #: optionally ``weight`` and other columns.
    edges: ibis.Table

    #: Table with a row for each vertex: ``id`` and optional other columns. ``None`` if there
    #: is no such table.
    vertices: ibis.Table | None

    #: The period of the network, or ``None``.
    period: int | None

    #: Table that explains the relationtypes: ``layer``, ``relationtype``, ``label`` and optional
    #: other columns. ``None`` if there is no such table.
    relationtypes: ibis.Table | None

    def __init__(
        self,
        edges: ibis.Table,
        vertices: ibis.Table | None = None,
        period: int | None = None,
        relationtypes: ibis.Table | None = None,
    ) -> None:
        """
        Make a multiplex from tables. To open a saved multiplex, use ``read_multiplex``.

        Only the columns and their types are checked, not the values.

        Args:
            - edges: table with a row for each edge. It must have the integer columns ``src``,
              ``dst`` and ``relationtype``, and the text column ``layer``. A column ``weight`` with
              numbers is optional.
            - vertices: table with a row for each vertex. It must have the integer column ``id``, and
              can have other columns. If ``None``, the vertices are derived from the edges when they
              are needed.
            - period: the period of the network, or ``None`` if it has no period. When the network is
              saved, only the edges of this period are written.
            - relationtypes: table that explains the relationtypes, with the columns ``layer``,
              ``relationtype`` and ``label``. It can have other columns.

        Raises:
            - ValueError: if ``edges`` or ``vertices`` misses a column, or a column has the wrong
              type. The log shows which column.

        Example:
            >>> edges = ibis.memtable(
            ...     {
            ...         "src": [1, 2],
            ...         "dst": [2, 1],
            ...         "layer": ["family", "family"],
            ...         "relationtype": [2, 1],
            ...     }
            ... )
            >>> small = mp.Multiplex(edges, period=2020)
            >>> small.layers()
            ['family']
        """
        if not check_edges(edges, check_period=False):
            raise ValueError("Invalid edges table")

        if vertices is not None and not check_vertices(vertices, check_period=False):
            raise ValueError("Invalid vertices table")

        self.period = period
        self.edges = edges
        self.vertices = vertices
        self.relationtypes = relationtypes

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

        The nodes of the graph from ``to_networkx`` have the same numbers. The numbers only apply to
        this network: they can differ from those of the ``MultiplexSeries`` it was taken from.

        Returns:
            - Lazy table with the columns ``id`` (vertex id) and ``idx`` (position, starting at 0),
              sorted by ``id``.

        Example:
            >>> m.vertex_index().to_pandas()
               id  idx
            0   1    0
            1   2    1
            2   3    2
        """
        return vertex_index(self._vertices_or_derived())

    def layers(self) -> list[str]:
        """
        List the layers for which there are edges.

        Returns:
            - Sorted list of layer names.

        Example:
            >>> m.layers()
            ['family', 'household', 'school']
        """
        layers = self.edges.select("layer").distinct().order_by("layer").layer.to_list()
        return layers

    def update_vertices(self) -> None:
        """
        Replace the vertices table by the vertices that occur in the edges.

        This changes the object. Vertices without edges and extra columns, such as names, are lost.
        The new table is in memory.

        Example:
            >>> m.edges = m.edges.filter(m.edges.layer == "family")
            >>> m.update_vertices()
            >>> m.vertices.id.to_list()
            [1, 2]
        """
        self.vertices = ibis.memtable(vertex_ids_from_edges(self.edges).to_pyarrow())

    def to_csr_matrix(
        self, use_weight: bool | str | ibis.Value | ibis.Deferred = False
    ) -> csr_matrix:
        """
        Make one sparse adjacency matrix, with all layers merged.

        Rows are the source vertices and columns the destination vertices. Edges with a vertex that
        is not in ``vertices`` are left out. Use ``to_csr_matrices`` for a separate matrix for each
        layer.

        Args:
            - use_weight: what to use as values:

              - ``False``: ``True`` for every pair of linked vertices, also if there are several
                edges between them.
              - ``True``: the column ``weight``.
              - a text: the column with this name.
              - an ibis expression: the result of a calculation, such as ``m.edges.weight * 2``.

              If there are several edges between two vertices, their weights are summed.

        Returns:
            - ``scipy.sparse.csr_matrix`` with a row and column for each vertex. The values are
              ``bool``, or ``float64`` with weights. Use ``vertex_index`` to look up which vertex a
              row or column belongs to.

        Raises:
            - ValueError: if the weight column does not exist.

        Example:
            >>> m.to_csr_matrix().astype(int).toarray()
            array([[0, 1, 0],
                   [1, 0, 1],
                   [0, 1, 0]])

            Count the number of edges between vertices, by giving each edge the weight 1:

            >>> m.to_csr_matrix(use_weight=ibis.literal(1)).toarray()
            array([[0., 2., 0.],
                   [2., 0., 1.],
                   [0., 1., 0.]])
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
        Make a sparse adjacency matrix for each layer.

        All matrices have the same rows and columns, so you can compare layers directly. They are all
        in memory at the same time; use ``layers`` to select the ones you need.

        Args:
            - layers: names of the layers to make a matrix for. If ``None``, all layers.
            - use_weight: what to use as values, see ``to_csr_matrix``.

        Returns:
            - Dictionary with a ``scipy.sparse.csr_matrix`` for each layer name. Use ``vertex_index``
              to look up which vertex a row or column belongs to.

        Raises:
            - ValueError: if the weight column does not exist.

        Example:
            >>> matrices = m.to_csr_matrices(layers=["family", "school"])
            >>> matrices["school"].astype(int).toarray()
            array([[0, 0, 0],
                   [0, 0, 1],
                   [0, 1, 0]])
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
        Count the outgoing edges of each vertex.

        Every row in ``edges`` counts. If two vertices are linked in several layers, all these edges
        are counted. Vertices without outgoing edges are included, with 0.

        Args:
            - by_layer: whether to count the edges of each layer separately.

        Returns:
            - Lazy table with the columns ``id`` and ``outdegree``, sorted by ``id``. With
              ``by_layer=True`` there is also a column ``layer``, and a row for every combination of
              vertex and layer.

        Example:
            >>> m.outdegree().to_pandas()
               id  outdegree
            0   1          2
            1   2          3
            2   3          1

            >>> m.outdegree(by_layer=True).limit(3).to_pandas()
               id      layer  outdegree
            0   1     family          1
            1   1  household          1
            2   1     school          0
        """
        E = self.edges
        keys = ["id"]
        index = self._vertices_or_derived().select("id").distinct()
        if by_layer:
            keys.append("layer")
            index = index.cross_join(E.select("layer").distinct())

        counts = E.rename(id="src").group_by(keys).aggregate(outdegree=_.count())
        return (
            index.left_join(counts, keys)
            .select(*keys, outdegree=_.outdegree.fill_null(0))
            .order_by(keys)
        )

    def to_networkx(self) -> nx.MultiDiGraph:
        """
        Make an untyped NetworkX graph.

        This is a projection: layers and relationtypes are dropped, and all edges from one vertex to
        another are merged into one. Use it to study the structure of the network, such as its
        components. Use ``to_typed_networkx`` if you need layers and relationtypes.

        The graph is completely in memory.

        Returns:
            - ``networkx.MultiDiGraph``. The nodes are positions, not vertex ids; use
              ``vertex_index`` to look up the ids.

        Example:
            >>> graph = m.to_networkx()
            >>> sorted(graph.edges())
            [(0, 1), (1, 0), (1, 2), (2, 1)]

            Use vertex ids as nodes instead:

            >>> import networkx as nx
            >>> index = m.vertex_index().to_pandas()
            >>> graph = nx.relabel_nodes(graph, dict(zip(index.idx, index.id.tolist())))
            >>> sorted(graph.edges())
            [(1, 2), (2, 1), (2, 3), (3, 2)]
        """
        return to_MultiDiGraph(self.edges, self._vertices_or_derived())

    def to_typed_networkx(self) -> nx.MultiDiGraph:
        """
        Make a NetworkX graph that keeps layers and relationtypes.

        Every row in ``edges`` becomes a separate edge, so two vertices can be linked by several
        edges. Edges with a vertex that is not in ``vertices`` are left out.

        The graph is completely in memory, and takes more memory than that of ``to_networkx``.

        Returns:
            - ``networkx.MultiDiGraph`` with vertex ids as nodes. Edges have the attributes ``layer``,
              ``relationtype`` and any other columns of ``edges``, such as ``weight``. Nodes have the
              other columns of ``vertices`` as attributes.

        Example:
            >>> graph = m.to_typed_networkx()
            >>> graph.nodes[1]["name"]
            'Anna'
            >>> for src, dst, attributes in graph.edges(1, data=True):
            ...     print(src, dst, attributes["layer"], attributes["relationtype"])
            1 2 family 2
            1 2 household 3
        """
        return to_typed_MultiDiGraph(self.edges, self._vertices_or_derived())

    def save(self, dir: Path | str, overwrite: bool = False, **kw_args) -> None:
        """
        Save the network to a directory, in the MuxPack format.

        Afterwards, the object uses the saved files. Open the network again with ``read_multiplex``. If
        there is no vertices table, it is derived from the edges.

        An existing network is only replaced with ``overwrite=True``. The old network is then removed
        completely, but other files in the directory are kept. If saving fails, the old network stays
        intact. It is safe to save to the directory that the network was read from.

        Args:
            - dir: the directory to save to. It is created if it does not exist.
            - overwrite: whether to replace a network that is already in ``dir``.
            - **kw_args: options for ``pyarrow.dataset.write_dataset``, which writes the edges. These
              are rarely needed.

        Raises:
            - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
            - ValueError: if there are no edges to save, or if an id, period or relationtype does not
              fit in a 32-bit integer.

        Example:
            >>> m.save("network_2020")
            >>> mp.read_multiplex("network_2020").period
            2020
        """
        edges = self.edges
        vertices = self.vertices
        if vertices is None:
            self.update_vertices()
            vertices = self.vertices
        period = self.period
        edges, vertices = save_multiplex(
            edges=edges,
            vertices=vertices,
            dir=dir,
            period=period,
            overwrite=overwrite,
            relationtypes=self.relationtypes,
            **kw_args,
        )
        self.edges = edges
        self.vertices = vertices
        # the file that relationtypes was read from may have been replaced
        con = edges.get_backend()
        self.relationtypes = read_relationtypes(con, [Path(dir) / "relationtype.csv"])
