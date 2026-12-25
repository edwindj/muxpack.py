"""Networks with several layers, over several periods.

This module defines :class:`MultiplexSeries`.
"""

import ibis
from ibis import _

from .networkx import to_MultiDiGraph
from .relationtypes import default_relationtypes
from .to_csr_matrix import (
    resolve_weight,
    same_id_type,
    to_csr_matrix,
    vertex_ids_from_edges,
    vertex_index,
)

from .check import check_edges, check_vertices
from pathlib import Path
from . import io
from .multiplex import Multiplex
import logging
from collections.abc import Iterator
from scipy.sparse import csr_matrix
import networkx as nx

logger = logging.getLogger(__name__)


class MultiplexSeries:
    """
    A network with several layers, over several periods.

    This is the class to start with if your data covers more than one period. It holds three
    tables: ``edges``, ``vertices`` and ``relationtypes``. The tables are lazy: data stays on
    disk until you ask for a result.

    Use ``read_multiplexseries`` to open a saved series, ``get_multiplex`` for the network of
    one period, and ``add_filter`` to select a part of the edges.
    """

    #: Table with a row for each edge: ``src``, ``dst``, ``period``, ``layer``, ``relationtype``, and
    #: optionally ``weight`` and other columns.
    edges: ibis.Table

    #: Table with a row for each vertex in each period: ``id``, ``period`` and optional other
    #: columns. ``None`` if there is no such table.
    vertices: ibis.Table | None

    #: Table that explains the relationtypes: ``layer``, ``relationtype``, ``label`` and optional
    #: other columns. ``None`` if there is no such table.
    relationtypes: ibis.Table | None

    def __init__(
        self,
        edges: ibis.Table,
        vertices: ibis.Table | None = None,
        relationtypes: ibis.Table | None = None,
    ) -> None:
        """
        Make a multiplex series from tables. To open a saved series, use
        ``read_multiplexseries``.

        Only the columns and their types are checked, not the values.

        Args:
            - edges: table with a row for each edge. It must have the integer columns ``src``,
              ``dst``, ``period`` and ``relationtype``, and the text column ``layer``. A column
              ``weight`` with numbers is optional.
            - vertices: table with a row for each vertex in each period. It must have the integer
              columns ``id`` and ``period``, and can have other columns. If ``None``, the vertices
              are derived from the edges when they are needed.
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
            ...         "period": [2020, 2020],
            ...         "layer": ["family", "family"],
            ...         "relationtype": [2, 1],
            ...     }
            ... )
            >>> small = mp.MultiplexSeries(edges)
            >>> small.periods()
            [2020]
        """
        if not check_edges(edges):
            raise ValueError("Invalid edges table")

        if vertices is not None and not check_vertices(vertices):
            raise ValueError("Invalid vertices table")

        self.edges = edges
        self.vertices = vertices
        self.relationtypes = relationtypes

    @property
    def vertex_ids(self) -> ibis.Table:
        """
        The ids of all vertices in the series, over all periods.

        They come from ``vertices``, or from ``edges`` if there is no vertices table. To look up
        rows of a matrix, use ``vertex_index``.

        Returns:
            - Lazy table with a column ``id`` that contains each vertex once, sorted by ``id``.

        Example:
            >>> ms.vertex_ids.id.to_list()
            [1, 2, 3, 4]
        """
        if self.vertices is None:
            return vertex_ids_from_edges(self.edges)
        return self.vertices.select("id").distinct().order_by("id")

    def vertex_index(self) -> ibis.Table:
        """
        Show which vertex belongs to which row and column of the matrices.

        The nodes of the graphs from ``to_networkx`` have the same numbers. The index covers the
        vertices of all periods, and is the same for every period.

        Returns:
            - Lazy table with the columns ``id`` (vertex id) and ``idx`` (position, starting at
              0), sorted by ``id``.

        Example:
            >>> ms.vertex_index().to_pandas()
               id  idx
            0   1    0
            1   2    1
            2   3    2
            3   4    3
        """
        return vertex_index(self.vertex_ids)

    def periods(self) -> list[int]:
        """
        List the periods for which there are edges.

        If a filter is active, only the periods that are left are listed.

        Returns:
            - Sorted list of periods.

        Example:
            >>> ms.periods()
            [2020, 2021]
        """
        periods = (
            self.edges.select("period").distinct().order_by("period").period.to_list()
        )
        return periods

    def layers(self) -> list[str]:
        """
        List the layers for which there are edges, in any period.

        If a filter is active, only the layers that are left are listed.

        Returns:
            - Sorted list of layer names.

        Example:
            >>> ms.layers()
            ['family', 'household', 'school']
        """
        layers = self.edges.select("layer").distinct().order_by("layer").layer.to_list()
        return layers

    def to_csr_matrices(
        self,
        periods: list[int] | None = None,
        use_weight: bool | str | ibis.Value | ibis.Deferred = False,
    ) -> Iterator[tuple[csr_matrix, int]]:
        """
        Make a sparse adjacency matrix for each period.

        Rows are the source vertices and columns the destination vertices. All layers are merged;
        use ``add_filter`` first to select layers, or ``Multiplex.to_csr_matrices`` for one matrix
        per layer. The matrices of all periods have the same rows and columns, so you can compare
        them directly.

        Each matrix is made when the loop gets to it, so that they are not all in memory at the
        same time.

        Args:
            - periods: the periods to make a matrix for. If ``None``, all periods.
            - use_weight: what to use as values. ``False`` gives ``True`` for every pair of linked
              vertices, ``True`` gives the column ``weight``. See ``Multiplex.to_csr_matrix`` for
              the other options.

        Yields:
            - Tuple of ``(matrix, period)``. Use ``vertex_index`` to look up which vertex a row or
              column belongs to.

        Raises:
            - ValueError: if the weight column does not exist.

        Example:
            >>> for matrix, period in ms.to_csr_matrices():
            ...     print(period, "has", matrix.nnz, "pairs of linked vertices")
            2020 has 4 pairs of linked vertices
            2021 has 4 pairs of linked vertices

            Which links exist in both periods?

            >>> matrices = {period: matrix for matrix, period in ms.to_csr_matrices()}
            >>> both = matrices[2020].multiply(matrices[2021])
            >>> both.astype(int).toarray()
            array([[0, 1, 0, 0],
                   [1, 0, 0, 0],
                   [0, 0, 0, 0],
                   [0, 0, 0, 0]])
        """
        E = resolve_weight(self.edges, use_weight)
        weighted = use_weight is not False

        if periods is None:
            periods = self.periods()

        for period in periods:
            E_y = E.filter(_.period == period)
            yield to_csr_matrix(E_y, self.vertex_ids, use_weight=weighted), period

    def to_networkx(
        self, periods: list[int] | None = None
    ) -> Iterator[tuple[nx.MultiDiGraph, int]]:
        """
        Make an untyped NetworkX graph for each period.

        This is a projection: layers and relationtypes are dropped, and all edges from one vertex
        to another are merged into one. Use it to study the structure of the network, such as its
        components. Use ``to_typed_networkx`` if you need layers and relationtypes.

        A graph is completely in memory. Filter a large network first.

        Args:
            - periods: the periods to make a graph for. If ``None``, all periods.

        Yields:
            - Tuple of ``(graph, period)``. The graph is a ``networkx.MultiDiGraph`` with the
              vertices of all periods. The nodes are positions, not vertex ids; use
              ``vertex_index`` to look up the ids.

        Example:
            >>> for graph, period in ms.to_networkx():
            ...     print(period, sorted(graph.edges()))
            2020 [(0, 1), (1, 0), (1, 2), (2, 1)]
            2021 [(0, 1), (1, 0), (1, 3), (3, 1)]
        """
        if periods is None:
            periods = self.periods()

        for period in periods:
            E_y = self.edges.filter(_.period == period)
            yield to_MultiDiGraph(E_y, self.vertex_ids), period

    def to_typed_networkx(
        self, periods: list[int] | None = None
    ) -> Iterator[tuple[nx.MultiDiGraph, int]]:
        """
        Make a NetworkX graph for each period that keeps layers and relationtypes.

        Every row in ``edges`` becomes a separate edge. See ``Multiplex.to_typed_networkx`` for the
        attributes of the nodes and edges.

        A graph is completely in memory. Filter a large network first.

        Args:
            - periods: the periods to make a graph for. If ``None``, all periods.

        Yields:
            - Tuple of ``(graph, period)``. The graph is a ``networkx.MultiDiGraph`` with vertex ids
              as nodes. Unlike the graphs of ``to_networkx``, it only contains the vertices of its
              own period.

        Example:
            >>> for graph, period in ms.to_typed_networkx():
            ...     print(period, list(graph.nodes), graph.number_of_edges())
            2020 [1, 2, 3] 6
            2021 [1, 2, 4] 4
        """
        if periods is None:
            periods = self.periods()

        for period in periods:
            yield self.get_multiplex(period).to_typed_networkx(), period

    def update_vertices(self) -> None:
        """
        Replace the vertices table by the vertices that occur in the edges.

        Use this if you have no vertices table, or if you want to keep only the vertices that are
        left after ``add_filter``. This changes the object. Vertices without edges and extra columns,
        such as names, are lost. The new table is in memory.

        Example:
            >>> ms.add_filter(layers={"family": None})
            >>> ms.update_vertices()
            >>> ms.vertices.order_by("period", "id").to_pandas()
               id  period
            0   1    2020
            1   2    2020
            2   1    2021
            3   2    2021
        """
        E = same_id_type(self.edges)
        src = E.select(id="src", period="period").distinct()
        dst = E.select(id="dst", period="period").distinct()

        V = src.union(dst, distinct=True)
        self.vertices = ibis.memtable(V.to_pyarrow())

    def update_relationtypes(self) -> None:
        """
        Replace the relationtypes table by the relationtypes that occur in the edges.

        The labels combine the layer and the number, such as ``family_1``. This changes the object:
        existing labels are lost. It is not needed before saving, because ``save`` adds missing
        relationtypes itself.

        Example:
            >>> ms.update_relationtypes()
            >>> ms.relationtypes.to_pandas()
                   layer  relationtype        label
            0     family             1     family_1
            1     family             2     family_2
            2  household             3  household_3
            3     school             4     school_4
        """
        relationtypes = default_relationtypes(self.edges)
        logger.debug(
            f"Updated relationtypes table with {len(relationtypes)} unique relationtypes."
        )
        self.relationtypes = ibis.memtable(relationtypes)

    def get_multiplex(self, period: int) -> Multiplex:
        """
        Get the network of one period.

        Args:
            - period: the period, for example ``2020``.

        Returns:
            - ``Multiplex`` with the edges and vertices of this period. It is lazy, so this does not
              read data. If the period does not exist, the result has no edges; use ``periods`` to
              see which periods there are.

        Example:
            >>> m2021 = ms.get_multiplex(2021)
            >>> m2021.layers()
            ['family', 'school']
        """
        E_y = self.edges.filter(self.edges.period == period)
        if self.vertices is not None:
            V_y = self.vertices.filter(self.vertices.period == period)
        else:
            V_y = None
        return Multiplex(
            edges=E_y,
            vertices=V_y,
            period=period,
            relationtypes=self.relationtypes,
        )

    def multiplexes(self) -> list[tuple[int, Multiplex]]:
        """
        Get the networks of all periods, for use in a loop.

        Returns:
            - List of tuples ``(period, multiplex)``, sorted by period. Note the order:
              ``to_csr_matrices`` and ``to_networkx`` give the period last.

        Example:
            >>> for period, multiplex in ms.multiplexes():
            ...     print(period, multiplex.layers())
            2020 ['family', 'household', 'school']
            2021 ['family', 'school']
        """
        periods = self.periods()
        return [(period, self.get_multiplex(period)) for period in periods]

    def add_filter(
        self,
        periods: list[int] | None = None,
        layers: dict[str, list[int] | None] | None = None,
        src: list[int] | None = None,
        dst: list[int] | None = None,
    ) -> None:
        """
        Keep only the edges that match all conditions.

        This changes the object. Make a copy first if you still need all edges. A second call
        filters the remaining edges further. The filter is lazy: it is applied when you ask for a
        result, or save the network. Files on disk do not change.

        Only ``edges`` is filtered. ``vertices`` stays the same, so that matrices keep the same rows
        and columns. Use ``update_vertices`` to remove the vertices without edges.

        For all arguments, ``None`` or an empty list means that there is no condition.

        For other conditions, filter the table yourself, for example with
        ``ms.edges = ms.edges.filter(ms.edges.weight > 1)``.

        Args:
            - periods: the periods to keep.
            - layers: dictionary with the layers to keep, and for each layer a list of the
              relationtypes to keep. Use ``None`` instead of a list to keep all relationtypes of the
              layer.
            - src: ids of the source vertices to keep.
            - dst: ids of the destination vertices to keep.

        Raises:
            - ValueError: if ``layers`` is not a dictionary, or contains an unknown layer.

        Example:
            Keep all school edges, and the family edges to a parent:

            >>> from copy import copy
            >>> selection = copy(ms)
            >>> selection.add_filter(layers={"school": None, "family": [1]})
            >>> selection.layers()
            ['family', 'school']

            Who is Ben (vertex 2) linked to in 2021?

            >>> ben = copy(ms)
            >>> ben.add_filter(periods=[2021], src=[2])
            >>> sorted(ben.edges.dst.to_list())
            [1, 4]
        """
        E = self.edges

        flt: list[ibis.BooleanValue] = []

        if periods is not None and len(periods) > 0:
            flt.append(_.period.isin(periods))

        if layers is not None and len(layers) > 0:
            rt = []
            if not isinstance(layers, dict):
                raise ValueError("layers must be a dict of {layer:[relationtype]|None}")

            sl = self.layers()
            for layer, relationtypes in layers.items():
                if layer not in sl:
                    raise ValueError(f"Layer '{layer}' not found in multiplex series")
                e = _.layer == layer
                if relationtypes is not None and len(relationtypes) > 0:
                    e = ibis.and_(e, _.relationtype.isin(relationtypes))
                rt.append(e)

            flt.append(ibis.or_(*rt))

        if src is not None and len(src) > 0:
            vid = ibis.memtable({"id": src})
            # we use semi join because we expect the vertex list to be large
            E = E.semi_join(vid, _.src == vid.id)

        if dst is not None and len(dst) > 0:
            vid = ibis.memtable({"id": dst})
            # we use semi join because we expect the vertex list to be large
            E = E.semi_join(vid, _.dst == vid.id)

        logger.debug(f"Filter: {flt}")
        if len(flt):
            E = E.filter(flt)

        self.edges = E

    def __str__(self) -> str:
        """
        Summarize the series: ``print(ms)`` shows the number of edges and vertices, the periods and
        the layers.

        This counts the edges, which can take some time for a large network.

        Returns:
            - Text of several lines.

        Example:
            >>> print(ms)
            MultiplexSeries
              Edges: 10
              Vertices: 4
              Periods: [2020, 2021]
              Layers: ['family', 'household', 'school']
        """
        n_edges = self.edges.count().execute()
        n_vertices = self.vertex_ids.count().execute()
        periods = self.periods()
        layers = self.layers()
        return f"MultiplexSeries\n  Edges: {n_edges}\n  Vertices: {n_vertices}\n  Periods: {periods}\n  Layers: {layers}"

    def __copy__(self) -> "MultiplexSeries":
        """
        Copy the series: ``copy(ms)`` can be filtered without changing ``ms``.

        The data itself is not copied, so this is fast and takes hardly any memory.

        Returns:
            - New ``MultiplexSeries`` with the same tables.

        Example:
            >>> from copy import copy
            >>> only_2020 = copy(ms)
            >>> only_2020.add_filter(periods=[2020])
            >>> only_2020.periods(), ms.periods()
            ([2020], [2020, 2021])
        """
        return MultiplexSeries(self.edges, self.vertices, self.relationtypes)

    def collapse(self, period: int | None = None) -> Multiplex:
        """
        Merge all periods into one network.

        Edges with the same ``src``, ``dst``, ``layer`` and ``relationtype`` become one edge. Use this
        if it matters whether a link ever existed, but not when.

        Args:
            - period: a period to give to the result, for example the last one. This does not select
              edges: use ``get_multiplex`` for one period, or ``add_filter`` for several.

        Returns:
            - Lazy ``Multiplex``. If the edges have a ``weight``, the weights of merged edges are
              summed. Other extra columns of ``edges`` and ``vertices`` are dropped.

        Example:
            Ten edges become eight, because the family edges are the same in both periods:

            >>> collapsed = ms.collapse()
            >>> ms.edges.count().execute(), collapsed.edges.count().execute()
            (10, 8)
        """
        keys = ["src", "dst", "layer", "relationtype"]
        if "weight" in self.edges.columns:
            E = self.edges.group_by(keys).aggregate(weight=_.weight.sum())
        else:
            E = self.edges.select(keys).distinct()
        if self.vertices is not None:
            V = self.vertices.select("id").distinct()
        else:
            V = None
        return Multiplex(
            edges=E,
            vertices=V,
            period=period,
            relationtypes=self.relationtypes,
        )

    def collapse_to(self, dir: Path | str, overwrite: bool = False) -> None:
        """
        Merge all periods into one network, and save it.

        This is the same as ``ms.collapse().save(dir)``. The series itself does not change. Open the
        result with ``read_multiplex``.

        Args:
            - dir: the directory to save to. It is created if it does not exist.
            - overwrite: whether to replace a network that is already in ``dir``, see ``save``.

        Raises:
            - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
            - ValueError: if there are no edges to save, or if a number does not fit in a 32-bit
              integer.

        Example:
            >>> ms.collapse_to("collapsed_network")
            >>> mp.read_multiplex("collapsed_network").layers()
            ['family', 'household', 'school']
        """
        m = self.collapse()
        m.save(dir=dir, overwrite=overwrite)

    def save(self, dir: Path | str, overwrite: bool = False, **kw_args) -> None:
        """
        Save the series to a directory, in the MuxPack format.

        Filters are applied: only the edges that are left are saved. Afterwards, the object uses the
        saved files. This makes later steps faster if there were complicated filters.

        An existing network is only replaced with ``overwrite=True``. The old network is then removed
        completely, including periods that are not in the new one. Other files in the directory are
        kept. If saving fails, the old network stays intact. It is safe to save to the directory that
        the series was read from.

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
            >>> ms.save("my_network")
            >>> ms.add_filter(periods=[2021])
            >>> ms.save("my_network", overwrite=True)
            >>> mp.read_multiplexseries("my_network").periods()
            [2021]
        """
        edges = self.edges
        vertices = self.vertices
        relationtypes = self.relationtypes
        if vertices is None:
            mp = MultiplexSeries(edges=self.edges)
            mp.update_vertices()
            vertices = mp.vertices
        io.save_multiplexseries(
            edges=edges,
            vertices=vertices,
            relationtypes=relationtypes,
            dir=dir,
            overwrite=overwrite,
            **kw_args,
        )
        saved = io.read_multiplexseries(dir)
        self.edges = saved.edges
        self.vertices = saved.vertices
        # the file that relationtypes was read from may have been replaced
        self.relationtypes = saved.relationtypes
