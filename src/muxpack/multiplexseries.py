"""Multi-period multiplex graph representation.

This module defines :class:`MultiplexSeries`, which stores edges across periods
and exposes filtering, per-period access, collapsing, and persistence helpers.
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
from typing import Iterator, Tuple
from scipy.sparse import csr_matrix
import networkx as nx

logger = logging.getLogger(__name__)


class MultiplexSeries:
    """
    A multiplexseries is a series of Multiplex graphs with multiple layers, spanning multiple periods.
    """

    #: The edges of the multiplex. This is a table with columns "src", "dst", "period", "layer" and "relationtype".
    edges: ibis.Table

    #: The vertices of the multiplex. This is a table with a column "id","period" and optional additional columns.
    vertices: ibis.Table | None

    relationtypes: ibis.Table | None

    def __init__(
        self,
        edges: ibis.Table,
        vertices: ibis.Table | None = None,
        relationtypes: ibis.Table | None = None,
    ) -> None:
        """
        Initialize a multiplex series with the given edges and vertices tables.

        Args:
            - edges: table with columns ``src``, ``dst``, ``period``, ``layer``, and ``relationtype``.
            - vertices: table with column ``id``, ``period``, and optional additional columns.
              Must have a ``period`` column because the edges table has one.
            - relationtypes: table with columns ``relationtype``, ``layer``, ``label``,
              and optional additional columns.

        Raises:
            - ValueError: if the edges table does not satisfy the required schema.
            - ValueError: if the vertices table does not satisfy the required schema.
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
        They come from ``vertices``, or from the edges if there is no vertices table.
        The order is that of the rows and columns of the matrices.

        Returns:
            - Table with a column ``id`` that contains each vertex once, sorted by ``id``.
        """
        if self.vertices is None:
            return vertex_ids_from_edges(self.edges)
        return self.vertices.select("id").distinct().order_by("id")

    def vertex_index(self) -> ibis.Table:
        """
        Show which vertex belongs to which row and column of the matrices.
        The nodes of ``to_networkx`` have the same numbers.
        The index covers the vertices of all periods, and is the same for every period.

        Returns:
            - Table with columns ``id`` (vertex id) and ``idx`` (position, starting at 0),
              sorted by ``id``.

        Example::

            index = ms.vertex_index().to_pandas()
            index.id[5]  # the vertex id of row 5
        """
        return vertex_index(self.vertex_ids)

    def periods(self) -> list[int]:
        """
        Get the list of periods present in the multiplex series.

        Returns:
            - Sorted list of period values.
        """
        periods = (
            self.edges.select("period").distinct().order_by("period").period.to_list()
        )
        # periods = self.edges[["period"]].distinct().to_pandas().period.to_list()
        return periods

    def layers(self) -> list[str]:
        """
        Get the list of layers present in the multiplex series.

        Returns:
            - Sorted list of layer names.
        """
        layers = self.edges.select("layer").distinct().order_by("layer").layer.to_list()
        return layers

    def to_csr_matrices(
        self,
        periods: list[int] | None = None,
        use_weight: bool | str | ibis.Value | ibis.Deferred = False,
    ) -> Iterator[Tuple[csr_matrix, int]]:
        """
        Generate a sparse matrix for each period. All matrices have the same rows and
        columns; use ``vertex_index`` to look up which vertex they belong to.

        Args:
            - periods: list of periods to generate matrices for. If ``None``, all periods
              present in ``edges`` are used.
            - use_weight: what to use as matrix values, see ``Multiplex.to_csr_matrix``.

        Yields:
            - Tuple of ``(csr_matrix, period)``, one per period.

        Raises:
            - ValueError: if the weight column does not exist.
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
    ) -> Iterator[Tuple[nx.MultiDiGraph, int]]:
        """
        Generate an untyped NetworkX graph for each period.
        This is a projection: layers and relationtypes are dropped, and all edges from one
        vertex to another are merged into one. Use ``to_typed_networkx`` to keep them.

        Args:
            - periods: list of periods to generate graphs for. If ``None``, all periods
              present in ``edges`` are used.

        Yields:
            - Tuple of ``(MultiDiGraph, period)``, one per period. Every graph contains the
              vertices of all periods. The nodes are positions, not vertex ids; use
              ``vertex_index`` to look up the ids.
        """
        if periods is None:
            periods = self.periods()

        for period in periods:
            E_y = self.edges.filter(_.period == period)
            yield to_MultiDiGraph(E_y, self.vertex_ids), period

    def to_typed_networkx(
        self, periods: list[int] | None = None
    ) -> Iterator[Tuple[nx.MultiDiGraph, int]]:
        """
        Generate a NetworkX graph that keeps layers and relationtypes for each period.
        See ``Multiplex.to_typed_networkx`` for the nodes, edges and attributes.

        Args:
            - periods: list of periods to generate graphs for. If ``None``, all periods
              present in ``edges`` are used.

        Yields:
            - Tuple of ``(MultiDiGraph, period)``, one per period. Unlike the graphs of
              ``to_networkx``, a graph only contains the vertices of its own period.
        """
        if periods is None:
            periods = self.periods()

        for period in periods:
            yield self.get_multiplex(period).to_typed_networkx(), period

    def update_vertices(self) -> None:
        """
        Update the vertices table by deriving it from the edges table.
        This is useful when the vertices table was not provided at initialization.
        ``self.vertices`` is updated in place.
        """
        E = same_id_type(self.edges)
        src = E.select(id="src", period="period").distinct()
        dst = E.select(id="dst", period="period").distinct()

        V = src.union(dst, distinct=True)
        self.vertices = ibis.memtable(V.to_pyarrow())

    def update_relationtypes(self) -> None:
        """
        Update the relationtypes table by deriving it from the edges table.
        This is useful when the relationtypes table was not provided at initialization.
        A ``label`` column is constructed as ``"<layer>_<relationtype>"``.
        ``self.relationtypes`` is updated in place.
        """
        relationtypes = default_relationtypes(self.edges)
        logger.debug(
            f"Updated relationtypes table with {len(relationtypes)} unique relationtypes."
        )
        self.relationtypes = ibis.memtable(relationtypes)

    def get_multiplex(self, period: int) -> Multiplex:
        """
        Return the multiplex for a specific period.

        Args:
            - period: the period to retrieve.

        Returns:
            - Multiplex object containing only the edges and vertices for the given period.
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

    def multiplexes(self) -> list[Tuple[int, Multiplex]]:
        """
        Return all multiplexes in the series, one per period.

        Returns:
            - List of ``(period, Multiplex)`` tuples, ordered by period. Note that
              ``to_csr_matrices`` and ``to_networkx`` give the period last.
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
        Apply a filter to the multiplex series in place.
        Filtering is lazy: the filter is only executed when saving or converting
        to another format. Passing ``None`` or an empty list for any argument
        means no filtering is applied for that dimension.

        Only ``edges`` is filtered. ``vertices`` does not change, so the matrices keep the
        same rows and columns.

        For advanced filtering, modify the ``edges`` property directly using
        ibis expressions.

        Args:
            - periods: list of periods to keep.
            - layers: dict of {layer:[relationtype]} to keep. Use ``None`` or an empty list
              to keep all relationtypes for that layer.
            - src: list of source vertex ids (ego) to keep.
            - dst: list of destination vertex ids (alters) to keep.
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
        Return a string representation of the multiplex series.

        Returns:
            - String with number of edges, vertices, and periods.
        """
        n_edges = self.edges.count().execute()
        n_vertices = self.vertex_ids.count().execute()
        periods = self.periods()
        layers = self.layers()
        return f"MultiplexSeries\n  Edges: {n_edges}\n  Vertices: {n_vertices}\n  Periods: {periods}\n  Layers: {layers}"

    def __copy__(self) -> "MultiplexSeries":
        """
        Return a shallow copy of this MultiplexSeries.

        Returns:
            - A new MultiplexSeries sharing the same ``edges`` and ``vertices`` tables.
        """
        return MultiplexSeries(self.edges, self.vertices, self.relationtypes)

    def collapse(self, period: int | None = None) -> Multiplex:
        """
        Collapse the multiplex series into a single Multiplex by discarding period
        information. Edges with the same ``src``, ``dst``, ``layer`` and ``relationtype``
        are merged into one. This is useful for analyses that do not require temporal
        information.

        Args:
            - period: optional period to give to the result. It does not select edges, use
              ``get_multiplex`` for that.

        Returns:
            - Multiplex containing all distinct edges across all periods. If the edges have a
              ``weight``, the weights of merged edges are summed. Other extra columns of
              ``edges`` and ``vertices`` are dropped.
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
        Collapse the multiplex series and save the result to disk.
        This is a convenience method equivalent to calling ``collapse()`` followed
        by ``Multiplex.save()``.

        Args:
            - dir: path to the directory where the collapsed Multiplex will be saved.
            - overwrite: whether to replace a network that is already in ``dir``.

        Raises:
            - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
            - ValueError: if there are no edges to save, or if an id, period or
              relationtype does not fit in a 32-bit integer.
        """
        m = self.collapse()
        m.save(dir=dir, overwrite=overwrite)

    def save(self, dir: Path | str, overwrite: bool = False, **kw_args) -> None:
        """
        Save the multiplex series to disk.
        The directory is created if it does not exist. If it already contains a network, that
        is only replaced with ``overwrite=True``; the old network is then removed completely,
        but other files in the directory are kept. It is safe to save to the directory that
        the network was read from.
        Saving also evaluates the lazy ``edges`` and ``vertices`` expressions and
        updates them to point at the saved files, which can improve subsequent
        performance.

        Args:
            - dir: path to the directory where the MultiplexSeries will be saved.
            - overwrite: whether to replace a network that is already in ``dir``.
            - **kw_args: additional keyword arguments forwarded to
              ``io.save_multiplexseries``.

        Raises:
            - FileExistsError: if ``dir`` contains a network and ``overwrite`` is ``False``.
            - ValueError: if there are no edges to save, or if an id, period or
              relationtype does not fit in a 32-bit integer.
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
