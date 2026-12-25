"""Conversion of edges and vertices tables to sparse matrices."""

import ibis
from ibis import row_number, Table, _
from scipy.sparse import csr_matrix
from collections.abc import Iterator

import logging

logger = logging.getLogger(__name__)


def same_id_type(edges: Table) -> Table:
    """
    Give ``src`` and ``dst`` the same integer type, so that they can be combined.

    Args:
        - edges: table with ``src`` and ``dst`` columns.

    Returns:
        - The edges table. Both columns are ``int64`` if their types were different.
    """
    schema = edges.schema()
    if schema["src"] == schema["dst"]:
        return edges
    return edges.cast({"src": "int64", "dst": "int64"})


def vertex_ids_from_edges(edges: Table) -> Table:
    """
    Derive the vertex ids from an edge list.

    Args:
        - edges: table with ``src`` and ``dst`` columns.

    Returns:
        - Table with a column ``id`` that contains each vertex once, sorted by ``id``.
    """
    edges = same_id_type(edges)
    src = edges.select(id="src")
    dst = edges.select(id="dst")
    return src.union(dst, distinct=True).order_by("id")


def vertex_index(vertices: Table) -> Table:
    """
    Number the vertices, starting at 0.

    The numbers are the rows and columns of matrices, and the nodes of untyped graphs. All
    conversions in muxpack use this function.

    Args:
        - vertices: table with the column ``id``. Ids that occur more than once get one number.

    Returns:
        - Lazy table with the columns ``id`` and ``idx``, sorted by ``id``.

    Example:
        >>> from muxpack.to_csr_matrix import vertex_index
        >>> vertex_index(ibis.memtable({"id": [30, 10, 30]})).to_pandas()
           id  idx
        0  10    0
        1  30    1
    """
    # the explicit order is needed, because tables do not have a fixed row order
    return (
        vertices.select("id")
        .distinct()
        .mutate(idx=row_number().over(order_by="id"))
        .order_by("idx")
    )


def resolve_weight(
    edges: Table, use_weight: bool | str | ibis.Value | ibis.Deferred
) -> Table:
    """
    Make sure that the weights to use are in a column named ``weight``.

    Args:
        - edges: the edges table.
        - use_weight: ``False`` for no weights, ``True`` for the column ``weight``, the
          name of another column, or an ibis expression.

    Returns:
        - The edges table, with the requested weights in the column ``weight``. The
          table is unchanged if ``use_weight`` is ``False``.

    Raises:
        - ValueError: if the weight column does not exist.
    """
    if use_weight is False:
        return edges

    if use_weight is True:
        use_weight = "weight"

    if isinstance(use_weight, str):
        if use_weight not in edges.columns:
            raise ValueError(f"Weight column '{use_weight}' not found in edges table")
        use_weight = edges[use_weight]

    return edges.mutate(weight=use_weight)


def to_row_col_idx(edges: Table, vertices: Table, use_weight: bool = False) -> Table:
    """
    Replace the vertex ids in the edges by positions in a matrix.

    This is the first step of ``to_csr_matrix``. Use it if you want to do something with the
    positions yourself, such as writing them to a file for another program.

    Args:
        - edges: table with the columns ``src`` and ``dst``.
        - vertices: table with the column ``id``. Edges with other vertices are left out.
        - use_weight: whether to include the column ``weight``, summed over the edges between the same
          two vertices.

    Returns:
        - Lazy table with a row for each pair of linked vertices. The columns are ``data`` (always
          ``True``), ``row``, ``col``, and ``weight`` if requested.

    Example:
        >>> from muxpack.to_csr_matrix import to_row_col_idx
        >>> to_row_col_idx(m.edges, m.vertices).order_by("row", "col").to_pandas()
           data  row  col
        0  True    0    1
        1  True    1    0
        2  True    1    2
        3  True    2    1
    """
    v = vertex_index(vertices)
    row = v.select(src="id", row="idx")
    col = v.select(dst="id", col="idx")

    if use_weight:
        idx_edges = (
            # float64, because scipy does not support decimals
            edges.aggregate(weight=_.weight.sum().cast("float64"), by=["src", "dst"])
            .inner_join(row, "src")
            .inner_join(col, "dst")
            .mutate(data=True)
            .select("data", "row", "col", "weight")
        )

        logger.debug("Created weighted row-col index tables.")
    else:
        # may sum the number of columns
        idx_edges = (
            edges[["src", "dst"]]
            .distinct()
            .inner_join(row, "src")
            .inner_join(col, "dst")
            .mutate(data=True)
            .select("data", "row", "col")
        )

        logger.debug("Created row-col index table with edges.")
    return idx_edges


def idx_to_csr_matrix(
    idx: Table, vertices: Table, use_weight: bool = False
) -> csr_matrix:
    """
    Make a sparse matrix from positions.

    This is the second step of ``to_csr_matrix``.

    Args:
        - idx: table made by ``to_row_col_idx``.
        - vertices: the same vertices table that was used to make ``idx``. It determines the size of
          the matrix.
        - use_weight: whether to use the column ``weight`` of ``idx`` as values.

    Returns:
        - ``scipy.sparse.csr_matrix`` with a row and column for each vertex.

    Example:
        >>> from muxpack.to_csr_matrix import idx_to_csr_matrix, to_row_col_idx
        >>> idx = to_row_col_idx(m.edges, m.vertices)
        >>> idx_to_csr_matrix(idx, m.vertices).shape
        (3, 3)
    """
    # TODO maybe to_parquet()?
    coo = idx.execute()
    logger.debug(f"COO matrix data: {coo}")

    n = vertices.select("id").distinct().count().execute()
    logger.debug(f"Number of vertices: {n}")
    values = coo["weight"] if use_weight else coo["data"]
    M = csr_matrix((values, (coo["row"], coo["col"])), shape=(n, n))
    return M


def to_csr_matrix(
    edges: Table,
    vertices: Table,
    use_weight: bool | str | ibis.Value | ibis.Deferred = False,
) -> csr_matrix:
    """
    Make a sparse adjacency matrix from tables.

    Rows are the source vertices and columns the destination vertices, in the order of
    ``vertex_index(vertices)``.

    Args:
        - edges: table with the columns ``src`` and ``dst``.
        - vertices: table with the column ``id``. Edges with other vertices are left out.
        - use_weight: what to use as values. ``False`` gives ``True`` for every pair of linked
          vertices, ``True`` gives the column ``weight``. See ``Multiplex.to_csr_matrix`` for the
          other options.

    Returns:
        - ``scipy.sparse.csr_matrix`` with a row and column for each vertex. The values are ``bool``,
          or ``float64`` with weights.

    Raises:
        - ValueError: if the weight column does not exist.

    Example:
        Select the vertices to get a part of the matrix:

        >>> children = m.vertices.filter(m.vertices.id > 1)
        >>> mp.to_csr_matrix(m.edges, children).astype(int).toarray()
        array([[0, 1],
               [1, 0]])
    """
    weighted = use_weight is not False
    edges = resolve_weight(edges, use_weight)
    edges_row_col = to_row_col_idx(edges, vertices=vertices, use_weight=weighted)
    M = idx_to_csr_matrix(edges_row_col, vertices=vertices, use_weight=weighted)
    return M


def to_period_csr_matrix(
    edges: Table, vertices: Table, periods: list[int] | None = None
) -> Iterator[tuple[csr_matrix, int]]:
    """
    Make a sparse adjacency matrix for each period from tables.

    All matrices have the same rows and columns, in the order of ``vertex_index(vertices)``. Each
    matrix is made when the loop gets to it.

    Args:
        - edges: table with the columns ``src``, ``dst`` and ``period``.
        - vertices: table with the column ``id``. Edges with other vertices are left out.
        - periods: the periods to make a matrix for. If ``None`` or empty, all periods in ``edges``.

    Yields:
        - Tuple of ``(matrix, period)``.

    Example:
        >>> from muxpack.to_csr_matrix import to_period_csr_matrix
        >>> for matrix, period in to_period_csr_matrix(edges, vertices, periods=[2021]):
        ...     print(period, matrix.shape)
        2021 (4, 4)
    """
    if periods is None or len(periods) == 0:
        periods = edges[["period"]].distinct().period.to_list()

    for period in periods:
        E_y = edges.filter(_.period == period)
        V_y = vertices

        yield to_csr_matrix(E_y, V_y), period
