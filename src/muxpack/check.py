"""Checks for the columns of edges and vertices tables."""

from ibis.expr.types import Table
from ibis import dtype

import logging

logger = logging.getLogger(__name__)


def check_edges(edges: Table, check_period: bool = True) -> bool:
    """
    Check whether a table can be used as ``edges``.

    The table must have the integer columns ``src``, ``dst``, ``relationtype`` and ``period``, and the
    text column ``layer``. If there is a column ``weight``, it must contain numbers. Only the
    columns and their types are checked, not the values.

    Args:
        - edges: the table to check.
        - check_period: whether the column ``period`` is required. It is for a
          ``MultiplexSeries``, but not for a ``Multiplex``.

    Returns:
        - ``True`` if the table can be used, ``False`` otherwise. The reason is logged as a warning.

    Example:
        >>> mp.check_edges(ms.edges)
        True
        >>> mp.check_edges(ms.edges.drop("layer"))
        False
    """

    # the column types can be int32 or int64, but they must be integers, and the layer column must be a string
    expect_types = {
        "src": "integer",
        "dst": "integer",
        "period": "integer",
        "layer": "string",
        "relationtype": "integer",
    }

    if not check_period:
        expect_types.pop("period", None)

    opt_types = {"weight": "numeric"}

    if check_column_type(edges, expect_types, optional=False):
        if check_column_type(edges, opt_types, optional=True):
            return True
    return False


def check_vertices(vertices: Table, check_period: bool = True) -> bool:
    """
    Check whether a table can be used as ``vertices``.

    The table must have the integer columns ``id`` and ``period``. Only the columns and their types
    are checked, not the values.

    Args:
        - vertices: the table to check.
        - check_period: whether the column ``period`` is required. It is for a
          ``MultiplexSeries``, but not for a ``Multiplex``.

    Returns:
        - ``True`` if the table can be used, ``False`` otherwise. The reason is logged as a warning.

    Example:
        >>> mp.check_vertices(ms.vertices)
        True
        >>> mp.check_vertices(ms.vertices.drop("period"), check_period=False)
        True
    """
    required_columns = {"id", "period"} if check_period else {"id"}

    if not required_columns.issubset(set(vertices.columns)):
        logger.warning(f"Missing columns: {required_columns - set(vertices.columns)}")
        return False

    expect_types = {"id": "integer"}

    if check_period:
        expect_types["period"] = "integer"

    if not check_column_type(vertices, expect_types, optional=False):
        return False

    return True


def check_column_type(
    t: Table, expected_types: dict[str, str], optional: bool = False
) -> bool:
    """
    Check whether the columns of a table have the expected types.

    Args:
        - t: the table to check.
        - expected_types: dictionary with the expected type for each column name. This can be
          ``"integer"`` (any size), ``"string"``, ``"numeric"`` (integers and decimal numbers), or a
          specific ibis type such as ``"int32"``.
        - optional: whether columns may be missing. The type of columns that do exist is still
          checked.

    Returns:
        - ``True`` if all columns have the expected type, ``False`` otherwise. The reason is logged
          as a warning.

    Example:
        >>> from muxpack.check import check_column_type
        >>> check_column_type(ms.edges, {"src": "integer", "layer": "string"})
        True
        >>> check_column_type(ms.edges, {"weight": "numeric"}, optional=True)
        True
    """
    for column, expected_type in expected_types.items():
        if column not in t.columns:
            if optional is True:
                logger.info(f"Optional column '{column}' is missing.")
                continue
            else:
                logger.warning(f"Column '{column}' is missing.")
                return False

        col = t[column]
        coltype = col.type()
        # these names stand for a group of types, and are not ibis types themselves
        if expected_type == "integer":
            valid = coltype.is_integer()
        elif expected_type == "string":
            valid = coltype.is_string()
        elif expected_type == "numeric":
            valid = coltype.is_numeric()
        else:
            valid = dtype(expected_type) == coltype

        if valid:
            continue

        logger.warning(
            f"Incorrect type for column '{column}': '{coltype}', expected {expected_type}"
        )
        return False
    return True
