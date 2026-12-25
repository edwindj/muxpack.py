"""Tracing matrix positions and graph nodes back to vertices."""

from collections.abc import Iterator

import ibis
import networkx as nx
import pytest

from muxpack import Multiplex, MultiplexSeries


@pytest.fixture()
def edges() -> Iterator[ibis.Table]:
    yield ibis.memtable(
        {
            "src": [30, 30, 30, 10, 20],
            "dst": [10, 10, 10, 20, 40],
            "period": [2020, 2020, 2020, 2020, 2021],
            "layer": ["A", "A", "B", "A", "A"],
            "relationtype": [1, 2, 3, 1, 1],
            "weight": [0.5, 1.0, 1.5, 2.0, 2.5],
        }
    )


@pytest.fixture()
def vertices() -> Iterator[ibis.Table]:
    # not sorted, and vertex 50 has no edges
    yield ibis.memtable(
        {
            "id": [30, 10, 50, 20, 40, 20],
            "period": [2020, 2020, 2020, 2020, 2021, 2021],
            "age": [3, 1, 5, 2, 4, 2],
        }
    )


@pytest.fixture()
def m(edges, vertices) -> Iterator[Multiplex]:
    yield MultiplexSeries(edges, vertices).get_multiplex(2020)


def index_of(x: Multiplex | MultiplexSeries) -> dict[int, int]:
    index = x.vertex_index().to_pandas()
    assert list(index.columns) == ["id", "idx"]
    assert index.idx.tolist() == list(range(len(index)))
    return dict(zip(index.id.tolist(), index.idx.tolist(), strict=True))


def test_vertex_index_is_sorted_by_id(edges, vertices, m):
    assert index_of(m) == {10: 0, 20: 1, 30: 2, 50: 3}

    ms = MultiplexSeries(edges, vertices)
    assert index_of(ms) == {10: 0, 20: 1, 30: 2, 40: 3, 50: 4}


def test_vertex_index_without_vertices(edges):
    assert index_of(MultiplexSeries(edges)) == {10: 0, 20: 1, 30: 2, 40: 3}
    assert index_of(Multiplex(edges)) == {10: 0, 20: 1, 30: 2, 40: 3}


def test_vertex_index_matches_multiplex_conversions(m):
    idx = index_of(m)
    expected = {(idx[30], idx[10]), (idx[10], idx[20])}

    def positions(matrix) -> set[tuple[int, int]]:
        row, col = matrix.nonzero()
        return set(zip(row.tolist(), col.tolist(), strict=True))

    assert positions(m.to_csr_matrix()) == expected
    assert positions(m.to_csr_matrix(use_weight=True)) == expected
    assert positions(m.to_csr_matrices()["A"]) == expected
    assert set(m.to_networkx().edges()) == expected
    assert m.to_networkx().number_of_nodes() == len(idx)


def test_vertex_index_matches_series_conversions(edges, vertices):
    ms = MultiplexSeries(edges, vertices)
    idx = index_of(ms)
    for matrix, period in ms.to_csr_matrices():
        assert matrix.shape == (5, 5)
        assert matrix[idx[20], idx[40]] == (period == 2021)
        assert matrix[idx[30], idx[10]] == (period == 2020)


def test_duplicate_vertices_are_counted_once(edges):
    vertices = ibis.memtable({"id": [30, 10, 20, 10, 40]})
    assert Multiplex(edges, vertices).to_csr_matrix().shape == (4, 4)


def test_typed_networkx_keeps_all_edges(m):
    g = m.to_typed_networkx()
    assert isinstance(g, nx.MultiDiGraph)
    assert list(g.nodes) == [10, 20, 30, 50]
    assert g.number_of_edges() == 4

    attributes = [
        (d["layer"], d["relationtype"], d["weight"])
        for _src, _dst, d in g.edges(data=True)
        if _src == 30
    ]
    assert attributes == [("A", 1, 0.5), ("A", 2, 1.0), ("B", 3, 1.5)]
    assert g.out_degree(30) == 3
    assert g.out_degree(30, weight="weight") == 3.0


def test_typed_networkx_vertex_attributes(m):
    g = m.to_typed_networkx()
    assert {id: d["age"] for id, d in g.nodes(data=True)} == {
        10: 1,
        20: 2,
        30: 3,
        50: 5,
    }


def test_typed_networkx_uses_python_types(m):
    g = m.to_typed_networkx()
    assert {type(node) for node in g.nodes} == {int}
    _src, _dst, attributes = next(iter(g.edges(data=True)))
    assert type(attributes["relationtype"]) is int
    assert type(attributes["layer"]) is str


def test_typed_networkx_ignores_unknown_vertices(edges):
    vertices = ibis.memtable({"id": [10, 30]})
    g = Multiplex(edges, vertices).to_typed_networkx()
    assert set(g.nodes) == {10, 30}
    assert g.number_of_edges() == 3


def test_typed_networkx_without_vertices(edges):
    g = Multiplex(edges).to_typed_networkx()
    assert list(g.nodes) == [10, 20, 30, 40]
    assert g.number_of_edges() == 5


def test_typed_networkx_series(edges, vertices, tmp_path):
    ms = MultiplexSeries(edges, vertices)
    ms.save(tmp_path)

    graphs = {period: g for g, period in ms.to_typed_networkx()}
    assert set(graphs[2020].nodes) == {10, 20, 30, 50}
    assert set(graphs[2021].nodes) == {20, 40}
    assert graphs[2021].number_of_edges() == 1

    ((_g, period),) = ms.to_typed_networkx(periods=[2021])
    assert period == 2021


def test_typed_and_untyped_graph_describe_the_same_links(m):
    ids = dict(m.vertex_index().to_pandas()[["idx", "id"]].itertuples(index=False))
    untyped = nx.relabel_nodes(m.to_networkx(), ids)
    typed = m.to_typed_networkx()
    assert set(untyped.nodes) == set(typed.nodes)
    assert set(untyped.edges()) == set(typed.edges())


def test_src_and_dst_with_different_types(edges):
    E = edges.cast({"src": "int32"})
    assert index_of(Multiplex(E)) == {10: 0, 20: 1, 30: 2, 40: 3}

    ms = MultiplexSeries(E)
    assert [M.shape for M, _period in ms.to_csr_matrices()] == [(4, 4), (4, 4)]
    ms.update_vertices()
    assert ms.vertices.count().execute() == 5
