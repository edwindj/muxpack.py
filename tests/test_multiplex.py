import ibis
import networkx as nx
import pytest
import tempfile
import os
import muxpack
from muxpack import Multiplex


def test_layers():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable(
        {
            "id": [1, 2, 3, 4],
        }
    )
    m = Multiplex(edges, vertices, period=2020)
    assert len(m.layers()) == 2
    for layer in m.layers():
        assert layer in ["A", "B"]
    assert m.period == 2020


def test_outdegree():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable(
        {
            "id": [1, 2, 3, 4],
        }
    )
    m = Multiplex(edges, vertices)
    outdegree = m.outdegree()
    assert outdegree["id"].to_list() == [1, 2, 3, 4]
    assert outdegree["outdegree"].to_list() == [2, 2, 0, 0]


def test_outdegree_by_layer():
    edges = ibis.memtable(
        {
            "src": [1, 1, 2],
            "dst": [2, 2, 1],
            "layer": ["B", "B", "A"],
            "relationtype": [1, 2, 1],
        }
    )
    m = Multiplex(edges, ibis.memtable({"id": [2, 1]}))
    assert m.layers() == ["A", "B"]

    outdegree = m.outdegree(by_layer=True).to_pandas()
    assert outdegree.columns.tolist() == ["id", "layer", "outdegree"]
    assert outdegree.values.tolist() == [
        [1, "A", 0],
        [1, "B", 2],
        [2, "A", 1],
        [2, "B", 0],
    ]

    # without vertices table, vertices without outgoing edges are included as well
    m = Multiplex(edges.filter(edges.src == 1))
    assert m.outdegree().to_pandas().values.tolist() == [[1, 2], [2, 0]]


def test_save_with_period():
    edges = ibis.memtable(
        {
            "src": [1, 2],
            "dst": [2, 3],
            "period": [2020, 2020],
            "layer": ["A", "B"],
            "relationtype": [1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3], "period": [2020, 2020, 2020]})
    m = Multiplex(edges, vertices, period=2020)

    with tempfile.TemporaryDirectory() as tmpdir:
        m.save(tmpdir)
        assert os.path.exists(f"{tmpdir}/vertices.parquet")
        assert os.path.exists(f"{tmpdir}/edges")
        assert m.edges.count().execute() == 2
        assert m.vertices.count().execute() == 3


def test_cli_main_version_flag():
    with pytest.raises(SystemExit) as exc:
        muxpack.main(["--version"])
    assert exc.value.code == 0


def test_update_vertices_from_edges():
    edges = ibis.memtable(
        {
            "src": [1, 1, 3],
            "dst": [2, 3, 4],
            "layer": ["A", "A", "B"],
            "relationtype": [1, 1, 2],
        }
    )
    m = Multiplex(edges=edges, vertices=None)
    m.update_vertices()

    ids = sorted(m.vertices.id.to_list())
    assert ids == [1, 2, 3, 4]


def test_to_networkx_merges_edges_into_digraph():
    edges = ibis.memtable(
        {
            "src": [1, 1, 2],
            "dst": [2, 2, 3],
            "layer": ["A", "B", "B"],
            "relationtype": [1, 2, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3]})
    m = Multiplex(edges=edges, vertices=vertices)

    g = m.to_networkx()
    assert type(g) is nx.DiGraph
    assert g.number_of_nodes() == 3
    assert g.number_of_edges() == 2
