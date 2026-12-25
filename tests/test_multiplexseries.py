import ibis
from muxpack import MultiplexSeries


# def test_multiplexseries():
#     ddb = ibis.duckdb.connect()
#     edges = ddb.read_parquet("data/*/edges/**/*.parquet")
#     mp = MultiplexSeries(edges=edges)
#     assert mp.edges is not None


def test_layers_and_periods():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)
    assert len(m.layers()) == 2
    for layer in m.layers():
        assert layer in ["A", "B"]

    assert len(m.periods()) == 2
    for y in m.periods():
        assert y in [2020, 2021]


def test_get_multiplex():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)
    m.update_vertices()
    mp_2020 = m.get_multiplex(2020)
    assert mp_2020.period == 2020


def test_update_relationtypes():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)
    m.update_relationtypes()
    rt = m.relationtypes.to_pandas()
    assert len(rt) == 2
    assert set(rt["label"]) == {"A_1", "B_2"}
    assert set(rt["relationtype"]) == {1, 2}
    assert set(rt["layer"]) == {"A", "B"}


def test_filter_period():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)
    m.add_filter(periods=[2020])
    assert m.periods() == [2020]
    assert m.edges.count().execute() == 2


def test_filter_periods():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)
    m.add_filter(periods=[2020, 2021])
    assert m.periods() == [2020, 2021]
    assert m.edges.count().execute() == 4


def test_filter_labels():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})

    m = MultiplexSeries(edges, vertices)
    layers = {"A": [1]}
    m.add_filter(layers=layers)
    assert m.layers() == ["A"]

    m = MultiplexSeries(edges, vertices)
    layers = {"B": [2]}
    m.add_filter(layers=layers)
    assert m.layers() == ["B"]

    m = MultiplexSeries(edges, vertices)
    layers = {"A": None}
    m.add_filter(layers=layers)
    assert m.layers() == ["A"]


def test_get_csr():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)
    matrices = list(m.to_csr_matrices())
    assert len(matrices) == 2


def test_multiplexes_returns_all_period_objects():
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 4, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 4], "period": [2020, 2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)

    all_multiplexes = m.multiplexes()
    assert len(all_multiplexes) == 2
    periods = [period for period, _ in all_multiplexes]
    assert periods == [2020, 2021]


def test_collapse_removes_period_column_and_deduplicates():
    edges = ibis.memtable(
        {
            "src": [1, 1, 2],
            "dst": [2, 2, 3],
            "period": [2020, 2021, 2021],
            "layer": ["A", "A", "B"],
            "relationtype": [1, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3], "period": [2020, 2021, 2021]})
    m = MultiplexSeries(edges, vertices)

    collapsed = m.collapse()
    assert "period" not in collapsed.edges.columns
    assert collapsed.edges.count().execute() == 2


def test_collapse_sums_weights():
    edges = ibis.memtable(
        {
            "src": [1, 1, 2],
            "dst": [2, 2, 1],
            "period": [2020, 2021, 2021],
            "layer": ["A", "A", "A"],
            "relationtype": [1, 1, 1],
            "weight": [0.5, 1.0, 2.0],
        }
    )
    m = MultiplexSeries(edges).collapse()
    assert m.edges.order_by("src").weight.to_list() == [1.5, 2.0]
    assert m.to_csr_matrix(use_weight=True).toarray().tolist() == [[0, 1.5], [2, 0]]
