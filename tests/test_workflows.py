"""Workflows that combine reading, filtering, converting and saving."""

import json
from collections.abc import Iterator

import ibis
import pytest
from ibis import _

import muxpack
from muxpack import Multiplex, MultiplexSeries, check_edges


@pytest.fixture()
def edges() -> Iterator[ibis.Table]:
    yield ibis.memtable(
        {
            "src": [10, 10, 20, 20],
            "dst": [20, 20, 30, 10],
            "period": [2020, 2020, 2020, 2021],
            "layer": ["A", "B", "A", "C"],
            "relationtype": [1, 2, 1, 3],
        }
    )


@pytest.fixture()
def vertices() -> Iterator[ibis.Table]:
    yield ibis.memtable(
        {
            "id": [10, 20, 30, 10, 20],
            "period": [2020, 2020, 2020, 2021, 2021],
        }
    )


@pytest.fixture()
def weighted(edges) -> Iterator[ibis.Table]:
    yield ibis.memtable(edges.to_pandas().assign(weight=[1.5, 2.0, 3.0, 4.0]))


@pytest.fixture()
def json_series(edges, vertices, tmp_path) -> Iterator[str]:
    periods = []
    for period in [2020, 2021]:
        period_dir = tmp_path / f"{period}"
        (period_dir / "all").mkdir(parents=True)
        edges.filter(_.period == period).to_parquet(period_dir / "all/0.parquet")
        vertices.filter(_.period == period).to_parquet(period_dir / "vertices.parquet")
        (period_dir / "relationtype.csv").write_text(
            "layer,relationtype,label\nA,1,A_1\n"
        )
        content = {
            "type": "muxpack",
            "vertices": "vertices.parquet",
            "relationtype": "relationtype.csv",
            "layers": [{"path": "all"}],
        }
        (period_dir / "muxpack.json").write_text(json.dumps(content))
        periods.append({"period": period, "path": f"{period}"})
    path = tmp_path / "muxpackseries.json"
    path.write_text(json.dumps({"type": "muxpackseries", "periods": periods}))
    yield path


# reading and converting


def test_read_series_then_convert(edges, vertices, tmp_path):
    MultiplexSeries(edges, vertices).save(tmp_path)
    ms = muxpack.read_multiplexseries(tmp_path)

    matrices = {period: m for m, period in ms.to_csr_matrices()}
    assert matrices[2020].toarray().tolist() == [[0, 1, 0], [0, 0, 1], [0, 0, 0]]
    assert matrices[2021].toarray().tolist() == [[0, 0, 0], [1, 0, 0], [0, 0, 0]]

    assert [g.number_of_nodes() for g, _period in ms.to_networkx()] == [3, 3]
    assert ms.get_multiplex(2020).to_csr_matrix().nnz == 2


def test_convert_after_save(edges, vertices, tmp_path):
    ms = MultiplexSeries(edges, vertices)
    ms.save(tmp_path)
    assert [m.nnz for m, _period in ms.to_csr_matrices()] == [2, 1]


def test_read_series_without_vertices(edges, vertices, tmp_path):
    MultiplexSeries(edges, vertices).save(tmp_path)
    for file in tmp_path.glob("*/vertices.parquet"):
        file.unlink()

    ms = muxpack.read_multiplexseries(tmp_path)
    assert ms.vertices is None
    assert sorted(ms.vertex_ids.id.to_list()) == [10, 20, 30]


def test_read_series_missing_directory(tmp_path):
    with pytest.raises(FileNotFoundError, match="nope"):
        muxpack.read_multiplexseries(tmp_path / "nope")


def test_read_series_reports_damaged_vertices(edges, vertices, tmp_path):
    MultiplexSeries(edges, vertices).save(tmp_path)
    (tmp_path / "2020/vertices.parquet").write_text("damaged")
    with pytest.raises(Exception, match="(?i)parquet"):
        muxpack.read_multiplexseries(tmp_path)


def test_read_json_then_convert(json_series):
    m = muxpack.read_muxpack_json(json_series.parent / "2020/muxpack.json", 2020)
    assert m.period == 2020
    assert m.to_csr_matrix().shape == (3, 3)

    ms = muxpack.read_muxpackseries_json(json_series)
    assert ms.periods() == [2020, 2021]
    assert [m.nnz for m, _period in ms.to_csr_matrices()] == [2, 1]


def test_read_json_series_selects_periods(json_series):
    ms = muxpack.read_muxpackseries_json(json_series, periods=[2021])
    assert ms.periods() == [2021]

    with pytest.raises(ValueError, match="1999"):
        muxpack.read_muxpackseries_json(json_series, periods=[1999])


def test_read_json_without_layers(tmp_path):
    path = tmp_path / "muxpack.json"
    content = {"type": "muxpack", "vertices": "v", "relationtype": "r", "layers": None}
    path.write_text(json.dumps(content))
    with pytest.raises(ValueError, match="layers"):
        muxpack.read_muxpack_json(path)


# weights


def test_check_edges_types(edges):
    assert check_edges(edges.mutate(weight=1.5))
    assert check_edges(edges.mutate(weight=1))
    assert not check_edges(edges.mutate(weight=ibis.literal("a")))
    assert not check_edges(edges.mutate(src=_.src.cast("string")))
    assert not check_edges(edges.mutate(src=_.src.cast("float64")))


def test_weighted_matrix(weighted, vertices):
    E = weighted.filter(_.period == 2020)
    m = Multiplex(E, vertices.filter(_.period == 2020))
    expected = [[0, 3.5, 0], [0, 0, 3], [0, 0, 0]]

    assert m.to_csr_matrix(use_weight=True).toarray().tolist() == expected
    assert m.to_csr_matrix(use_weight="weight").toarray().tolist() == expected
    doubled = [[2 * x for x in row] for row in expected]
    assert m.to_csr_matrix(use_weight=E.weight * 2).toarray().tolist() == doubled
    assert m.to_csr_matrix(use_weight=_.weight * 2).toarray().tolist() == doubled

    unweighted = m.to_csr_matrix()
    assert unweighted.dtype == bool
    assert unweighted.nnz == 2


def test_weighted_matrix_other_column(weighted, vertices):
    E = weighted.filter(_.period == 2020).mutate(hours=_.weight * 10)
    m = Multiplex(E, vertices.filter(_.period == 2020))
    assert m.to_csr_matrix(use_weight="hours").sum() == 65

    with pytest.raises(ValueError, match="nope"):
        m.to_csr_matrix(use_weight="nope")


def test_weighted_matrix_decimal(weighted, vertices):
    E = weighted.mutate(weight=_.weight.cast("decimal(10, 2)"))
    m = Multiplex(E, vertices.filter(_.period == 2020))
    assert m.to_csr_matrix(use_weight=True).sum() == 10.5


def test_weighted_matrices_per_layer_and_period(weighted, vertices):
    E = weighted.filter(_.period == 2020)
    m = Multiplex(E, vertices.filter(_.period == 2020))
    matrices = m.to_csr_matrices(use_weight=E.weight * 2)
    assert {layer: M.sum() for layer, M in matrices.items()} == {"A": 9, "B": 4}

    ms = MultiplexSeries(weighted, vertices)
    matrices = ms.to_csr_matrices(use_weight=True)
    assert [(M.sum(), period) for M, period in matrices] == [(6.5, 2020), (4, 2021)]


# filters


def test_filter_several_layers(edges, vertices):
    ms = MultiplexSeries(edges, vertices)
    ms.add_filter(layers={"A": None, "C": [3]})
    assert ms.layers() == ["A", "C"]
    assert ms.edges.count().execute() == 3


def test_filter_empty_relationtypes_keeps_layer(edges, vertices):
    ms = MultiplexSeries(edges, vertices)
    ms.add_filter(layers={"A": []})
    assert ms.edges.count().execute() == 2


# missing vertices


def test_multiplex_without_vertices(edges):
    m = Multiplex(edges)
    assert m.to_csr_matrix().toarray().tolist() == [[0, 1, 0], [1, 0, 1], [0, 0, 0]]
    assert m.to_csr_matrices()["B"].shape == (3, 3)
    assert m.to_networkx().number_of_nodes() == 3


def test_series_without_vertices(edges, tmp_path):
    ms = MultiplexSeries(edges)
    assert "Vertices: 3" in str(ms)
    assert [m.shape for m, _period in ms.to_csr_matrices()] == [(3, 3), (3, 3)]

    ms.update_vertices()
    assert sorted(ms.vertex_ids.id.to_list()) == [10, 20, 30]

    ms = MultiplexSeries(edges)
    ms.save(tmp_path)
    assert "Vertices: 3" in str(ms)


# saving with a period


def test_save_adds_missing_period_column(edges, vertices, tmp_path):
    m = Multiplex(edges.drop("period"), vertices.select("id").distinct(), period=2020)
    m.save(tmp_path)
    assert m.edges.count().execute() == 4
    assert m.edges.period.to_pandas().unique().tolist() == [2020]
    assert m.vertices.period.to_pandas().unique().tolist() == [2020]


def test_save_collapsed_with_period(edges, vertices, tmp_path):
    m = MultiplexSeries(edges, vertices).collapse(period=2020)
    m.save(tmp_path)
    assert m.edges.count().execute() == 4
