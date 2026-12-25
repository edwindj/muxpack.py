"""The files on disk follow the MuxPack specification.

See https://codeberg.org/CBS-Networktools/MuxPack-Network-Data-Format
"""

import csv
from collections.abc import Iterator
from pathlib import Path

import ibis
import pyarrow.parquet as pq
import pytest
from ibis import _

import muxpack
from muxpack import Multiplex, MultiplexSeries


@pytest.fixture()
def ms() -> Iterator[MultiplexSeries]:
    edges = ibis.memtable(
        {
            "src": [3, 1, 2, 1],
            "dst": [1, 2, 1, 3],
            "period": [2020, 2020, 2021, 2020],
            "layer": ["A", "A", "1", "A"],
            "relationtype": [2, 1, 1, 1],
        }
    )
    yield MultiplexSeries(edges)


def labels(x: Multiplex | MultiplexSeries) -> dict[tuple[str, int], str]:
    df = x.relationtypes.to_pandas()
    return dict(zip(zip(df.layer, df.relationtype, strict=True), df.label, strict=True))


def test_layout(ms, tmp_path):
    ms.save(tmp_path)
    files = {str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*") if p.is_file()}
    assert files == {
        "2020/edges/A/0.parquet",
        "2020/relationtype.csv",
        "2020/vertices.parquet",
        "2021/edges/1/0.parquet",
        "2021/relationtype.csv",
        "2021/vertices.parquet",
    }
    assert pq.read_table(tmp_path / "2020/edges/A/0.parquet")["src"].to_pylist() == [
        1,
        1,
        3,
    ]


def test_relationtype_csv_content(ms, tmp_path):
    ms.save(tmp_path)
    with open(tmp_path / "2020/relationtype.csv", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    assert rows == [
        ["layer", "relationtype", "label"],
        ["1", "1", "1_1"],
        ["A", "1", "A_1"],
        ["A", "2", "A_2"],
    ]


def test_relationtypes_are_kept(ms, tmp_path):
    ms.relationtypes = ibis.memtable(
        {
            "layer": ["A", "A"],
            "relationtype": [1, 9],
            "label": ["mother, or père", "unused"],
            "description": ["first", None],
        }
    )
    expected = {
        ("A", 1): "mother, or père",
        ("A", 9): "unused",
        # not described, so these get a default label
        ("A", 2): "A_2",
        ("1", 1): "1_1",
    }
    ms.save(tmp_path / "series")
    assert labels(ms) == expected
    saved = muxpack.read_multiplexseries(tmp_path / "series")
    assert labels(saved) == expected
    assert "description" in saved.relationtypes.columns

    m = saved.get_multiplex(2020)
    assert labels(m) == expected
    m.save(tmp_path / "multiplex")
    assert labels(m) == expected
    assert labels(saved.collapse()) == expected


def test_relationtypes_with_different_columns(ms, tmp_path):
    ms.save(tmp_path)
    (tmp_path / "2021/relationtype.csv").write_text(
        '"layer","relationtype","label","description"\n"B",5,"B_5","text"\n'
    )
    saved = muxpack.read_multiplexseries(tmp_path)
    assert labels(saved)[("B", 5)] == "B_5"
    assert len(labels(saved)) == 4


@pytest.mark.parametrize("name", ["relationtypes.csv", "relationtypes.parquet"])
def test_read_old_relationtypes(ms, tmp_path, name):
    ms.save(tmp_path)
    for file in tmp_path.glob("*/relationtype.csv"):
        file.unlink()
    assert muxpack.read_multiplexseries(tmp_path).relationtypes is None

    old = ibis.memtable({"relationtype": [1], "layer": ["A"], "label": ["old"]})
    if name.endswith("csv"):
        old.to_csv(tmp_path / name)
    else:
        old.to_parquet(tmp_path / name)
    saved = muxpack.read_multiplexseries(tmp_path)
    assert labels(saved) == {("A", 1): "old"}

    saved.save(tmp_path, overwrite=True)
    assert labels(saved)[("A", 1)] == "old"
    assert not (tmp_path / name).exists()


def test_invalid_relationtypes(ms, tmp_path):
    ms.relationtypes = ibis.memtable({"layer": ["A"], "label": ["x"]})
    with pytest.raises(ValueError, match="relationtype"):
        ms.save(tmp_path)

    ms.relationtypes = ibis.memtable(
        {"layer": ["A", "A"], "relationtype": [1, 1], "label": ["x", "y"]}
    )
    with pytest.raises(ValueError, match="twice"):
        ms.save(tmp_path)
    assert list(Path(tmp_path).iterdir()) == []


def test_relationtypes_without_label(ms, tmp_path):
    ms.relationtypes = ibis.memtable({"layer": ["A"], "relationtype": [1]})
    ms.save(tmp_path)
    assert labels(ms)[("A", 1)] == "A_1"


# types


@pytest.mark.parametrize("weight", [1, 1.5])
def test_types_on_disk(ms, tmp_path, weight):
    assert ms.edges.schema()["src"].is_int64()
    ms.edges = ms.edges.mutate(weight=weight, extra=ibis.literal(5, "int64"))
    ms.save(tmp_path / "series")
    ms.get_multiplex(2020).save(tmp_path / "multiplex")

    for dir in [tmp_path / "series/2020", tmp_path / "multiplex"]:
        schema = pq.read_schema(dir / "edges/A/0.parquet")
        types = dict(zip(schema.names, map(str, schema.types), strict=True))
        for column in ["src", "dst", "period", "relationtype"]:
            assert types[column] == "int32"
        assert types["weight"] == "double"
        # columns that are not in the specification are left alone
        assert types["extra"] == "int64"

        schema = pq.read_schema(dir / "vertices.parquet")
        assert {str(t) for t in schema.types} == {"int32"}


@pytest.mark.parametrize("value", [2**31, -(2**31) - 1])
@pytest.mark.parametrize("column", ["src", "dst", "relationtype"])
def test_too_large_numbers(ms, tmp_path, column, value):
    ms.save(tmp_path)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}

    large = MultiplexSeries(
        ms.edges.mutate(
            **{column: ibis.ifelse(_.src == 3, value, _[column].cast("int64"))}
        )
    )
    with pytest.raises(ValueError, match=f"'{column}' contains {value}"):
        large.save(tmp_path, overwrite=True)
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == before


def test_largest_numbers(tmp_path):
    ids = [2**31 - 1, -(2**31)]
    edges = ibis.memtable(
        {"src": ids, "dst": ids[::-1], "layer": ["A", "A"], "relationtype": [1, 1]}
    )
    m = Multiplex(edges)
    m.save(tmp_path)
    assert sorted(m.edges.src.to_list()) == sorted(ids)


def test_too_large_vertex_id(ms, tmp_path):
    vertices = ibis.memtable({"id": [1, 3_000_000_000], "period": [2020, 2020]})
    with pytest.raises(ValueError, match="'id' contains 3000000000"):
        MultiplexSeries(ms.edges, vertices).save(tmp_path)


# reading one multiplex


def test_read_multiplex(ms, tmp_path):
    ms.save(tmp_path)
    m = muxpack.read_multiplex(tmp_path / "2020")
    assert m.period == 2020
    assert m.layers() == ["A"]
    assert m.to_csr_matrix().shape == (3, 3)
    assert labels(m)[("A", 2)] == "A_2"
    # the files are the same as those of a multiplex that is saved separately
    m.save(tmp_path / "other")
    assert muxpack.read_multiplex(tmp_path / "other").period == 2020


def test_read_collapsed_multiplex(ms, tmp_path):
    ms.collapse_to(tmp_path)
    m = muxpack.read_multiplex(tmp_path)
    assert m.period is None
    assert m.edges.count().execute() == 4
    assert m.vertices.count().execute() == 3


def test_read_multiplex_without_optional_files(ms, tmp_path):
    ms.get_multiplex(2020).save(tmp_path)
    (tmp_path / "vertices.parquet").unlink()
    (tmp_path / "relationtype.csv").unlink()
    m = muxpack.read_multiplex(tmp_path)
    assert m.vertices is None
    assert m.relationtypes is None
    assert m.to_csr_matrix().shape == (3, 3)


def test_read_with_the_wrong_function(ms, tmp_path):
    ms.save(tmp_path / "series")
    with pytest.raises(FileNotFoundError, match="read_multiplexseries"):
        muxpack.read_multiplex(tmp_path / "series")
    with pytest.raises(FileNotFoundError, match="Use read_multiplex for"):
        muxpack.read_multiplexseries(tmp_path / "series/2020")
    for read in [muxpack.read_multiplex, muxpack.read_multiplexseries]:
        with pytest.raises(FileNotFoundError, match="does not exist"):
            read(tmp_path / "nope")
