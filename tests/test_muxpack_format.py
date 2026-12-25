"""The files on disk follow the MuxPack specification.

See https://codeberg.org/CBS-Networktools/MuxPack-Network-Data-Format
"""

import csv
from collections.abc import Iterator
from pathlib import Path

import ibis
import pyarrow.parquet as pq
import pytest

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
