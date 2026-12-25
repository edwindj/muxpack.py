"""Saving to a directory that already contains a network."""

from collections.abc import Iterator
from copy import copy
from pathlib import Path

import ibis
import pytest

import muxpack
from muxpack import Bipartite, Multiplex, MultiplexSeries


@pytest.fixture()
def ms() -> Iterator[MultiplexSeries]:
    edges = ibis.memtable(
        {
            "src": [1, 2, 2, 1],
            "dst": [2, 3, 1, 2],
            "period": [2020, 2020, 2021, 2021],
            "layer": ["A", "B", "A", "B"],
            "relationtype": [1, 2, 1, 2],
        }
    )
    vertices = ibis.memtable({"id": [1, 2, 3, 1, 2], "period": [2020] * 3 + [2021] * 2})
    m = MultiplexSeries(edges, vertices)
    m.update_relationtypes()
    yield m


def content(dir: Path) -> dict[str, bytes]:
    return {
        str(path.relative_to(dir)): path.read_bytes()
        for path in dir.rglob("*")
        if path.is_file()
    }


def test_save_refuses_existing_network(ms, tmp_path):
    ms.save(tmp_path)
    before = content(tmp_path)

    with pytest.raises(FileExistsError, match="overwrite=True"):
        ms.save(tmp_path)
    with pytest.raises(FileExistsError):
        ms.collapse_to(tmp_path)
    with pytest.raises(FileExistsError):
        ms.get_multiplex(2020).save(tmp_path / "2020")
    assert content(tmp_path) == before


def test_overwrite_removes_old_periods_and_layers(ms, tmp_path):
    ms.save(tmp_path)

    m = copy(ms)
    m.relationtypes = None
    m.add_filter(periods=[2021], layers={"A": None})
    m.save(tmp_path, overwrite=True)

    saved = muxpack.read_multiplexseries(tmp_path)
    assert saved.periods() == [2021]
    assert saved.layers() == ["A"]
    assert saved.relationtypes.to_pandas().label.tolist() == ["A_1"]
    assert sorted(path.name for path in tmp_path.iterdir()) == ["2021"]


def test_overwrite_source_directory(ms, tmp_path):
    ms.save(tmp_path)
    m = muxpack.read_multiplexseries(tmp_path)
    m.add_filter(periods=[2020])
    m.save(tmp_path, overwrite=True)

    assert m.edges.count().execute() == 2
    assert m.vertices.count().execute() == 3
    assert m.relationtypes.count().execute() == 2
    assert [M.nnz for M, _period in m.to_csr_matrices()] == [2]


def test_overwrite_replaces_legacy_relationtypes(ms, tmp_path):
    ms.save(tmp_path)
    ms.relationtypes.to_csv(tmp_path / "relationtypes.csv")
    for file in tmp_path.glob("*/relationtype.csv"):
        file.unlink()

    m = muxpack.read_multiplexseries(tmp_path)
    m.save(tmp_path, overwrite=True)
    assert not (tmp_path / "relationtypes.csv").exists()
    assert m.relationtypes.count().execute() == 2


def test_overwrite_keeps_other_files(ms, tmp_path):
    ms.save(tmp_path)
    other = ["notes.txt", "2020/notes.txt", "other/edges/data.txt"]
    for name in other:
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text("keep")

    m = ms.get_multiplex(2021)
    m.save(tmp_path, overwrite=True)
    for name in other:
        assert (tmp_path / name).read_text() == "keep"
    assert not (tmp_path / "2020/edges").exists()
    assert not (tmp_path / "2021").exists()


def test_save_next_to_other_files(ms, tmp_path):
    (tmp_path / "notes.txt").write_text("keep")
    ms.save(tmp_path)
    assert (tmp_path / "notes.txt").read_text() == "keep"


@pytest.mark.parametrize("overwrite", [False, True])
def test_save_without_edges(ms, tmp_path, overwrite):
    dir = tmp_path / "network"
    if overwrite:
        ms.save(dir)
    dir.mkdir(exist_ok=True)
    before = content(dir)

    m = copy(ms)
    m.add_filter(periods=[1999])
    with pytest.raises(ValueError, match="without edges"):
        m.save(dir, overwrite=overwrite)
    with pytest.raises(ValueError, match="without edges"):
        Multiplex(m.edges, m.vertices).save(dir, overwrite=overwrite)
    assert content(dir) == before


def test_failed_write_keeps_existing_network(ms, tmp_path, monkeypatch):
    ms.save(tmp_path)
    before = content(tmp_path)

    def fail(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(ibis.Table, "to_parquet_dir", fail)
    with pytest.raises(OSError, match="disk full"):
        ms.save(tmp_path, overwrite=True)
    assert content(tmp_path) == before


# 6 paths are moved away (3 per period), and then 6 new ones are moved in
@pytest.mark.parametrize("failing_move", range(1, 13))
def test_failed_move_restores_existing_network(ms, tmp_path, monkeypatch, failing_move):
    ms.save(tmp_path)
    before = content(tmp_path)
    m = muxpack.read_multiplexseries(tmp_path)
    m.edges = m.edges.mutate(relationtype=ibis.literal(9))

    rename = Path.rename
    calls = 0

    def fail_once(self, target):
        nonlocal calls
        calls += 1
        if calls == failing_move:
            raise PermissionError("file in use")
        return rename(self, target)

    monkeypatch.setattr(Path, "rename", fail_once)
    with pytest.raises(PermissionError, match="file in use"):
        m.save(tmp_path, overwrite=True)
    assert content(tmp_path) == before


def test_original_is_kept_if_it_cannot_be_restored(ms, tmp_path, monkeypatch):
    ms.save(tmp_path)
    before = content(tmp_path)

    rename = Path.rename
    calls = 0

    def fail_from_third(self, target):
        nonlocal calls
        calls += 1
        if calls >= 3:
            raise PermissionError("file in use")
        return rename(self, target)

    monkeypatch.setattr(Path, "rename", fail_from_third)
    with pytest.raises(PermissionError):
        ms.save(tmp_path, overwrite=True)

    (old,) = tmp_path.glob(".muxpack-*/old")
    in_place = {k: v for k, v in content(tmp_path).items() if k in before}
    assert {**content(old), **in_place} == before


def test_add_period_to_saved_series(ms, tmp_path):
    first = copy(ms)
    first.add_filter(periods=[2020])
    first.save(tmp_path)

    ms.get_multiplex(2021).save(tmp_path / "2021")
    saved = muxpack.read_multiplexseries(tmp_path)
    assert saved.periods() == [2020, 2021]
    assert saved.edges.count().execute() == 4


def test_bipartite_overwrite(tmp_path):
    edges = ibis.memtable({"a": [1, 2], "b": [10, 10], "relationtype": [1, 1]})
    Bipartite(edges, "a", "b").save(tmp_path)

    with pytest.raises(FileExistsError):
        Bipartite(edges, "a", "b").save(tmp_path)

    bp = muxpack.io.read_bipartite(tmp_path)
    bp.edges = bp.edges.filter(bp.edges.a == 1)
    bp.save(tmp_path, overwrite=True)
    assert muxpack.io.read_bipartite(tmp_path).edges.count().execute() == 1
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "edges.parquet",
        "metadata.json",
    ]
