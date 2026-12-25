import ibis
from muxpack import Bipartite
import pandas as pd
import pytest


def make_table():
    return ibis.memtable(
        {
            "a": [1, 2, 2, 3],
            "b": ["x", "x", "z", "z"],
            "relationtype": ["r", "r", "r2", "r2"],
        },
    )


def test_bipartite():
    edges = make_table()
    bp = Bipartite(edges, role_src="a", role_dst="b")

    assert bp.role_dst == "b"
    assert bp.role_src == "a"
    assert bp.relationtype == "relationtype"


def test_project_to_src():
    edges = make_table()
    bp = Bipartite(edges, role_src="a", role_dst="b")
    E = bp.project_to_src()

    d = E.to_pandas()

    d_exp = pd.DataFrame(
        {
            "src": [1, 2, 2, 3],
            "dst": [2, 3, 1, 2],
            "relationtype": ["r", "r2", "r", "r2"],
        }
    )
    pd.testing.assert_frame_equal(d, d_exp)


@pytest.mark.parametrize("argument", ["role_src", "role_dst", "relationtype"])
def test_bipartite_rejects_unknown_column(argument):
    columns = {"role_src": "a", "role_dst": "b", argument: "nope"}
    with pytest.raises(ValueError, match="'nope' not found"):
        Bipartite(make_table(), **columns)


def test_project_to_dst():
    bp = Bipartite(make_table(), role_src="a", role_dst="b")
    E = bp.project_to_dst().to_pandas()
    assert sorted(E[["src", "dst"]].values.tolist()) == [["x", "z"], ["z", "x"]]
