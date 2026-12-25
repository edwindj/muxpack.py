# Improvement plan for muxpack

Written on 2026-12-25 for the maintainers, based on commit `baded47`.
Ideas that are not planned yet are in [TODO.md](TODO.md).

**Status (2026-12-25):** phases 1 and 2 are done, except for the open points in 1.4. The
descriptions below show the situation before those fixes. Phases
3 and 4 are done. The rest of phase 5 is open.

## Summary

The structure is sound: small modules, lazy tables, plain functions behind thin
classes. The main problems are that the package cannot be installed from source and
that several central workflows fail:

1. **Installing from source fails** on every Python version, including 3.13.
2. **Data loaded with `read_multiplexseries` cannot be converted** to a matrix or graph.
3. **Edges with a `weight` column are rejected** with a crash.
4. **Filtering on two or more layers crashes**, including the example in the docs.
5. **Matrix rows cannot be traced back to vertices**, and their order can differ per run.

The existing tests miss 2-5 because they build small in-memory tables without weights
and filter on one layer at a time.

| Phase | Goal | Release |
| --- | --- | --- |
| 1 | Installs and passes CI | 1.0.1 |
| 2 | Main workflows work | 1.0.1 |
| 3 | Correct and predictable results | 1.1.0 |
| 4 | Every method documented | 1.1.0 |
| 5 | Tests, CI and cleanup | alongside 1-4 |

Items marked **[tried]** were prototyped in a scratch copy: the reproduction then
succeeded and all 34 existing tests passed.

## Decisions

Made on 2026-12-25:

1. **The example data is synthetic.** `populationnetwork`, which is part of the 1.0.0
   release, comes from a generator, and its `rinpersoon` identifiers are made up. The
   release can stay on PyPI. This is documented in the README and `docs/usage.rst`.
2. **`to_networkx` keeps its current meaning**: a projection of the typed multigraph to an
   untyped graph. A graph that keeps layers and relationtypes becomes a separate
   function (see 3.2).
3. **`save` refuses to replace an existing network** unless `overwrite=True` is given
   (see 3.3).

4. **Example data lives in `example/data`** and is not part of the wheel (see 1.2).

5. **There is an example notebook**, see phase 4.
6. **The license is MIT.**
7. **The documentation is on two sites**, both updated on every push to `main`:
   <https://muxpack.readthedocs.io> builds from Codeberg and is the link in the package
   metadata, <https://edwindj.github.io/muxpack.py> is published by the GitHub workflow.
   The workflow no longer uses a `gh-pages` branch, because the Codeberg mirror overwrote
   it. This needs "GitHub Actions" as source in the Pages settings on GitHub.

## Phase 1: installation and packaging

### 1.1 Installation fails, reported for Python 3.13 [tried]

The cause is this block in `pyproject.toml`, not Python 3.13 itself:

```toml
[tool.uv.build-backend]
data = {
data = "data"
}
```

It causes two separate failures:

| Install route | Result | Reason |
| --- | --- | --- |
| `uv sync` in a clean clone (3.11, 3.13, 3.14) | fails: `No such file or directory` | `data/` is git-ignored, so it is absent |
| `pip install .` (3.11, 3.13), even with `data/` | fails: `TOMLDecodeError` at line 52 | an inline table over several lines is not valid TOML 1.0 |
| `pytest` with this file (3.11) | fails before running tests | same TOML error |
| `pip install muxpack` from PyPI (3.13) | installs, but saving fails | it installs DuckDB 2, which ibis 12.0.0 does not fully support; 1.0.1 requires `duckdb<2` |

It works on a maintainer's machine because `data/` exists there and uv accepts the
newer TOML syntax. CI starts from a clean clone, so its install step should fail too.
All dependencies have Python 3.13 wheels for Linux, macOS and Windows.

The block also has a side effect: installing the wheel puts `populationnetwork/` and
`populationnetwork_json/` directly in the root of the user's environment.

**Fix:** remove the whole block. With it removed, `uv sync` works on 3.11, 3.13 and
3.14, and `pip install .` works on 3.13. Rewriting it on one line is not enough: that
solves only the TOML error.

**Done when:** a clean clone installs with both `uv sync --locked` and `pip install .`
on Python 3.11 to 3.14, and the wheel contains only `muxpack/` and its metadata.

### 1.2 Example data

- Commit the synthetic example set in `example/data`, with a `README.md` that says it is
  synthetic and how it was generated. `example/example.py` and `docs/usage.rst`
  already refer to that path, but it does not exist.
- Change `data` to `/data` in `.gitignore`; the current pattern also ignores `example/data`.

### 1.3 `muxpack --version` prints help instead [tried]

`parse_args` is commented out in `main()`, so all arguments are ignored and
`test_cli_main_version_flag` fails. Call `parser.parse_args(argv)` and delete the
commented-out options.

### 1.4 Package metadata

- (done) Add a `LICENSE` file and `license` field; there is currently neither.
- (done) `Documentation` points to the readthedocs.org homepage; link to the real docs.
- (done) `docs/conf.py` says release `0.1.0`; read it from the package metadata.
- (done) Declare `pyarrow` and `pandas`, which the code uses directly.
- (done) Remove "do not use for serious work" from the README: the package is usable.

## Phase 2: workflows that crash

### 2.1 Loaded data cannot be converted [tried for `io.py`]

```python
ms = mp.read_multiplexseries("data/populationnetwork")
list(ms.to_csr_matrices())   # IbisError: Multiple backends found
```

`edges` are read through a new DuckDB connection but `vertices` through the ibis default
connection, and these cannot be joined. This also breaks `to_networkx` and
`get_multiplex(...).to_csr_matrix()`.

**Fix:** use `con.read_parquet` for vertices in `read_multiplexseries` and in
`read_muxpack_json`. In the latter, read `relationtypes` through `con` as well.

### 2.2 A `weight` column crashes validation [tried]

`check_column_type` calls `ibis.dtype("numeric")`, which is not an ibis type, so any
table with weights raises `ParseError`. A wrong type for an integer column, such as a
text `src`, also raises `ParseError` instead of returning `False`.

**Fix:** handle `integer`, `string` and `numeric` with `is_integer()`, `is_string()` and
`is_numeric()`, and only pass other names to `ibis.dtype`.

### 2.3 Weighted matrices do not work

Hidden behind 2.2. With that bypassed, `Multiplex.to_csr_matrix` behaves as follows:

| `use_weight` | Result |
| --- | --- |
| `False`, table has weights | `TypeError`: `drop` has no `errors` argument |
| `True` or an ibis expression | silently returns an **unweighted** matrix |
| a column name | `TypeError`: tables do not support item assignment |

`idx_to_csr_matrix` accepts `use_weight` but ignores it.

**Fix:** resolve `use_weight` to a single `weight` column with `mutate`, pass it on to
`to_row_col_idx` and `idx_to_csr_matrix`, and use it as the matrix data. Weights of
parallel edges are summed. Add the same option to `to_csr_matrices` and to
`MultiplexSeries.to_csr_matrices`.

### 2.4 Filtering on several layers crashes [tried]

`add_filter(layers={"household": None, "school": None})` raises
`TypeError: The truth value of Deferred objects is not defined`.

**Fix:** `ibis.or_(*rt)` instead of `ibis.or_(rt)`, for any number of layers. Also make
an empty relationtype list match the docstring: `{"A": []}` now removes every edge,
while the docs say that an empty list means no filter.

### 2.5 Missing vertices crash later on

`vertices` is optional, but without it conversions fail with `NoneType` errors, and
`print(ms)` fails because `vertex_ids` was never set, even after `save()`.

**Fix:** derive vertices from the edges when a method needs them. Make `vertex_ids` a
property based on `vertices`, so that the two cannot get out of step. This also fixes
`update_vertices()`, which puts duplicates in `vertex_ids`, and makes `print(ms)`
report 5 vertices instead of 3 in a small example.

### 2.6 Saving a multiplex with a period but no `period` column crashes

`Multiplex(edges, vertices, period=2020).save(dir)` and
`ms.collapse(period=2020).save(dir)` raise `AttributeError`, though a `Multiplex` does
not require that column.

**Fix:** filter if the column exists; otherwise add it with the given value.

### 2.7 Reading errors are hidden or unclear

- `except Exception` around reading vertices hides every error, including damaged files.
  Check whether files exist, and let real errors through.
- A missing directory gives a DuckDB error; raise `FileNotFoundError` with the path.
- `read_multiplexseries` claims to accept a list of paths but does not. Correct the type
  to `Path | str`.
- A period filter without matches in `read_muxpackseries_json`, and `"layers": null` in
  `read_muxpack_json`, give an unclear DuckDB error. Raise a `ValueError`.

## Phase 3: correct and predictable results

### 3.1 Stable, traceable matrix indices (done)

Row numbers are assigned without an ordering. In a test with 300,000 vertices the same
input gave different matrices between calls. Users also have no way to find out which
vertex a row belongs to.

**Fix:** number vertices in order of `id`, and offer the mapping through a new
`vertex_index()` method on both classes (columns `id`, `idx`). Document that
`MultiplexSeries` uses the vertices of all periods, so its matrices share one index,
while `get_multiplex(p)` uses only those of period `p` (1,500 versus 1,234 in the
example data).

### 3.2 A second NetworkX conversion that keeps types (done)

`to_networkx` is a projection by design: it merges all layers and relationtypes into one
untyped graph, with at most one edge per direction between two vertices. Its output stays
the same, apart from the stable node order from 3.1. The docstring does not mention any
of this, so document:

- that layers, relationtypes and parallel edges are merged
- that nodes are matrix positions `0..n-1`, which `vertex_index()` maps to vertex ids

**Add** `to_typed_networkx()` to `Multiplex` and `MultiplexSeries`, for
users who need the full multigraph. It is built from the edges table: vertex ids as nodes,
one edge per row, with `layer`, `relationtype` and `weight` as edge attributes and extra
vertex columns as node attributes.

### 3.3 Saving leaves old data behind (done)

Saving a filtered series over an existing one keeps periods and layers that are no longer
in the data; they reappear on the next read. The docstring says existing files are
overwritten.

**Fix:** raise an error if the directory already contains a network, unless
`overwrite=True`. Then write to a temporary directory inside the target and swap it in.
That also protects a network that is being saved over its own source: this worked in a
test with 3 million edges, but an interrupted save could destroy the only copy.

### 3.4 Relationtypes get lost (done)

`read_multiplexseries` did not read the `relationtype.csv` of each period, and
`read_muxpack_json` discarded the relationtypes. The
[MuxPack specification](https://codeberg.org/CBS-Networktools/MuxPack-Network-Data-Format)
requires that file in every period, and `edges/<layer>/<number>.parquet` as file names.
Muxpack.py now writes both, and still reads the older `relationtypes.parquet` and
`relationtypes.csv` in the root.

`save` also converts ids, periods and relationtypes to 32-bit integers, and weights to
floating point numbers. It gives an error for numbers that do not fit.

### 3.5 Smaller inconsistencies (done)

- `collapse()` drops `weight`. Keep it, summed over periods, or document the loss.
- `outdegree()` documents `out_degree` but returns `outdegree`, and omits vertices without
  outgoing edges. Correct the docs, and include vertices with degree 0.
- `Multiplex.layers()` is unsorted, unlike `MultiplexSeries.layers()`. Sort both.
- `Bipartite` does not check that its columns exist, and its projections return one row
  per shared neighbour. Validate the columns and document the duplicates.
- `add_filter` leaves `vertices` unchanged. Document this.
- `multiplexes()` gives `(period, object)`, while `to_csr_matrices()` and `to_networkx()`
  give `(object, period)`. Document it now; align it in 2.0.

## Phase 4: document every method (done)

The examples in the docstrings, `docs/concepts.rst`, `docs/usage.rst` and `docs/index.rst` are
run by `tests/test_documentation.py`. It also checks that every parameter is documented. The
example network is defined in `docs/concepts.rst`.

### Standard

A user should be able to use a method without reading its source. Each docstring gets:

1. One plain sentence that says what the user gets.
2. When to use it, and which related method to use instead.
3. `Args` with meaning, accepted values, default, and what `None` does.
4. `Returns` or `Yields` with exact column names and types, or matrix shape and index.
5. `Raises`, if applicable.
6. Behaviour worth knowing: lazy or computed now, changes the object, memory use.
7. A short `Example` for every public class, method and function.

Follow the format in `.claude/skills/muxpack-style/SKILL.md`. Use one shared example
network throughout. Explain the terms once, in a new `docs/concepts.rst`: vertex, edge,
layer, relationtype, period, multiplex, series, and the directory layout.

The tables give the core message for each method, describing behaviour after phases 1-3.

### Package and command line

| Item | What the user should learn |
| --- | --- |
| `muxpack` | Which class to start with, with a five-line example |
| `main` | Command-line entry point; shows help and version |

### `MultiplexSeries`

| Method | What the user should learn |
| --- | --- |
| class | Networks over several periods, kept on disk until needed |
| `__init__` | Which columns each table needs; prefer `read_multiplexseries` for saved data |
| `periods` | Lists the periods in the edges, sorted; reflects active filters |
| `layers` | Lists the layers in the edges, sorted; reflects active filters |
| `add_filter` | Keeps only matching edges. Conditions combine with *and*, layers with *or*; it changes the object, so copy first to keep the original |
| `get_multiplex` | Gives the network of one period, and what happens if the period is absent |
| `multiplexes` | Gives all periods as `(period, Multiplex)`, for use in a loop |
| `collapse` | Merges all periods into one network, counting repeated edges once |
| `collapse_to` | Does the same and writes the result to disk |
| `to_csr_matrices` | Yields one adjacency matrix per period; all share the same vertex index |
| `to_networkx` | Yields one untyped graph per period, with layers and relationtypes merged; needs memory, so filter first |
| `to_typed_networkx` | Yields one multigraph per period that keeps layer and relationtype on each edge |
| `vertex_index` | Shows which matrix row belongs to which vertex |
| `update_vertices` | Rebuilds the vertices from the edges; isolated vertices and extra columns are lost |
| `update_relationtypes` | Builds a table of relationtypes with labels such as `family_306` |
| `save` | Writes the series, applies pending filters, and then continues from the saved files |
| `__str__` | `print(ms)` shows counts, periods and layers; it runs queries |
| `__copy__` | `copy(ms)` allows filtering without affecting the original; data is not duplicated |

### `Multiplex`

| Method | What the user should learn |
| --- | --- |
| class | A network with several layers in one period |
| `__init__` | Required columns, and what `period` is used for |
| `layers` | Lists the layers, sorted |
| `outdegree` | Counts outgoing edges per vertex, in total or per layer; parallel edges count separately |
| `to_csr_matrix` | One adjacency matrix with all layers merged; how weights work |
| `to_csr_matrices` | One matrix per layer, as a dictionary; all are held in memory |
| `to_networkx` | An untyped graph: layers and relationtypes merged, nodes are matrix positions |
| `to_typed_networkx` | A multigraph with vertex ids as nodes, and layer and relationtype on each edge |
| `vertex_index` | Shows which matrix row belongs to which vertex |
| `update_vertices` | Rebuilds the vertices from the edges |
| `save` | Writes this one network; how the layout differs from that of a series |

### `Bipartite`

| Method | What the user should learn |
| --- | --- |
| class | A network between two kinds of things, such as persons and schools |
| `__init__` | How to name the columns for both sides, with an example |
| `project_to_src` | Links sources that share a destination, such as persons at the same school. The result can be very large |
| `project_to_dst` | Links destinations that share a source, such as schools with the same person |
| `save` | Writes the edges and the column names |

### Functions

| Function | What the user should learn |
| --- | --- |
| `read_multiplex` | Opens one saved network; how it differs from `read_multiplexseries` |
| `read_multiplexseries` | Opens a saved series without loading it; expected directory layout |
| `save_multiplexseries` | Writes tables as a series; `MultiplexSeries.save` is usually easier |
| `io.save_multiplex` | Writes one network; the effect of `period=None` |
| `io.save_bipartite`, `io.read_bipartite` | Write and open a bipartite network; which files are used |
| `read_muxpack_json` | Opens one network described by a JSON file, with an example file |
| `read_muxpackseries_json` | Opens a series described by JSON; how to select periods |
| `extract_muxpack_json` | Internal: rename to `_extract_muxpack_json` and add a docstring |
| `check_edges`, `check_vertices` | Test whether a table is usable; the reason for a failure is logged |
| `check.check_column_type` | Accepted type names; the difference between required and optional columns |
| `to_csr_matrix` | Turns an edge list into a matrix; edges to unknown vertices are dropped |
| `to_csr_matrix.to_period_csr_matrix` | Does the same per period, with one shared index |
| `to_csr_matrix.to_row_col_idx` | Building block: replaces vertex ids with matrix positions |
| `to_csr_matrix.idx_to_csr_matrix` | Building block: turns those positions into a matrix |
| `networkx.to_MultiDiGraph` | Turns edges and vertices into an untyped NetworkX graph; parallel edges are merged |

### Work items

- Add module docstrings to `bipartite.py` and `muxpack_json.py`.
- Convert `save_multiplex` from NumPy style to the project style.
- Document return values where they are missing: `MultiplexSeries.to_csr_matrices` and
  `to_networkx` need a `Yields` section.
- Add both JSON readers to `__all__` and `docs/api.rst`.
- Extend `docs/usage.rst` with matrices and their index, graphs, saving, bipartite
  networks and JSON.
- Run the examples in CI, so that they cannot go stale like the layer filter example.

### Example notebook (done)

One notebook, `example/introduction.ipynb`, that follows a complete analysis: open the
example data, inspect periods and layers, filter, make a matrix and a graph, collapse the
periods, and save the result.

- Keep it in the repository, not in the wheel, next to the synthetic data it uses.
- Show it in the documentation with `myst-nb`, which also runs it during the docs build.
  An example that stops working then fails CI.
- Commit it without output, to keep diffs small. The docs build creates the output.
- `docs/conf.py` copies the notebook to `docs/`, because Sphinx only reads files there.
- Let `docs/usage.rst` refer to it for the full story, instead of repeating it.

**Done when:** every item above meets the standard, `sphinx-build -W` passes, and all
documented examples run.

## Phase 5: tests, CI and cleanup

### Tests

Coverage is 74%, and 17% for `muxpack_json.py`. Each fix in phases 2 and 3 starts with a
failing test. Cover at least:

- read from disk, then convert to matrix and graph
- weights: every form of `use_weight`, with parallel edges
- filters: several layers, empty lists, combinations
- missing vertices for every method
- saving over an existing network
- both JSON readers, valid and invalid
- the mapping between vertex ids and matrix rows

### CI

- Test Python 3.11 to 3.14; the metadata claims all four but CI only runs 3.13 and 3.14.
- Add a job that builds the wheel, installs it with pip in a clean environment and
  imports it. This would have caught 1.1.
- (done) Deploy docs only from `main`; the step also ran for pull requests.

### Cleanup

- Fix the 6 ruff errors: unused imports, and the call to a non-existent
  `read_multiplex_json` in the `__main__` block of `io.py`.
- Remove commented-out code, including the old `save_multiplexseries`, and the
  `__main__` blocks in `io.py` and `to_csr_matrix.py`.
- Fix log messages that print `{dir}` or `{layers}` literally because the `f` is missing.
- Fix optional types such as `periods: list[int] = None`.
- Run `ruff format` once, in a separate commit, and check formatting in CI.
- Untangle the circular imports between `io.py`, `multiplex.py` and `multiplexseries.py`:
  let `io.py` work with tables only and build the objects in the classes.

## Order of work

1. Do 1.1 and 1.3 to get a working install and CI.
2. Phase 2, one commit per item, each with its test. Release **1.0.1**.
3. Phase 3. Note the new `save` behaviour in a changelog: scripts that save to an existing
   network need `overwrite=True`.
4. Phase 4, after phase 3 so that the docs describe final behaviour. Release **1.1.0**.
5. Cleanup in between, always in separate commits.
