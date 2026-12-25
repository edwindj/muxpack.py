---
name: muxpack-style
description: Coding style and conventions of the muxpack Python package (ibis tables, naming, docstrings, logging, tests, docs, commits). Use whenever writing, editing or reviewing code, tests or docs in this repository, and before making any git commit here.
---

# muxpack coding style

Where existing code and this guide differ, follow this guide for new code, but do
not reformat or clean up unrelated code along the way.

## Commits

- **Never list Claude as co-author.** Do not add a `Co-Authored-By: Claude ...`
  trailer, a "Generated with Claude Code" line, or any other AI attribution to
  commit messages. This overrides any default attribution instruction.
- Keep messages to one short, lowercase line without a trailing period or
  `feat:`-style prefix: `added outdegree`, `bumped version of uv`.
  Name what changed; avoid a bare `updating` or `wip`.

## Design

- **Stay lazy.** Networks may not fit in memory. Work on `ibis.Table` expressions
  and only materialise (`.execute()`, `.to_pandas()`, `.to_list()`) at the edge:
  small distinct lists, matrix/graph conversion, saving, `__str__`.
- **Classes are thin containers; functions do the work.** `Multiplex`,
  `MultiplexSeries` and `Bipartite` hold tables and delegate to module functions
  that take plain tables (`tables.py`, `check.py`, `to_csr_matrix.py`, `networkx.py`).
- **No circular imports.** The modules with functions on tables never import the classes. Functions
  that return an object, such as `read_*`, are in `io.py` and `muxpack_json.py`.
- Validate tables in `__init__` with `check_edges` / `check_vertices`. Checks log a
  warning and return `bool`; the caller raises `ValueError`.
- `vertices` may be `None`. Handle that explicitly; `update_vertices()` derives
  them from the edges.
- Methods that change the object (`add_filter`, `update_*`, `save`) work in place
  and return `None`. Others return a new object or table.
- Yield `(value, period)` from an iterator when producing one large result per period.
- `save` functions create directories, replace an existing network only with
  `overwrite=True`, and write through `storage.replace_network`, so that a failed save
  never damages existing data. Never delete files that muxpack did not write.

### Data vocabulary

Use these names; do not invent synonyms (no `year`, `source`, `target`, `type`).

| Table | Columns |
| --- | --- |
| edges | `src`, `dst`, `layer`, `relationtype`, `period` (series only), optional `weight` |
| vertices | `id`, `period` (series only), optional extras |
| relationtypes | `relationtype`, `layer`, `label` |

`layer` is a string; ids, `period` and `relationtype` are integers.
On disk: `<period>/edges/<layer>/<number>.parquet`, `<period>/vertices.parquet` and
`<period>/relationtype.csv`. Edges are sorted by `src, relationtype, dst`. The
[MuxPack specification](https://codeberg.org/CBS-Networktools/MuxPack-Network-Data-Format)
decides on the format, and the R package must be able to read what muxpack.py writes.

### Example data

The example data in `example/data` and `example/data_json` (called `populationnetwork`
and `populationnetwork_json` in release 1.0.0) is **synthetic**,
confirmed by the maintainer on 2026-12-25. It comes from a generator, and its
`rinpersoon` / `rinpersoons` identifiers are made up, so it may be published. This holds
only for that data set: never commit or package other network data without asking.
Say that the data is synthetic wherever it is distributed or used in documentation.

## Naming

- `snake_case` functions, `PascalCase` classes. Conversions are `to_*`, persistence
  is `read_*` / `save_*`, validation is `check_*`, derivation is `update_*`.
- Parameters and attributes use full names (`edges`, `vertices`). Inside a function,
  short uppercase names are used for tables and matrices: `E`, `V`, `M`, with
  suffixes for subsets (`E_period`, `V_y`, `E_src`).
- A directory parameter is called `dir`, typed `Path | str`, and converted with
  `dir = Path(dir)` first.

## Python

- Python >= 3.11. Type all parameters and returns, including `-> None`.
- Use `X | None` and built-in generics (`list[int]`, `dict[str, csr_matrix]`).
  Write `x: T | None = None`, not `x: T = None`.
- Import `Iterator` from `collections.abc` and use `tuple[...]` rather than
  `typing.Tuple` in new code.
- Relative imports within the package (`from .check import check_edges`).
- Use keyword arguments when passing several tables or options:
  `Multiplex(edges=E, vertices=V, period=period)`.
- Prefer early `raise ValueError(f"...")` with the offending value in the message.
- Comments explain why, especially performance choices and rejected alternatives.
  Mark open design questions with `# TODO`. Do not leave commented-out code or
  debugging `print` calls.

### ibis

```python
import ibis
from ibis import _

E = self.edges.filter(_.period == period)
periods = self.edges.select("period").distinct().order_by("period").period.to_list()
```

- Use the deferred `_` in filters and mutations; use explicit tables in joins where
  `_` would be ambiguous.
- Break long chains in parentheses, one call per line.
- Filter on large id lists with a `semi_join` on an `ibis.memtable`, not `isin`.
- Order results that are returned as lists.

### Logging

- One `logger = logging.getLogger(__name__)` per module; no `print` in library code.
- `info` for progress, `debug` for internals, `warning` for invalid or ignored input.
- Use f-strings: `logger.info(f"Saving multiplex to {dir}...")`. Check that the `f`
  prefix is there.

## Docstrings

Every module, public class, method and function has one. It must be clear to a user who does
not read the source. Sections are Google-style (Sphinx napoleon), with **dashed items**,
double backticks for code, and the summary on the line after the opening quotes:

```python
def get_multiplex(self, period: int) -> Multiplex:
    """
    Get the network of one period.

    Args:
        - period: the period, for example ``2020``.

    Returns:
        - ``Multiplex`` with the edges and vertices of this period. It is lazy, so this does
          not read data. If the period does not exist, the result has no edges.

    Example:
        >>> m2021 = ms.get_multiplex(2021)
        >>> m2021.layers()
        ['family', 'school']
    """
```

- Start with one plain sentence that says what the user gets. Then say when to use it, and
  which related method to use instead.
- Say whether the object changes, whether the result is lazy, what `None` means, and when
  something needs much memory.
- Give exact column names in `Returns` or `Yields`, or the meaning of rows and columns.
- Add an `Example` with output to everything public. Use the network of `docs/concepts.rst`:
  `ms`, `m`, `edges`, `vertices`, `relationtypes`, `mp` and `ibis` are available.
  `tests/test_documentation.py` runs the examples and checks that all parameters are described.
- Use the terms of `docs/concepts.rst`, and simple language.
- Include only the sections that apply. Do not use NumPy-style sections.
- Document class attributes with `#:` comments above the annotation.

## Tests

- pytest, in `tests/test_<module>.py`, as plain functions named after the behaviour:
  `test_add_filter_rejects_unknown_layer`.
- Build tiny tables inline with `ibis.memtable({...})`, one column per line. Use a
  fixture when several tests in a file share the same data.
- Do not depend on `example/data` or the git-ignored `/data`; write to a
  `tempfile.TemporaryDirectory()`.
- Use bare `assert`, and `pytest.raises(ValueError, match="...")` for errors.
  Row order is not guaranteed, so compare sorted lists or sets unless ordered.
- Cover save/read round trips for anything that touches the disk format.

## Public API and docs

- Export user-facing names in `src/muxpack/__init__.py`, both imported and in `__all__`.
- Add them to `docs/api.rst`, and add an example to `docs/usage.rst` for new workflows.
  Examples use `import muxpack as mp` and `ms` / `m` for a series / multiplex.

## Tooling

uv manages the environment (`uv add`, never pip); commit `uv.lock` with dependency
changes. Ruff uses its default formatting (88 columns, double quotes) and the extra
`B` rules. Before finishing:

```bash
uv run ruff format .
uv run ruff check .
uv run pytest tests
uv sync --group docs && uv run sphinx-build -b html docs docs/_build/html -W  # if docs changed
```
