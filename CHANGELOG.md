# Changelog

## 1.1.0 (2026-12-25)

This release adds new ways to use matrices and graphs, follows the MuxPack specification when
saving, and documents every method. Read the points in bold before upgrading.

### Added

- Documentation of every method, with examples that are tested, and a page that explains the
  concepts.
- `vertex_index()` for `Multiplex` and `MultiplexSeries`: shows which vertex belongs to which
  row and column of a matrix.
- `to_typed_networkx()` for `Multiplex` and `MultiplexSeries`: a graph with vertex ids as
  nodes, that keeps every edge with its layer, relationtype and other columns.
- `read_multiplex()`: opens a single saved network, such as the result of `collapse_to`.
- `Multiplex` has a table `relationtypes`, as `MultiplexSeries` already had.

### Changed

- `save` no longer writes over an existing network, but raises a `FileExistsError`. Use
  `overwrite=True` to replace the network. **Scripts that save to the same directory more
  than once need this argument.** It applies to `Multiplex`, `MultiplexSeries`, `Bipartite`,
  `collapse_to` and the `save_*` functions.
- `to_networkx()` returns a `networkx.DiGraph` instead of a `MultiDiGraph`. The nodes and edges
  are the same, and more NetworkX functions work, such as `average_clustering`. **Code that uses
  edge keys must change**: `graph[u][v]` now gives the attributes directly, and
  `graph.edges(keys=True)` does not work.
- `muxpack.networkx.to_MultiDiGraph` is now called `to_DiGraph`. **The name `to_MultiDiGraph` has
  a new meaning**: a graph with vertex ids as nodes, that keeps every edge with its layer and
  relationtype.
- Saving a network without edges raises a `ValueError`.
- `save` writes ids, periods and relationtypes as 32-bit integers, and `weight` as a floating
  point number, as the MuxPack specification requires. **Numbers above 2,147,483,647 can no
  longer be saved**, and give a `ValueError`.
- `save` no longer writes `relationtypes.parquet`, and describes all relationtypes, also if
  `relationtypes` is `None`.
- `outdegree()` includes vertices without outgoing edges, with 0, and is sorted by `id`.
- `MultiplexSeries.collapse()` keeps `weight`, summed over the merged edges. Before, weights
  were dropped.
- `Multiplex.layers()` is sorted.
- `Bipartite` raises a `ValueError` if one of its columns does not exist.
- The rows and columns of matrices from a `Multiplex` are now in order of vertex id, as they
  already were for a `MultiplexSeries`. Before, they followed the order of the `vertices`
  table.

### Fixed

- Saved networks now follow the
  [MuxPack specification](https://codeberg.org/CBS-Networktools/MuxPack-Network-Data-Format)
  for file names and relationtypes: every period has a `relationtype.csv`, and edges are in
  `0.parquet` instead of `part-0.parquet`. The R package did not accept networks without these.
- Relationtypes are read from `relationtype.csv` in each period, and no longer ignored by
  `read_muxpack_json`. Networks saved by earlier versions can still be read.
- Deriving the vertices failed if `src` and `dst` had different integer types.
- Replacing a network now removes periods, layers and relationtypes that are no longer in
  the data. Before, these reappeared when the network was read again.
- The matrix positions and the NetworkX nodes of a `Multiplex` could differ from each other.
- A vertex that occurs more than once in the `vertices` of a `Multiplex` no longer gets
  several rows in the matrix.
- If saving fails, the existing network stays intact. This also makes it safe to save a
  network to the directory it was read from.

## 1.0.1 (2026-12-25)

This release fixes several crashes in version 1.0.0. Upgrading is recommended.

### Fixed

- Installing from source failed, with both uv and pip.
- Saving failed in new installations, because the current version of ibis (12.0.0) does not
  fully work with DuckDB 2. Muxpack now requires a DuckDB version below 2.
- Networks opened with `read_multiplexseries` or `read_muxpack_json` could not be converted
  to matrices or graphs ("Multiple backends found").
- Edges with a `weight` column were rejected with a `ParseError`. Wrong column types gave
  the same error, instead of a clear message.
- `Multiplex.to_csr_matrix(use_weight=...)` crashed or ignored the weights.
- `add_filter` crashed when filtering on more than one layer. An empty list of
  relationtypes now keeps the whole layer, as documented.
- Networks without a vertices table crashed when converted or printed. The vertices are now
  derived from the edges.
- Saving a `Multiplex` with a `period`, but without a `period` column, crashed. The column is
  now added.
- `read_multiplexseries` ignored damaged vertices and relationtypes files. It now reports
  them, and raises `FileNotFoundError` if the directory does not exist.
- The JSON readers give a clear error if there are no layers or no matching periods.
- `muxpack --version` printed the help text.

### Changed

- The rows and columns of matrices from a `MultiplexSeries` and from `muxpack.to_csr_matrix`
  are now always in order of vertex id. Before, the order could differ between calls. The
  same holds for the nodes of NetworkX graphs.
- `MultiplexSeries.vertex_ids` is now always derived from `vertices` or `edges`, and can no
  longer be assigned.
- Installing the package no longer copies example data into the Python environment. The
  synthetic example data is now in `example/data` in the repository.

### Added

- `use_weight` for `Multiplex.to_csr_matrices`, `MultiplexSeries.to_csr_matrices` and
  `muxpack.to_csr_matrix`.
- An introduction notebook, also shown in the documentation.
- The MIT license.

### Known issues

- Saving to a directory that already contains a network does not remove periods and layers
  that are no longer in the data. Save to a new or empty directory to avoid this.

## 1.0.0 (2026-11-10)

See the [commit history](https://codeberg.org/CBS-Networktools/muxpack.py/commits/branch/main)
for this and earlier versions.
