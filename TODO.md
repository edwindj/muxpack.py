# Ideas and suggestions

Not planned yet. Agreed fixes and documentation work are in [plan.md](plan.md).
Items marked * seem to give the most value for the effort.

## Analysis

- [ ] * `indegree()` and `degree()` next to `outdegree()`, also for a series per period
- [ ] * `summary()`: number of vertices, edges and average degree per layer and period
- [ ] `neighbours(ids, steps=1)`: the surroundings of a set of vertices
- [ ] Compare periods: which edges appeared, disappeared or stayed
- [ ] Overlap between layers: how often two layers link the same vertices
- [ ] Clustering and connected components through scipy, without NetworkX
- [ ] Aggregate to groups, such as a municipality-by-municipality matrix from a vertex column

## Selecting data

- [ ] * `filter()` that returns a new object, next to the in-place `add_filter()`
- [ ] Filter on vertex properties, such as age or region
- [ ] Option to limit `vertices` to those that still occur in the edges
- [ ] Accept a table or file for `src` and `dst`, for very large selections
- [ ] `ms[2020]` as a shorthand for `ms.get_multiplex(2020)`
- [ ] `add_filter()` on `Multiplex`

## Edges

- [ ] `to_undirected()` / `symmetrize()`, and a check whether a network is symmetric
- [ ] Remove self-loops and duplicate edges
- [ ] Choose how parallel weights are combined: sum, maximum or mean
- [ ] Choose the number type of matrices, to save memory

## Bipartite networks

- [ ] * Limit group size when projecting: a group of n gives n x (n - 1) edges
- [ ] Count shared neighbours as `weight`
- [ ] Turn a projection directly into a `Multiplex` layer
- [ ] Support periods and layers
- [ ] Settle relation types when the two sides differ (existing TODO in the code)
- [ ] Settle the sort order for efficient projection in both directions (idem)

## Storage and exchange

- [ ] * `read_multiplex(path)`: open a single saved `Multiplex`, such as the result of
      `collapse_to`. There is no function for this yet
- [ ] * `validate(path)`: check a directory against the muxpack format, with a readable report
- [ ] * Test files shared with the R package, so that both read each other's output
- [ ] Write a format version to disk, so that the layout can change later
- [ ] Write the JSON description as well as read it
- [ ] Let `read_multiplexseries` only read directories named after a period. It now also reads
      a separate network in a subdirectory, such as `<dir>/other/edges`
- [ ] Append a period to an existing series without rewriting it
- [ ] Partition large layers further (existing TODO in the code)
- [ ] Export to igraph, graph-tool or PyTorch Geometric as optional extras

## Large networks

- [ ] * Benchmark reading, filtering, converting and saving on a generated large network
- [ ] Let DuckDB write partitions directly and compare speed and memory use
- [ ] Let users pass their own DuckDB connection, for memory limits and temporary storage
- [ ] Make `Multiplex.to_csr_matrices()` an iterator (existing idea in the code)
- [ ] Make NetworkX an optional dependency; it is unsuitable for the largest networks

## Ease of use

- [ ] * `generate_example()`: a small random network for examples and tests
- [ ] Readable `repr` in notebooks, without running heavy queries
- [ ] Say in the `ValueError` which column is wrong, instead of only logging it
- [ ] Check for missing values in `src`, `dst` and `id`
- [ ] Optional check that every edge refers to an existing vertex
- [ ] Commands: `muxpack info <dir>`, `muxpack validate <dir>`, `muxpack convert`

## Project

- [ ] `CONTRIBUTING.md` with setup, tests and release steps
- [ ] `CITATION.cff`, so that researchers can cite the package
- [ ] Type checking in CI
- [ ] Publish to PyPI from CI on a tag, instead of from a local machine
- [ ] * Test in CI with the newest dependencies instead of `uv.lock`, and with the oldest
      supported ones. This would have shown that DuckDB 2 breaks ibis 12.0.0
- [ ] Remove the `duckdb<2` limit once ibis supports DuckDB 2

## For a 2.0 release

- [ ] Use the same order, `(period, object)`, in every method that returns pairs
- [ ] Rename the module `to_csr_matrix.py`: the function of the same name hides it, so
      `muxpack.to_csr_matrix` is a function and not the module
- [ ] Rename the modules `networkx.py` and `io.py`, which share names with other packages
- [ ] Make objects immutable, so that filters never change shared data
