**Under heavy construction, do not use for serious work!**

## Muxpack

[![Python package](https://github.com/edwindj/muxpack.py/actions/workflows/python.yml/badge.svg)](https://github.com/edwindj/muxpack.py/actions/workflows/python.yml)

Muxpack is a Python implementation for working with multiplex network files.

## Example data

The example network in [`example/data`](https://codeberg.org/CBS-Networktools/muxpack.py/src/branch/main/example/data) is **synthetic**. (Release 1.0.0
included it as `populationnetwork`.) It was produced by a data generator and does not describe real people.
The identifiers in it, including the `rinpersoon` and `rinpersoons` columns, are made up.
It contains 1,500 vertices, the periods 2020 and 2021, and the layers `family`,
`household`, `neighbours` and `school`. Use it to try out the package, not to draw
conclusions about a real population.

## Documentation

The documentation is at <https://muxpack.readthedocs.io>. Start with the
[introduction notebook](https://codeberg.org/CBS-Networktools/muxpack.py/src/branch/main/example/introduction.ipynb).
Changes per version are in the [changelog](https://codeberg.org/CBS-Networktools/muxpack.py/src/branch/main/CHANGELOG.md).

Build docs locally using the same dependency path as Read the Docs:

```bash
uv sync --group docs
uv run sphinx-build -b html docs docs/_build/html
```

The generated HTML is available in `docs/_build/html/index.html`.

## License

MIT, see [LICENSE](https://codeberg.org/CBS-Networktools/muxpack.py/src/branch/main/LICENSE).
