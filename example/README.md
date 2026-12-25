# Example data

The data in this directory is **synthetic**. It was produced by a data generator and does
not describe real people. The identifiers, including the `rinpersoon` and `rinpersoons`
columns, are made up. Use it to try out muxpack, not to draw conclusions about a real
population.

- `data/`: the network in the muxpack directory layout, for `read_multiplexseries`
- `data_json/`: the same network described by JSON files, for `read_muxpackseries_json`
- `introduction.ipynb`: a notebook that shows the basic functionality
- `example.py`: a short example, run with `uv run python example/example.py`

The network has 1,500 vertices, the periods 2020 and 2021, and the layers `family`,
`household`, `neighbours` and `school`. It is a sample of a larger network made with the
[conversiontool](https://codeberg.org/CBS-Networktools/conversiontool) generator, and was
distributed with muxpack 1.0.0 as `populationnetwork` and `populationnetwork_json`.
