from pathlib import Path

import muxpack as mp

# synthetic example data, see README.md in this directory
data_dir = Path(__file__).parent / "data"

ms = mp.read_multiplexseries(data_dir)
print(ms)

ms.add_filter(periods=[2020], layers={"household": None, "school": None})
print(ms)
