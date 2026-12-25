Usage
=====

Muxpack is designed to work with large multiplex networks that do not fit in
memory. The main classes work on an ``edgelist`` representation of the network
and provide methods for creating, filtering, and analyzing multiplex networks.
Data is kept on disk and only the necessary parts are loaded into memory.
It also provides a idiomatic directory structure for storing multiplex networks on disk, which is used by the
:func:`muxpack.read_multiplexseries` function to load a multiplex series from disk.
See https://codeberg.org/CBS-Networktools/muxpack.py

Example data
------------

.. note::

   The example network in ``example/data`` in the repository is **synthetic**. It was produced by a
   data generator and does not describe real people. The identifiers in it, including
   the ``rinpersoon`` and ``rinpersoons`` columns, are made up. Use it to try out the
   package, not to draw conclusions about a real population.

Basic Examples
--------------

Read a ``MultiplexSeries``
^^^^^^^^^^^^^^^^^^^^^^^^^^

Use :func:`muxpack.read_multiplexseries` to load a multiplex series from a
directory. The directory is expected to contain a folder for each period with
``edges/**/*.parquet`` files, and optional ``vertices.parquet`` and ``relationtype.csv``
files. This is the `MuxPack format
<https://codeberg.org/CBS-Networktools/MuxPack-Network-Data-Format>`_, which the R package
uses as well.

.. code-block:: python

	from pathlib import Path
	import muxpack as mp

	data_dir = Path("example/data")
	ms = mp.read_multiplexseries(data_dir)

	print(ms)
	print(ms.periods())
	print(ms.layers())

The table ``ms.relationtypes`` explains the codes in the column ``relationtype``:

.. code-block:: python

	print(ms.relationtypes.to_pandas())


Add a filter
^^^^^^^^^^^^

Filters are applied lazily on ``ms.edges``. You can filter by periods, layers,
relation types, and source/destination vertices.

.. code-block:: python

	import muxpack as mp

	ms = mp.read_multiplexseries("example/data")

	# Keep period 2020 and two layers.
	# None means: keep all relation types for that layer.
	ms.add_filter(periods=[2020], layers={"household": None, "school": None})

	print(ms.periods())
	print(ms.layers())


Select a multiplex for one period
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Get a single-period :class:`muxpack.Multiplex` object from a
``MultiplexSeries`` with :meth:`muxpack.MultiplexSeries.get_multiplex`.

.. code-block:: python

	import muxpack as mp

	ms = mp.read_multiplexseries("example/data")
	m2020 = ms.get_multiplex(2020)

	print(m2020.period)
	print(m2020.layers())

You can also iterate all available multiplexes:

.. code-block:: python

	for period, m in ms.multiplexes():
		 print(period, m)


Convert to matrices
^^^^^^^^^^^^^^^^^^^

:meth:`muxpack.MultiplexSeries.to_csr_matrices` makes a sparse matrix for each period.
:meth:`muxpack.MultiplexSeries.vertex_index` shows which vertex belongs to which row and
column.

.. code-block:: python

	index = ms.vertex_index().to_pandas()

	for matrix, period in ms.to_csr_matrices():
		 outdegree = matrix.sum(axis=1)
		 print(period, "vertex", index.id[0], "has outdegree", outdegree[0, 0])


Convert to NetworkX graphs
^^^^^^^^^^^^^^^^^^^^^^^^^^

There are two conversions, for a ``Multiplex`` as well as a ``MultiplexSeries``:

.. list-table::
   :header-rows: 1

   * -
     - ``to_networkx``
     - ``to_typed_networkx``
   * - Edges
     - At most one from a vertex to another, layers are merged
     - One for each row in ``edges``
   * - Edge attributes
     - None of the network
     - ``layer``, ``relationtype`` and other columns
   * - Nodes
     - Positions, see ``vertex_index``
     - Vertex ids, with the columns of ``vertices`` as attributes
   * - Use it for
     - The structure of the network, such as components
     - Questions about kinds of relations

.. code-block:: python

	g = ms.get_multiplex(2020).to_typed_networkx()

	for src, dst, attributes in g.edges(data=True):
		 print(src, dst, attributes["layer"], attributes["relationtype"])

NetworkX keeps the whole graph in memory. Filter a large network first.


Save a network
^^^^^^^^^^^^^^

:meth:`muxpack.MultiplexSeries.save` writes the network to a directory, with the
filters applied. It does not replace an existing network, unless you ask for it with
``overwrite=True``.

.. code-block:: python

	ms.save("my_network")

	ms.add_filter(periods=[2020])
	ms.save("my_network", overwrite=True)

.. warning::

   ``overwrite=True`` replaces the whole network. In this example the other periods are
   removed from disk. Other objects that were read from the same directory use the
   new files from then on.

The new network is first written to a temporary directory inside the target, so there must
be enough disk space for both. If Python is stopped while saving, a directory with a name
like ``.muxpack-x1y2z3`` can stay behind. Check that the network is complete before you
delete it: if saving stopped while files were being moved, its subdirectory ``old`` contains
parts of the original network.

A single ``Multiplex``, for example the result of
:meth:`muxpack.MultiplexSeries.collapse_to`, is opened with :func:`muxpack.read_multiplex`:

.. code-block:: python

	ms.collapse_to("collapsed_network")
	m = mp.read_multiplex("collapsed_network")

Ids, periods and relationtypes are saved as 32-bit integers, because the MuxPack format
requires this. Saving gives an error if a number is larger than 2,147,483,647. In that
case, give the vertices new, smaller ids first.

To add one period to a saved series, save it to a directory with the name of the period:

.. code-block:: python

	m2022.save("my_network/2022")
