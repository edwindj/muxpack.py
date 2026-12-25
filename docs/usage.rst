Usage
=====

This page shows how to do common tasks. The terms, such as layer and period, are explained in
:doc:`concepts`. The source code is at https://codeberg.org/CBS-Networktools/muxpack.py.

Example data
------------

.. note::

   The example network in ``example/data`` in the repository is **synthetic**. It was produced by a
   data generator and does not describe real people. The identifiers in it, including
   the ``rinpersoon`` and ``rinpersoons`` columns, are made up. Use it to try out the
   package, not to draw conclusions about a real population.

Common tasks
------------

Read a ``MultiplexSeries``
^^^^^^^^^^^^^^^^^^^^^^^^^^

Use :func:`muxpack.read_multiplexseries` to load a multiplex series from a
directory. The directory is expected to contain a folder for each period with
``edges/**/*.parquet`` files, and optional ``vertices.parquet`` and ``relationtype.csv``
files, see :ref:`files-on-disk`.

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
		 print(period, m.layers())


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

	# the edges of one vertex
	for src, dst, attributes in g.edges(849900, data=True):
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

Saving gives an error if an id, period or relationtype is larger than 2,147,483,647, because
the MuxPack format does not support larger numbers. In that case, give the vertices new,
smaller ids first.

To add one period to a saved series, save it to a directory with the name of the period:

.. code-block:: python

	all_periods = mp.read_multiplexseries("example/data")
	all_periods.get_multiplex(2021).save("my_network/2021")

	print(mp.read_multiplexseries("my_network").periods())


Link persons who share something
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Data often describes links between persons and something else, such as schools. Use
:class:`muxpack.Bipartite` to link the persons who share a school:

.. code-block:: python

	import ibis

	pupils = ibis.memtable(
	    {
	        "person": [1, 2, 3],
	        "school": [70, 70, 80],
	        "relationtype": [4, 4, 4],
	    }
	)
	bp = mp.Bipartite(pupils, role_src="person", role_dst="school")
	edges = bp.project_to_src().mutate(layer=ibis.literal("school"))

	m = mp.Multiplex(edges)
	print(m.edges.to_pandas())

Note that large groups give many edges: a school with 1,000 persons gives 999,000 edges.
