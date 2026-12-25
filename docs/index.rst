muxpack.py documentation
========================

Muxpack is a Python package for large networks with several layers (multiplex networks) and
several periods, such as years. The network stays on disk, and only the parts you need are
loaded into memory. This makes it suitable for networks that do not fit in memory.

.. code-block:: python

	import muxpack as mp

	ms = mp.read_multiplexseries("example/data")
	print(ms)

	ms.add_filter(periods=[2020], layers={"family": None})
	matrix = ms.get_multiplex(2020).to_csr_matrix()

New to muxpack? Start with the :doc:`introduction`, or read about the :doc:`concepts`.

What do you want to do?
-----------------------

.. list-table::
   :header-rows: 1

   * - Task
     - Use
   * - Open a network with several periods
     - :func:`muxpack.read_multiplexseries`
   * - Open a network without periods, or one period of a series
     - :func:`muxpack.read_multiplex`
   * - Make a network from your own tables
     - :class:`muxpack.MultiplexSeries` or :class:`muxpack.Multiplex`
   * - See which periods and layers there are
     - ``print(ms)``, :meth:`~muxpack.MultiplexSeries.periods`,
       :meth:`~muxpack.MultiplexSeries.layers`
   * - Keep a part of the edges
     - :meth:`~muxpack.MultiplexSeries.add_filter`
   * - Get the network of one period
     - :meth:`~muxpack.MultiplexSeries.get_multiplex`
   * - Merge all periods
     - :meth:`~muxpack.MultiplexSeries.collapse`
   * - Count the links of each vertex
     - :meth:`~muxpack.Multiplex.outdegree`
   * - Do calculations with matrices
     - :meth:`~muxpack.MultiplexSeries.to_csr_matrices`,
       :meth:`~muxpack.MultiplexSeries.vertex_index`
   * - Use NetworkX
     - :meth:`~muxpack.MultiplexSeries.to_networkx`,
       :meth:`~muxpack.MultiplexSeries.to_typed_networkx`
   * - Link persons who share a school, employer or address
     - :class:`muxpack.Bipartite`
   * - Save a network
     - :meth:`~muxpack.MultiplexSeries.save`


.. toctree::
   :maxdepth: 2
   :caption: Contents:

   introduction
   concepts
   usage
   api
