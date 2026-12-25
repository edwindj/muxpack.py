API Reference
=============

The examples use the :ref:`example network <example-network>`: ``ms`` is the series, ``m`` is
the network of 2020, and ``mp`` is muxpack.

.. contents:: On this page
   :local:
   :depth: 1


MultiplexSeries
---------------

.. autoclass:: muxpack.MultiplexSeries
   :members:
   :member-order: bysource
   :special-members: __init__, __str__, __copy__


Multiplex
---------

.. autoclass:: muxpack.Multiplex
   :members:
   :member-order: bysource
   :special-members: __init__


Bipartite
---------

.. autoclass:: muxpack.Bipartite
   :members:
   :member-order: bysource
   :special-members: __init__


Read networks
-------------

.. autofunction:: muxpack.read_multiplexseries
.. autofunction:: muxpack.read_multiplex
.. autofunction:: muxpack.io.read_bipartite
.. autofunction:: muxpack.read_muxpackseries_json
.. autofunction:: muxpack.read_muxpack_json


Save tables
-----------

These functions save tables without making an object first. In most cases the ``save`` method
of the classes is easier.

.. autofunction:: muxpack.save_multiplexseries
.. autofunction:: muxpack.io.save_multiplex
.. autofunction:: muxpack.io.save_bipartite


Check tables
------------

.. autofunction:: muxpack.check_edges
.. autofunction:: muxpack.check_vertices
.. autofunction:: muxpack.check.check_column_type


Sparse matrices
---------------

These functions work on tables. The methods of ``Multiplex`` and ``MultiplexSeries`` use
them.

.. autofunction:: muxpack.to_csr_matrix
.. autofunction:: muxpack.to_csr_matrix.to_period_csr_matrix
.. autofunction:: muxpack.to_csr_matrix.vertex_index
.. autofunction:: muxpack.to_csr_matrix.to_row_col_idx
.. autofunction:: muxpack.to_csr_matrix.idx_to_csr_matrix


NetworkX
--------

.. autofunction:: muxpack.networkx.to_MultiDiGraph
.. autofunction:: muxpack.networkx.to_typed_MultiDiGraph


Command line
------------

``muxpack --version`` shows the version, and ``muxpack --help`` the available options.
