Concepts
========

This page explains the terms that are used in muxpack, with a small network as example. The
examples in the :doc:`API reference <api>` use the same network.

Terms
-----

Vertex
   A member of the network, for example a person. Every vertex has a number, its ``id``.

Edge
   A link from one vertex, ``src`` (source), to another vertex, ``dst`` (destination). Edges
   have a direction. If Anna and Ben are both linked to each other, there are two edges.

Relationtype
   A number that says what the destination is to the source. For an edge from Ben to Anna
   with the relationtype *parent*, Anna is the parent of Ben.

Layer
   A group of relationtypes that belong together, such as ``family`` or ``school``. Two
   vertices can be linked in several layers.

Period
   The time for which the edges are valid, usually a year.

Multiplex
   A network with one or more layers, in one period. In Python this is a
   :class:`muxpack.Multiplex`.

Multiplex series
   The same kind of network for several periods. In Python this is a
   :class:`muxpack.MultiplexSeries`.

Bipartite network
   A network between two different kinds of things, such as persons and schools. In Python
   this is a :class:`muxpack.Bipartite`. It can be turned into a network of persons who go to
   the same school.


.. _example-network:

The example network
-------------------

A network consists of tables. The most important one has a row for each edge:

>>> import ibis
>>> import muxpack as mp
>>> edges = ibis.memtable(
...     [
...         (1, 2, 2020, "family", 2),
...         (2, 1, 2020, "family", 1),
...         (1, 2, 2020, "household", 3),
...         (2, 1, 2020, "household", 3),
...         (2, 3, 2020, "school", 4),
...         (3, 2, 2020, "school", 4),
...         (1, 2, 2021, "family", 2),
...         (2, 1, 2021, "family", 1),
...         (2, 4, 2021, "school", 4),
...         (4, 2, 2021, "school", 4),
...     ],
...     columns=["src", "dst", "period", "layer", "relationtype"],
... )

The second table describes the vertices in each period. Only ``id`` and ``period`` are
required, other columns are up to you:

>>> vertices = ibis.memtable(
...     [
...         (1, 2020, "Anna"),
...         (2, 2020, "Ben"),
...         (3, 2020, "Carla"),
...         (1, 2021, "Anna"),
...         (2, 2021, "Ben"),
...         (4, 2021, "Dirk"),
...     ],
...     columns=["id", "period", "name"],
... )

The third table explains the relationtypes:

>>> relationtypes = ibis.memtable(
...     [
...         ("family", 1, "parent"),
...         ("family", 2, "child"),
...         ("household", 3, "housemate"),
...         ("school", 4, "classmate"),
...     ],
...     columns=["layer", "relationtype", "label"],
... )

Together they form a multiplex series:

>>> ms = mp.MultiplexSeries(edges, vertices, relationtypes)
>>> print(ms)
MultiplexSeries
  Edges: 10
  Vertices: 4
  Periods: [2020, 2021]
  Layers: ['family', 'household', 'school']

Anna is the mother of Ben. In 2020 they live together, and Ben is in the same class as
Carla. In 2021 Ben has moved out, and his classmate is Dirk.

The examples in the API reference use ``ms`` for this series, and ``m`` for the network of
2020:

>>> m = ms.get_multiplex(2020)
>>> m.layers()
['family', 'household', 'school']


Tables are lazy
---------------

The tables in muxpack are `ibis <https://ibis-project.org>`_ tables. Such a table is a
description of data, not the data itself. If you filter a table, nothing is read from disk
yet. The work is done when you ask for a result, for example with ``to_pandas()``:

>>> school = ms.edges.filter(ms.edges.layer == "school")
>>> school.order_by("period", "src").to_pandas()
   src  dst  period   layer  relationtype
0    2    3    2020  school             4
1    3    2    2020  school             4
2    2    4    2021  school             4
3    4    2    2021  school             4

This makes it possible to work with networks that do not fit in memory, as long as the part
you ask for does. Matrices and graphs are always completely in memory.


.. _files-on-disk:

Files on disk
-------------

Networks are stored in the `MuxPack format
<https://codeberg.org/CBS-Networktools/MuxPack-Network-Data-Format>`_, which the R package
uses as well. A multiplex series is a directory with a subdirectory for each period::

   my_network/
      2020/
         relationtype.csv
         vertices.parquet
         edges/
            family/
               0.parquet
            school/
               0.parquet
      2021/
         ...

A single multiplex has the files of one period, without the directory for the period. Use
:func:`muxpack.read_multiplexseries` for a series, and :func:`muxpack.read_multiplex` for a
single multiplex. To save a network, use the method ``save``.

Ids, periods and relationtypes are saved as 32-bit integers, because the format requires
this. The largest possible number is 2,147,483,647.
