"""Networks between two different kinds of things.

This module defines :class:`Bipartite`.
"""

from pathlib import Path
import ibis
from ibis import Table
from .tables import save_bipartite


class Bipartite:
    """
    A network between two different kinds of things, such as persons and schools.

    Each edge links something of the first kind (the source) to something of the second kind (the
    destination). Use ``project_to_src`` or ``project_to_dst`` to make an ordinary network of one
    of them, for example of persons who go to the same school.
    """

    #: Table with a row for each link between a source and a destination.
    edges: Table

    #: Name of the column with the source.
    role_src: str

    #: Name of the column with the destination.
    role_dst: str

    #: Name of the column with the relationtype.
    relationtype: str

    def __init__(
        self,
        edges: Table,
        role_src: str = "src",
        role_dst: str = "dst",
        relationtype: str = "relationtype",
    ) -> None:
        """
        Make a bipartite network from a table.

        Args:
            - edges: table with a row for each link between a source and a destination.
            - role_src: name of the column with the source, for example ``"person"``.
            - role_dst: name of the column with the destination, for example ``"school"``.
            - relationtype: name of the column with the relationtype.

        Raises:
            - ValueError: if one of these columns is not in ``edges``.

        Example:
            >>> pupils = ibis.memtable(
            ...     {
            ...         "person": [1, 2, 3],
            ...         "school": [70, 70, 80],
            ...         "relationtype": [4, 4, 4],
            ...     }
            ... )
            >>> bp = mp.Bipartite(pupils, role_src="person", role_dst="school")
            >>> bp.role_dst
            'school'
        """
        for column in [role_src, role_dst, relationtype]:
            if column not in edges.columns:
                raise ValueError(f"Column '{column}' not found in edges table")

        self.edges = edges
        self.role_src = role_src
        self.role_dst = role_dst
        self.relationtype = relationtype

    def project_to_src(self) -> Table:
        """
        Link the sources that share a destination, such as persons at the same school.

        There is an edge in both directions. The result can be very large: a school with 1,000
        persons gives 999,000 edges.

        Returns:
            - Lazy table with the columns ``src``, ``dst`` and ``relationtype``. The relationtype is
              that of ``src``. Sources that share several destinations have an edge for each of them.

        Example:
            >>> pupils = ibis.memtable(
            ...     {
            ...         "person": [1, 2, 3],
            ...         "school": [70, 70, 80],
            ...         "relationtype": [4, 4, 4],
            ...     }
            ... )
            >>> bp = mp.Bipartite(pupils, role_src="person", role_dst="school")
            >>> bp.project_to_src().order_by("src").to_pandas()
               src  dst  relationtype
            0    1    2             4
            1    2    1             4

            Add a layer to use the result in a ``Multiplex``:

            >>> classmates = bp.project_to_src().mutate(layer=ibis.literal("school"))
            >>> mp.Multiplex(classmates).layers()
            ['school']
        """
        E = self.edges
        # TODO this is a explicit choice: relationtypes could be more complex, ie when two different role_src have
        # an other relation with the same role_dst. Simplifying that right now
        E_src = E.select(
            src=self.role_src, p=self.role_dst, relationtype=self.relationtype
        )
        E_dst = E.select(dst=self.role_src, p=self.role_dst)

        E = E_src.inner_join(E_dst, E_src.p == E_dst.p)
        E = E.filter(E.src != E.dst)
        E = E.select(["src", "dst", "relationtype"])
        return E

    def project_to_dst(self) -> Table:
        """
        Link the destinations that share a source, such as schools with the same person.

        There is an edge in both directions. The result can be very large if a source has many
        destinations.

        Returns:
            - Lazy table with the columns ``src``, ``dst`` and ``relationtype``, which now refer to
              destinations. The relationtype is that of the link with ``src``. Destinations that share
              several sources have an edge for each of them.

        Example:
            >>> jobs = ibis.memtable(
            ...     {"person": [1, 1, 2], "employer": [7, 8, 8], "relationtype": [5, 5, 5]}
            ... )
            >>> bp = mp.Bipartite(jobs, role_src="person", role_dst="employer")
            >>> bp.project_to_dst().order_by("src").to_pandas()
               src  dst  relationtype
            0    7    8             5
            1    8    7             5
        """
        E = self.edges
        # TODO this is a explicit choice: relationtypes could be more complex, ie when two different role_src have
        # an other relation with the same role_dst. Simplifying that right now
        # should we sort on role_src and role_dst or the other way around? For projection it does not matter, but for storage it does. We sort on role_src and role_dst for efficient projection, but that means that the projection to dst is less efficient. Maybe we should sort on role_dst and role_src instead?
        E_src = E.select(
            src=self.role_dst, p=self.role_src, relationtype=self.relationtype
        )
        E_dst = E.select(dst=self.role_dst, p=self.role_src)

        E = E_src.inner_join(E_dst, E_src.p == E_dst.p)
        E = E.filter(E.src != E.dst)
        E = E.select(["src", "dst", "relationtype"])
        return E

    def save(self, dir: Path | str, overwrite: bool = False) -> None:
        """
        Save the network to a directory.

        The edges are saved in ``edges.parquet``, and the names of the columns in ``metadata.json``.
        Afterwards, the object uses the saved file. Open the network again with
        ``muxpack.io.read_bipartite``. This is not a part of the MuxPack format.

        Args:
            - dir: the directory to save to. It is created if it does not exist.
            - overwrite: whether to replace a bipartite network that is already in ``dir``.

        Raises:
            - FileExistsError: if ``dir`` contains a bipartite network and ``overwrite`` is ``False``.

        Example:
            >>> from muxpack.io import read_bipartite
            >>> pupils = ibis.memtable({"person": [1], "school": [70], "relationtype": [4]})
            >>> mp.Bipartite(pupils, role_src="person", role_dst="school").save("pupils")
            >>> read_bipartite("pupils").role_src
            'person'
        """
        save_bipartite(
            edges=self.edges,
            role_src=self.role_src,
            role_dst=self.role_dst,
            relationtype=self.relationtype,
            dir=dir,
            overwrite=overwrite,
        )
        self.edges = ibis.read_parquet(Path(dir) / "edges.parquet")
