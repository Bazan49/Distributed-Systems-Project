"""Who blocks whom in a partition: the same rule in Docker and with local processes.

A partition is a list of sides; each side is a list of names of nodes and
devices. Every device of a side blocks every name of the other sides. Nodes
never call anyone, so the rules of the devices are the whole partition.
What is not listed is not touched.

``deploy/cluster.py`` (Docker) and ``local_faults.py`` (local processes)
both use ``blocked_by``, so a partition means the same in the two modes.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence


class PartitionError(ValueError):
    """The partition makes no sense: nothing was changed."""


def blocked_by(
    sides: Sequence[Sequence[str]], devices: Iterable[str]
) -> dict[str, tuple[str, ...]]:
    """For each device listed, the names of the other sides, in their order.

    Raises:
        PartitionError: fewer than two sides, an empty side, a name on more
            than one side, or no device listed (it would change nothing).
    """
    if len(sides) < 2:
        raise PartitionError("a partition needs at least two sides")
    if any(not side for side in sides):
        raise PartitionError("a side of a partition cannot be empty")
    names = [name for side in sides for name in side]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise PartitionError(f"on more than one side: {', '.join(repeated)}")
    known_devices = set(devices)
    blocked: dict[str, tuple[str, ...]] = {}
    for index, side in enumerate(sides):
        others = tuple(
            name
            for other_index, other in enumerate(sides)
            if other_index != index
            for name in other
        )
        for name in side:
            if name in known_devices:
                blocked[name] = others
    if not blocked:
        raise PartitionError(
            "a partition needs a device on some side: nodes never call anyone, "
            "so only the rules of the devices split the cluster"
        )
    return blocked
