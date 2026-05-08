"""
Consistent Hash Ring with Virtual Nodes.

Implements a consistent hashing ring that maps keys to storage nodes,
using virtual nodes for balanced distribution.
"""

import hashlib
import bisect
from typing import Optional


class ConsistentHashRing:
    """A consistent hash ring with virtual node support.

    Each physical node is represented by multiple virtual nodes on the ring
    to ensure balanced key distribution. Node lookups use binary search
    on a sorted list of (hash_value, virtual_node_label) tuples.
    """

    def __init__(self, virtual_nodes: int = 150) -> None:
        self.virtual_nodes: int = virtual_nodes
        # Sorted list of (hash_value, virtual_node_label)
        # virtual_node_label format: "node_id#replica_index"
        self.ring: list[tuple[int, str]] = []
        # Physical node_id -> list of virtual node labels
        self.node_vnodes: dict[str, list[str]] = {}

    def _hash(self, key: str) -> int:
        """Compute a hash value in [0, 2^160) for a given key."""
        digest = hashlib.sha256(key.encode('utf-8')).digest()
        return int.from_bytes(digest[:20], byteorder='big')

    def add_node(self, node_id: str, host: str = 'localhost',
                 port: int = 8000, capacity_gb: float = 100.0) -> None:
        """Add a physical node with virtual node replicas on the ring."""
        if node_id in self.node_vnodes:
            raise ValueError(f"Node '{node_id}' already exists on the ring.")

        vnode_labels: list[str] = []
        for i in range(self.virtual_nodes):
            vnode_key = f"{node_id}#{i}"
            h = self._hash(vnode_key)
            self.ring.append((h, vnode_key))
            vnode_labels.append(vnode_key)

        self.ring.sort(key=lambda x: x[0])
        self.node_vnodes[node_id] = vnode_labels

    def remove_node(self, node_id: str) -> None:
        """Remove a physical node and all its virtual nodes from the ring."""
        if node_id not in self.node_vnodes:
            raise ValueError(f"Node '{node_id}' not found on the ring.")

        vnode_labels = set(self.node_vnodes[node_id])
        self.ring = [(h, label) for h, label in self.ring
                     if label not in vnode_labels]
        del self.node_vnodes[node_id]

    def get_node(self, key: str) -> Optional[str]:
        """Find the physical node responsible for a given key.

        Walks clockwise from the key's hash position on the ring and returns
        the first node found. Returns None if the ring is empty.
        """
        if not self.ring:
            return None

        h = self._hash(key)
        # Binary search for the first hash >= h
        idx = bisect.bisect_left(self.ring, (h, ''))
        if idx >= len(self.ring):
            idx = 0  # Wrap around

        vnode_label = self.ring[idx][1]
        return vnode_label.rsplit('#', 1)[0]  # Extract node_id

    def get_nodes(self, key: str, count: int = 2) -> list[str]:
        """Get the next N distinct physical nodes for replication.

        Walks clockwise from the key's hash and collects unique node_ids.
        Wraps around the ring if necessary.
        """
        if not self.ring:
            return []

        h = self._hash(key)
        idx = bisect.bisect_left(self.ring, (h, ''))
        if idx >= len(self.ring):
            idx = 0

        seen: set[str] = set()
        result: list[str] = []
        start_idx = idx

        while len(result) < count and len(seen) < len(self.node_vnodes):
            vnode_label = self.ring[idx][1]
            node_id = vnode_label.rsplit('#', 1)[0]
            if node_id not in seen:
                seen.add(node_id)
                result.append(node_id)

            idx = (idx + 1) % len(self.ring)
            if idx == start_idx:
                break  # Full circle

        return result

    def node_count(self) -> int:
        """Return the number of physical nodes on the ring."""
        return len(self.node_vnodes)

    def total_vnodes(self) -> int:
        """Return the total number of virtual nodes on the ring."""
        return len(self.ring)
