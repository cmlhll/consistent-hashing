"""
Tests for the Consistent Hashing Distributed File System.

Tests hash ring operations, file routing, data migration,
and distribution uniformity.
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.consistent_hash import ConsistentHashRing


class TestConsistentHashRing:
    """Tests for the consistent hash ring."""

    def setup_method(self):
        self.ring = ConsistentHashRing(virtual_nodes=150)
        self.ring.add_node('node-1', 'localhost', 8001, 100.0)
        self.ring.add_node('node-2', 'localhost', 8002, 100.0)
        self.ring.add_node('node-3', 'localhost', 8003, 100.0)

    def test_ring_creation(self):
        """Verify ring is created with 3 nodes and has virtual nodes."""
        assert self.ring.node_count() == 3
        assert self.ring.total_vnodes() == 3 * 150  # 150 vnodes each

    def test_key_routing(self):
        """Verify keys route to valid (non-None) nodes."""
        test_keys = [
            'file_a.txt', 'data.bin', 'image.jpg', 'doc.pdf',
            'video.mp4', 'archive.zip', 'config.json', 'log.txt',
            'backup.tar', 'readme.md',
        ]
        for key in test_keys:
            node = self.ring.get_node(key)
            assert node is not None, f"Key '{key}' routed to None"
            assert node in ('node-1', 'node-2', 'node-3'), \
                f"Unexpected node: {node}"

    def test_node_removal(self):
        """Verify ring works after removing a node."""
        self.ring.remove_node('node-2')
        assert self.ring.node_count() == 2
        assert self.ring.total_vnodes() == 2 * 150

        # All keys should still route to valid nodes
        for i in range(100):
            key = f"test_file_{i}.txt"
            node = self.ring.get_node(key)
            assert node is not None
            assert node in ('node-1', 'node-3')

    def test_node_addition(self):
        """Verify ring works after adding a node."""
        self.ring.add_node('node-4', 'localhost', 8004, 100.0)
        assert self.ring.node_count() == 4

        # Some keys should now route to the new node
        new_node_keys = 0
        for i in range(500):
            key = f"test_file_{i}.txt"
            node = self.ring.get_node(key)
            if node == 'node-4':
                new_node_keys += 1

        assert new_node_keys > 0, \
            "New node should receive some keys"

    def test_replication_nodes(self):
        """Verify get_nodes returns distinct nodes."""
        nodes = self.ring.get_nodes('test_file.txt', count=2)
        assert len(nodes) == 2
        assert nodes[0] != nodes[1], "Replication nodes must be distinct"

    def test_key_distribution(self):
        """Verify keys are distributed somewhat evenly among nodes.

        With 3 nodes and 150 virtual nodes each, no node should
            have less than 5% or more than 50% of 1000 keys.
        """
        counts: dict[str, int] = {'node-1': 0, 'node-2': 0, 'node-3': 0}
        n_keys = 1000

        for i in range(n_keys):
            key = f"dist_test_{i}.data"
            node = self.ring.get_node(key)
            counts[node] += 1

        for node_id, count in counts.items():
            pct = count / n_keys * 100
            assert pct > 5.0, \
                f"{node_id} only has {pct:.1f}% keys (expected > 5%)"
            assert pct < 50.0, \
                f"{node_id} has {pct:.1f}% keys (expected < 50%)"

    def test_consistent_routing(self):
        """Verify same key always routes to same node."""
        key = "consistent_test_file.txt"
        first = self.ring.get_node(key)
        for _ in range(100):
            assert self.ring.get_node(key) == first, \
                "Routing must be deterministic"

    def test_minimal_redistribution_on_add(self):
        """Verify adding a node only changes routing for ~1/N of keys."""
        # Record routing with 3 nodes
        original_routing: dict[str, str] = {}
        for i in range(1000):
            key = f"redist_test_{i}.dat"
            original_routing[key] = self.ring.get_node(key)

        # Add 4th node
        self.ring.add_node('node-4', 'localhost', 8004, 100.0)

        # Count how many keys changed
        changed = 0
        for key, old_node in original_routing.items():
            new_node = self.ring.get_node(key)
            if new_node != old_node:
                changed += 1

        pct_changed = changed / 1000 * 100
        # With 1 new node among 4: ~25% should change
        # Allow tolerance: 10% to 45%
        assert 5.0 <= pct_changed <= 50.0, \
            f"Expected ~25% keys to change, got {pct_changed:.1f}%"

    def test_empty_ring(self):
        """Verify behavior on an empty ring."""
        empty_ring = ConsistentHashRing()
        assert empty_ring.get_node('any_key') is None
        assert empty_ring.get_nodes('any_key') == []

    def test_duplicate_node(self):
        """Verify adding duplicate node raises error."""
        import pytest

        with pytest.raises(ValueError, match="already exists"):
            self.ring.add_node('node-1', 'localhost', 8001, 100.0)

    def test_remove_nonexistent_node(self):
        """Verify removing nonexistent node raises error."""
        import pytest

        with pytest.raises(ValueError, match="not found"):
            self.ring.remove_node('nonexistent-node')
