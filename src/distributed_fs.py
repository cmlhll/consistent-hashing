"""
Distributed File System using Consistent Hashing.

Manages a set of storage nodes, routes files to the correct node
via the consistent hash ring, and handles data migration during
node addition/removal.
"""

from src.consistent_hash import ConsistentHashRing
from src.storage_node import StorageNode


class DistributedFileSystem:
    """A distributed file system backed by a consistent hash ring.

    Files are automatically routed to the responsible storage node
    based on filename hashing. Supports dynamic node addition/removal
    with automatic data migration.
    """

    def __init__(self) -> None:
        self.ring = ConsistentHashRing(virtual_nodes=150)
        self.nodes: dict[str, StorageNode] = {}
        self._create_default_nodes()

    def _create_default_nodes(self) -> None:
        """Create 3 default storage nodes."""
        defaults = [
            ('node-1', 'localhost', 8001, 100.0),
            ('node-2', 'localhost', 8002, 100.0),
            ('node-3', 'localhost', 8003, 100.0),
        ]
        for node_id, host, port, capacity in defaults:
            self.nodes[node_id] = StorageNode(node_id, host, port, capacity)
            self.ring.add_node(node_id, host, port, capacity)

    def put(self, filename: str, content: bytes) -> bool:
        """Store a file on the responsible node. Returns True on success."""
        node_id = self.ring.get_node(filename)
        if node_id is None:
            raise RuntimeError("No nodes available on the ring.")
        node = self.nodes[node_id]
        return node.put(filename, content)

    def get(self, filename: str) -> bytes | None:
        """Retrieve file content from the responsible node."""
        node_id = self.ring.get_node(filename)
        if node_id is None:
            return None
        node = self.nodes[node_id]
        return node.get(filename)

    def delete(self, filename: str) -> bool:
        """Delete a file from the responsible node."""
        node_id = self.ring.get_node(filename)
        if node_id is None:
            return False
        node = self.nodes[node_id]
        return node.delete(filename)

    def list_all_files(self) -> list[tuple[str, str]]:
        """Return list of (filename, node_id) for all stored files."""
        result: list[tuple[str, str]] = []
        for node_id, node in self.nodes.items():
            for fname in node.list_files():
                result.append((fname, node_id))
        return sorted(result, key=lambda x: x[0])

    def add_node(self, node_id: str, host: str = 'localhost',
                 port: int = 8000, capacity_gb: float = 100.0) -> str:
        """Add a new storage node and migrate affected files.

        Returns a message describing what happened.
        """
        if node_id in self.nodes:
            return f"Node '{node_id}' already exists."

        # Collect files that would have been routed differently before
        # by checking each existing file's target node
        affected: list[tuple[str, bytes, str]] = []
        for existing_id, node in list(self.nodes.items()):
            for fname in node.list_files():
                # After adding, this file belongs to the new node?
                target = self.ring.get_node(fname)
                if target == node_id:
                    # Temporarily check pre-add routing
                    pass

        # Actually, the clean approach: record routing BEFORE adding,
        # then migrate after adding.
        old_routing: dict[str, str] = {}
        for nid, node in self.nodes.items():
            for fname in node.list_files():
                old_routing[fname] = nid

        # Add the new node
        self.nodes[node_id] = StorageNode(node_id, host, port, capacity_gb)
        self.ring.add_node(node_id, host, port, capacity_gb)

        # Migrate files that now belong to the new node
        migrated = 0
        for fname, old_node_id in old_routing.items():
            new_node_id = self.ring.get_node(fname)
            if new_node_id == node_id:
                content = self.nodes[old_node_id].get(fname)
                if content is not None:
                    self.nodes[old_node_id].delete(fname)
                    self.nodes[node_id].put(fname, content)
                    migrated += 1

        return (f"Added node '{node_id}' ({host}:{port}, {capacity_gb}GB). "
                f"Migrated {migrated} files.")

    def remove_node(self, node_id: str) -> str:
        """Remove a storage node and migrate its files to remaining nodes.

        Returns a message describing what happened.
        """
        if node_id not in self.nodes:
            return f"Node '{node_id}' not found."

        node = self.nodes[node_id]
        if len(self.nodes) <= 1:
            return "Cannot remove the last remaining node."

        # Collect all files from the node being removed
        files_to_migrate: list[tuple[str, bytes]] = []
        for fname in node.list_files():
            content = node.get(fname)
            if content is not None:
                files_to_migrate.append((fname, content))

        # Remove from ring first (so routing changes)
        self.ring.remove_node(node_id)

        # Now re-route and migrate files to their new owners
        failed = 0
        migrated = 0
        for fname, content in files_to_migrate:
            new_node_id = self.ring.get_node(fname)
            if new_node_id and new_node_id != node_id:
                if self.nodes[new_node_id].put(fname, content):
                    migrated += 1
                else:
                    failed += 1
            else:
                failed += 1

        # Remove the node from the node dict
        del self.nodes[node_id]

        msg = (f"Removed node '{node_id}'. "
               f"Migrated {migrated} files.")
        if failed > 0:
            msg += f" {failed} files could not be migrated (capacity)."
        return msg

    def get_node_distribution(self) -> dict[str, dict]:
        """Return node_id -> usage info for all nodes."""
        return {nid: node.get_usage() for nid, node in self.nodes.items()}

    def print_status(self) -> str:
        """Return formatted node status table."""
        lines = ["\n=== Node Status ==="]
        lines.append(f"{'Node ID':<10} {'Address':<18} {'Files':<8} "
                     f"{'Used':<10} {'Capacity':<10} {'Usage':<8}")
        lines.append("-" * 64)
        for node_id in sorted(self.nodes.keys()):
            node = self.nodes[node_id]
            usage = node.get_usage()
            lines.append(
                f"{node_id:<10} {node.address:<18} "
                f"{usage['file_count']:<8} "
                f"{usage['used_gb']:<8.4f}GB "
                f"{usage['total_gb']:<8.2f}GB "
                f"{usage['usage_percent']:<7.2f}%"
            )
        lines.append(f"\nTotal nodes: {len(self.nodes)} | "
                     f"Total files: {len(self.list_all_files())}")
        return '\n'.join(lines)

    def print_distribution(self) -> str:
        """Return formatted file distribution per node."""
        lines = ["\n=== File Distribution ==="]
        for node_id in sorted(self.nodes.keys()):
            node = self.nodes[node_id]
            files = node.list_files()
            lines.append(f"\n{node_id} ({len(files)} files):")
            if files:
                for fname in files:
                    size = len(node.get(fname) or b'')
                    lines.append(f"  ├── {fname} ({size} bytes)")
            else:
                lines.append("  └── (empty)")
        return '\n'.join(lines)
