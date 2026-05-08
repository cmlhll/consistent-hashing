"""
Simulated storage node representing a machine in the distributed file system.

Each StorageNode can store files in memory, track capacity usage,
and report its status.
"""

from typing import Optional


class StorageNode:
    """Simulates a storage machine in the distributed system.

    Files are stored in an internal dict (in-memory simulation).
    Capacity is tracked in bytes for accurate usage reporting.
    """

    def __init__(self, node_id: str, host: str = 'localhost',
                 port: int = 8000, capacity_gb: float = 100.0) -> None:
        self.node_id: str = node_id
        self.host: str = host
        self.port: int = port
        self.capacity_bytes: int = int(capacity_gb * (1024 ** 3))
        self.files: dict[str, bytes] = {}
        self.used_space: int = 0

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def available_bytes(self) -> int:
        return self.capacity_bytes - self.used_space

    @property
    def usage_percent(self) -> float:
        if self.capacity_bytes == 0:
            return 0.0
        return round(self.used_space / self.capacity_bytes * 100, 2)

    def put(self, filename: str, content: bytes) -> bool:
        """Store a file on this node. Returns True on success."""
        content_bytes = bytes(content) if not isinstance(content, bytes) else content

        if len(content_bytes) > self.available_bytes:
            return False  # Not enough space

        # If file exists, subtract old size first
        if filename in self.files:
            self.used_space -= len(self.files[filename])

        self.files[filename] = content_bytes
        self.used_space += len(content_bytes)
        return True

    def get(self, filename: str) -> Optional[bytes]:
        """Retrieve file content. Returns None if not found."""
        return self.files.get(filename)

    def delete(self, filename: str) -> bool:
        """Delete a file. Returns True if deleted, False if not found."""
        if filename in self.files:
            self.used_space -= len(self.files[filename])
            del self.files[filename]
            return True
        return False

    def list_files(self) -> list[str]:
        """Return sorted list of stored filenames."""
        return sorted(self.files.keys())

    def get_usage(self) -> dict:
        """Return dict with usage statistics."""
        return {
            'node_id': self.node_id,
            'address': self.address,
            'used_gb': round(self.used_space / (1024 ** 3), 4),
            'total_gb': round(self.capacity_bytes / (1024 ** 3), 2),
            'usage_percent': self.usage_percent,
            'file_count': len(self.files),
        }

    def node_info(self) -> dict:
        """Return dict with node metadata."""
        return {
            'node_id': self.node_id,
            'host': self.host,
            'port': self.port,
            'capacity_gb': round(self.capacity_bytes / (1024 ** 3), 2),
        }

    def __repr__(self) -> str:
        return (f"StorageNode({self.node_id} @ {self.address}, "
                f"{len(self.files)} files, {self.usage_percent}% used)")
