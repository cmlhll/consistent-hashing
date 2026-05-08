"""
Interactive CLI for the Consistent Hashing Distributed File System.

Provides a command-line interface for file operations, node management,
and system monitoring.
"""

import sys
import os

# Ensure the project root is on the path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.distributed_fs import DistributedFileSystem


LOREM_WORDS = [
    'lorem', 'ipsum', 'dolor', 'sit', 'amet', 'consectetur',
    'adipiscing', 'elit', 'sed', 'do', 'eiusmod', 'tempor',
    'incididunt', 'ut', 'labore', 'et', 'dolore', 'magna',
    'aliqua', 'ut', 'enim', 'ad', 'minim', 'veniam',
    'quis', 'nostrud', 'exercitation', 'ullamco', 'laboris',
    'nisi', 'ut', 'aliquip', 'ex', 'ea', 'commodo', 'consequat',
]


def generate_content(filename: str) -> tuple[str, bytes]:
    """Generate dummy file content based on the filename."""
    import random
    rng = random.Random(filename)
    size = rng.randint(50, 500)
    words = [rng.choice(LOREM_WORDS) for _ in range(size)]
    content = ' '.join(words)
    return filename, content.encode('utf-8')


def print_header():
    """Print the welcome banner."""
    print("=" * 60)
    print("  一致性哈希分布式文件系统 (Consistent Hashing DFS)")
    print("=" * 60)
    print("Available commands:")
    print("  put <filename> [content]   - Upload a file")
    print("  get <filename>             - Download a file")
    print("  delete <filename>          - Delete a file")
    print("  list                       - List all files")
    print("  add_node <id> <host> <port> <cap_gb> - Add storage node")
    print("  remove_node <node_id>      - Remove storage node")
    print("  status                     - Show node status")
    print("  distribution               - Show file distribution")
    print("  exit                       - Exit")
    print("=" * 60)


def main():
    dfs = DistributedFileSystem()
    print_header()

    # Show initial status
    print(dfs.print_status())

    while True:
        try:
            line = input("\ndfs> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            break

        if not line:
            continue

        parts = line.split()
        cmd = parts[0].lower()

        if cmd == 'exit':
            print("Goodbye!")
            break

        elif cmd == 'put':
            if len(parts) < 2:
                print("Usage: put <filename> [content]")
                continue
            filename = parts[1]
            if len(parts) >= 3:
                content = ' '.join(parts[2:]).encode('utf-8')
            else:
                fname, content = generate_content(filename)
                print(f"  Generated dummy content ({len(content)} bytes)")

            success = dfs.put(filename, content)
            if success:
                node_id = dfs.ring.get_node(filename)
                print(f"  ✓ '{filename}' stored on {node_id} "
                      f"({len(content)} bytes)")
            else:
                print(f"  ✗ Failed to store '{filename}' (no space?)")

        elif cmd == 'get':
            if len(parts) < 2:
                print("Usage: get <filename>")
                continue
            filename = parts[1]
            content = dfs.get(filename)
            if content is not None:
                preview = content[:80]
                print(f"  ✓ '{filename}' retrieved "
                      f"({len(content)} bytes)")
                print(f"  Preview: {preview.decode('utf-8', errors='replace')}...")
            else:
                print(f"  ✗ '{filename}' not found")

        elif cmd == 'delete':
            if len(parts) < 2:
                print("Usage: delete <filename>")
                continue
            filename = parts[1]
            if dfs.delete(filename):
                print(f"  ✓ '{filename}' deleted")
            else:
                print(f"  ✗ '{filename}' not found")

        elif cmd == 'list':
            files = dfs.list_all_files()
            if not files:
                print("  (no files stored)")
            else:
                print(f"\n  {'Filename':<30} {'Node':<12} {'Size':<10}")
                print("  " + "-" * 52)
                for fname, node_id in files:
                    content = dfs.nodes[node_id].get(fname) if node_id in dfs.nodes else None
                    size = len(content) if content else 0
                    print(f"  {fname:<30} {node_id:<12} {size:<10}")

        elif cmd == 'add_node':
            if len(parts) < 5:
                print("Usage: add_node <node_id> <host> <port> <capacity_gb>")
                continue
            node_id = parts[1]
            host = parts[2]
            try:
                port = int(parts[3])
                capacity_gb = float(parts[4])
            except ValueError:
                print("Error: port must be integer, capacity must be number")
                continue
            msg = dfs.add_node(node_id, host, port, capacity_gb)
            print(f"  {msg}")

        elif cmd == 'remove_node':
            if len(parts) < 2:
                print("Usage: remove_node <node_id>")
                continue
            node_id = parts[1]
            msg = dfs.remove_node(node_id)
            print(f"  {msg}")

        elif cmd == 'status':
            print(dfs.print_status())

        elif cmd == 'distribution':
            print(dfs.print_distribution())

        else:
            print(f"Unknown command: '{cmd}'. Type status, list, or exit.")


if __name__ == '__main__':
    main()
