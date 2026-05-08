# Consistent Hashing Distributed File System

A Python demo of a distributed file system using consistent hashing for data placement in a distributed storage environment.

## Architecture
- **Consistent Hash Ring** with virtual nodes for balanced distribution
- **Simulated Storage Nodes** with capacity tracking
- **Automatic Data Migration** on node addition/removal
- **Pure Standard Library** — no external dependencies

## Project Structure
```
src/
├── consistent_hash.py    # Hash ring with virtual nodes
├── storage_node.py       # Simulated storage machine
├── distributed_fs.py     # Distributed file system
└── cli.py                # Interactive command-line
```

## Key Commands
- `python src/cli.py` — start interactive CLI
- `python -m pytest tests/ -v` — run test suite

## Code Style
- Python 3.10+, type hints on all public functions
- Pure stdlib only (hashlib, bisect, argparse, json)
- 4-space indentation
