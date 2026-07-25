import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from scripts import generate_dataset


def test_generate_queries_produces_unique_positive_counts():
    rows = generate_dataset.generate_queries()
    assert len(rows) > 1000
    queries = [q for q, _ in rows]
    assert len(queries) == len(set(queries))
    assert all(isinstance(cnt, int) and cnt >= 1 for _, cnt in rows)
