"""Shared bounded database batch operations for Silver."""

BATCH_SIZE = 500


def executemany_batched(cursor, statement, rows, batch_size=BATCH_SIZE):
    """Execute bind rows in bounded chunks without committing between chunks."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    for start in range(0, len(rows), batch_size):
        cursor.executemany(statement, rows[start:start + batch_size])
