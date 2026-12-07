"""Batch ID generation."""
import uuid
from datetime import datetime


def generate_batch_id():
    """Unique per execution, e.g. BATCH_20261207_111600_a1b2c3d4."""
    return f"BATCH_{datetime.now():%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:8]}"
