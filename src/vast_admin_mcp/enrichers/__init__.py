"""Named enrichers for YAML-driven list commands.

Enrichers run after API joins / per-row endpoints and before field
transformation. They may expand rows (e.g. one protected path → many streams)
and attach computed columns that YAML alone cannot express.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from .data_protection import enrich_data_protection

EnricherFn = Callable[..., List[Dict[str, Any]]]

ENRICHERS: Dict[str, EnricherFn] = {
    "data_protection": enrich_data_protection,
}


def get_enricher(name: str) -> Optional[EnricherFn]:
    """Return enricher callable by YAML name, or None if unknown."""
    return ENRICHERS.get(name)


def list_enricher_names() -> List[str]:
    return sorted(ENRICHERS.keys())
