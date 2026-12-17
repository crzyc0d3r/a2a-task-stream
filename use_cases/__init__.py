"""Practical offline use cases exercising the A2A task stream client and reducer."""
from __future__ import annotations

from typing import Any

from . import (
    federated_gateway_dispatch,
    multi_artifact_stream_recovery,
    paused_approval_workflow,
)
from ._transport import require_int

USE_CASE_MODULES = (
    multi_artifact_stream_recovery,
    paused_approval_workflow,
    federated_gateway_dispatch,
)

USE_CASES_BY_SLUG = {mod.SLUG: mod for mod in USE_CASE_MODULES}


def run_all(*, seed: int = 42, slugs: list[str] | None = None) -> dict[str, Any]:
    """Execute all (or selected) practical use cases and return a structured payload."""
    seed = require_int(seed, "seed")
    if slugs is None:
        selected = list(USE_CASE_MODULES)
    else:
        selected = []
        for slug in slugs:
            if slug not in USE_CASES_BY_SLUG:
                raise ValueError(
                    f"Unknown use case slug {slug!r}; valid slugs: {sorted(USE_CASES_BY_SLUG)}"
                )
            selected.append(USE_CASES_BY_SLUG[slug])

    return {"use_cases": [mod.run_use_case(seed=seed) for mod in selected]}


__all__ = [
    "USE_CASE_MODULES",
    "USE_CASES_BY_SLUG",
    "federated_gateway_dispatch",
    "multi_artifact_stream_recovery",
    "paused_approval_workflow",
    "run_all",
]
