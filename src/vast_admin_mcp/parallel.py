"""Thread-pool helpers for parallel VAST list API work.

Used to run independent cluster queries and per-row enrichments concurrently.
Workers are capped so we do not overwhelm VMS or open unbounded connections.
Defaults come from ``config`` (``VAST_ADMIN_MCP_*_WORKERS`` env overrides).
"""

from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, Iterable, List, Optional, Sequence, TypeVar

from .config import (
    API_PARALLEL_CLUSTER_WORKERS,
    API_PARALLEL_ENDPOINT_WORKERS,
    API_PARALLEL_ROW_WORKERS,
)

T = TypeVar('T')
R = TypeVar('R')


def _workers(env_name: str, configured: int) -> int:
    """Prefer live env override so operators can tune without restarting imports mid-process."""
    import os
    raw = os.environ.get(env_name)
    if raw is not None and str(raw).strip() != '':
        try:
            return max(1, int(raw))
        except ValueError:
            logging.warning(f"Invalid {env_name}={raw!r}; using {configured}")
    return max(1, int(configured))


def cluster_workers() -> int:
    return _workers('VAST_ADMIN_MCP_CLUSTER_WORKERS', API_PARALLEL_CLUSTER_WORKERS)


def row_workers() -> int:
    return _workers('VAST_ADMIN_MCP_ROW_WORKERS', API_PARALLEL_ROW_WORKERS)


def endpoint_workers() -> int:
    return _workers('VAST_ADMIN_MCP_ENDPOINT_WORKERS', API_PARALLEL_ENDPOINT_WORKERS)


def map_parallel(
    items: Sequence[T],
    fn: Callable[[T], R],
    *,
    max_workers: int,
    label: str = 'parallel',
) -> List[R]:
    """Apply ``fn`` to each item, preserving input order.

    With 0/1 items or ``max_workers <= 1``, runs serially (same order, no pool overhead).
    Exceptions from ``fn`` propagate after cancelling outstanding work.
    """
    n = len(items)
    if n == 0:
        return []
    if n == 1 or max_workers <= 1:
        return [fn(item) for item in items]

    workers = min(max_workers, n)
    started = time.perf_counter()
    results: List[Optional[R]] = [None] * n
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix=f'vast-{label}') as pool:
        futures = {pool.submit(fn, item): idx for idx, item in enumerate(items)}
        for future in as_completed(futures):
            idx = futures[future]
            results[idx] = future.result()
    elapsed = time.perf_counter() - started
    logging.info(
        f"Parallel {label}: {n} tasks with {workers} workers in {elapsed:.2f}s"
    )
    return results  # type: ignore[return-value]


def gather_lists_parallel(
    items: Sequence[T],
    fn: Callable[[T], Iterable[R]],
    *,
    max_workers: int,
    label: str = 'parallel',
) -> List[R]:
    """Like ``map_parallel``, but each call returns an iterable that is concatenated in order."""
    parts = map_parallel(items, fn, max_workers=max_workers, label=label)
    combined: List[R] = []
    for part in parts:
        if part:
            combined.extend(part)
    return combined
