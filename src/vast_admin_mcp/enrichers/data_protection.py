"""Data-protection list enricher (stream-centric + optional sync-stats).

Ports the essential listing math from vapy ``ppaths`` / ``streams list``:
multistream expansion, standby coverage, and optional RPO / Transfer /
Duration / Sync Stats from restore points. Peer-VMS backfill, summary
matrices, verbose RP tables, and SSH ppath-version are intentionally omitted.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from ..client import call_vast_api

RP_AVG_SAMPLES = 10
STREAM_NAME_IN_CHUNK = 100
STANDBY_WAIT_STATE = "waiting for a standby stream"
RESTORE_POINT_FIELDS = (
    "id,name,stream_name,state,created,progress_promil,is_local,"
    "upload_start_time,upload_finish_time,"
    "physical_size,physical_backlog,logical_size,logical_backlog,"
    "network_bw_per_sec"
)
_RP_POINT_RE = re.compile(r"\(point\s+(\d+)\)", re.IGNORECASE)
_STEADY_PPATH_STATES = frozenset({"active", "ok", "idle", ""})
_GOOD_MEMBER_STATES = frozenset({"joined", "connected", "active"})


def enrich_data_protection(
    rows: List[Dict[str, Any]],
    cli_args: Dict[str, Any],
    client: Any,
    cluster: Optional[str] = None,
    *,
    whitelist: Optional[Dict[str, List[str]]] = None,
) -> List[Dict[str, Any]]:
    """Expand protected paths into stream-centric rows; optionally add sync stats."""
    want_sync = _truthy(cli_args.get("sync_stats"))
    local_cluster = _norm(cli_args.get("cluster") or cluster) or "-"

    remote_targets = _fetch_remote_targets(client, whitelist)
    latest: Dict[str, dict] = {}
    completed: Dict[str, dict] = {}
    history: Dict[str, List[dict]] = {}

    if want_sync:
        needed = _collect_stream_names(rows)
        latest, completed, history, _initial = fetch_restore_point_indexes(
            client, needed, whitelist=whitelist
        )
        stream_details = _index_replication_streams(client, whitelist)
        apply_stream_detail_fallbacks(latest, stream_details)

    out: List[Dict[str, Any]] = []
    for ppath in rows:
        if not isinstance(ppath, dict):
            continue
        out.extend(
            build_stream_rows_for_ppath(
                ppath,
                local_cluster=local_cluster,
                remote_targets=remote_targets,
                latest_by_stream=latest,
                completed_by_stream=completed,
                completed_history=history,
                include_sync_stats=want_sync,
            )
        )
    return out


def build_stream_rows_for_ppath(
    ppath: Dict[str, Any],
    *,
    local_cluster: str,
    remote_targets: Dict[str, str],
    latest_by_stream: Dict[str, dict],
    completed_by_stream: Dict[str, dict],
    completed_history: Dict[str, List[dict]],
    include_sync_stats: bool,
) -> List[Dict[str, Any]]:
    """Build one or more stream-centric rows for a protected path."""
    ppath_name = ppath.get("name") or ""
    streams = replication_streams(ppath)
    stream_count = str(len(streams))
    stby = stby_streams_status(ppath)
    source = source_cluster(ppath, remote_targets, local_cluster)
    sync_interval = format_sync_interval(ppath)
    blank_sync = {
        "transfer": "-",
        "rpo": "-",
        "sync_interval": sync_interval if include_sync_stats else "-",
        "duration": "-",
        "sync_stats": "-",
    }

    if not streams:
        row = _base_row(
            ppath,
            stream=None,
            stream_count=stream_count,
            stby=stby,
            source=source,
        )
        if include_sync_stats:
            row.update(blank_sync)
            row["sync_interval"] = sync_interval
        else:
            row.update({k: "-" for k in blank_sync})
        return [row]

    rows: List[Dict[str, Any]] = []
    for stream in sorted(streams, key=lambda s: str(s.get("name") or "").lower()):
        row = _base_row(
            ppath,
            stream=stream,
            stream_count=stream_count,
            stby=stby,
            source=source,
        )
        if include_sync_stats:
            transfer = ppath_transfer_status(stream, ppath, latest_by_stream)
            stats = sync_stats_for_stream(stream.get("name"), completed_history)
            if is_destination_like_role(stream.get("role") or ""):
                stats = annotate_sync_stats_failover_eta(stats, ppath)
            row.update(
                {
                    "transfer": transfer,
                    "rpo": rpo_display_for_stream(stream, ppath, completed_by_stream),
                    "sync_interval": sync_interval,
                    "duration": duration_for_stream(
                        stream.get("name"), latest_by_stream, completed_by_stream
                    ),
                    "sync_stats": stats,
                }
            )
        else:
            row.update({k: "-" for k in blank_sync})
        rows.append(row)
    return rows


def _base_row(
    ppath: Dict[str, Any],
    *,
    stream: Optional[Dict[str, Any]],
    stream_count: str,
    stby: str,
    source: str,
) -> Dict[str, Any]:
    """Flat inventory fields shared by every stream row."""
    # Start from a shallow copy so filters that look at raw keys still work,
    # then overwrite with stream-centric display fields.
    row = dict(ppath)
    if stream is None:
        role = local_role(ppath)
        caps = ppath_capability(ppath)
        row.update(
            {
                "stream": "-",
                "peer_cluster_name": "-",
                "role": role or "Local",
                "capabilities": caps or "-",
                "state": _dash(ppath.get("state")),
                "health": _dash(ppath.get("health")),
                "enabled": _dash(ppath.get("enabled")),
                "protection_policy_name": _dash(ppath.get("protection_policy_name")),
                "remote_path": "-",
                "remote_role": "-",
                "target_exported_dir": "-",
            }
        )
    else:
        row.update(
            {
                "stream": _dash(stream.get("name")),
                "peer_cluster_name": _dash(stream_peer_name(stream, ppath)),
                "role": _dash(stream.get("role") or local_role(ppath)),
                "capabilities": _dash(stream_capability(stream, ppath)),
                "state": _dash(stream.get("state") or ppath.get("state")),
                "health": _dash(stream.get("health") or ppath.get("health")),
                "enabled": _dash(
                    stream.get("enabled")
                    if stream.get("enabled") is not None
                    else ppath.get("enabled")
                ),
                "protection_policy_name": _dash(
                    stream.get("protection_policy_name")
                    or ppath.get("protection_policy_name")
                ),
                "remote_path": format_remote_path(stream, ppath),
                "remote_role": _dash(stream.get("remote_role")),
                "target_exported_dir": _dash(
                    stream.get("target_exported_dir")
                    or (
                        ppath.get("bucket_name")
                        if is_cloud_replication_stream(stream, ppath)
                        else None
                    )
                ),
            }
        )
    # Nested remote_tenant used by older YAML; keep a simple string for compose.
    remote_tenant = None
    if stream:
        remote_tenant = (
            stream.get("remote_tenant_name")
            or ppath.get("remote_tenant_name")
            or ppath.get("tenant_name")
        )
    row["remote_tenant"] = {"name": remote_tenant} if remote_tenant else {"name": ""}
    row["streams"] = stream_count
    row["stby_streams"] = stby
    row["source"] = source
    return row


# ---------------------------------------------------------------------------
# Restore-point indexing
# ---------------------------------------------------------------------------


def fetch_restore_point_indexes(
    client: Any,
    needed_streams: Set[str],
    *,
    whitelist: Optional[Dict[str, List[str]]] = None,
    avg_samples: int = RP_AVG_SAMPLES,
    page_size: int = 1000,
) -> Tuple[Dict[str, dict], Dict[str, dict], Dict[str, List[dict]], int]:
    """Return (latest, completed, completed_history, initial_excluded)."""
    needed = {str(s) for s in (needed_streams or ()) if s}
    if not needed:
        return {}, {}, {}, 0
    if whitelist is not None and "replicationrestorepoints" not in whitelist:
        logging.warning(
            "replicationrestorepoints not whitelisted; skipping sync-stats RP fetch"
        )
        return {}, {}, {}, 0

    if len(needed) > STREAM_NAME_IN_CHUNK:
        names = sorted(needed)
        latest: Dict[str, dict] = {}
        completed: Dict[str, dict] = {}
        history: Dict[str, List[dict]] = {}
        initial_excluded = 0
        for i in range(0, len(names), STREAM_NAME_IN_CHUNK):
            chunk = set(names[i : i + STREAM_NAME_IN_CHUNK])
            l, c, h, init = _fetch_restore_point_indexes_once(
                client, chunk, avg_samples=avg_samples, page_size=page_size
            )
            initial_excluded += init
            for key, rp in l.items():
                prev = latest.get(key)
                if prev is None or _rp_created_key(rp) > _rp_created_key(prev):
                    latest[key] = rp
            for key, rp in c.items():
                prev = completed.get(key)
                if prev is None or _rp_created_key(rp) > _rp_created_key(prev):
                    completed[key] = rp
            for key, samples in h.items():
                merged = history.setdefault(key, [])
                seen = {s.get("id") for s in merged if s.get("id") is not None}
                for rp in samples:
                    rp_id = rp.get("id")
                    if rp_id is not None and rp_id in seen:
                        continue
                    if rp_id is not None:
                        seen.add(rp_id)
                    merged.append(rp)
                merged.sort(key=_rp_created_key, reverse=True)
                del merged[avg_samples:]
        return latest, completed, history, initial_excluded

    return _fetch_restore_point_indexes_once(
        client, needed, avg_samples=avg_samples, page_size=page_size
    )


def _fetch_restore_point_indexes_once(
    client: Any,
    needed: Set[str],
    *,
    avg_samples: int = RP_AVG_SAMPLES,
    page_size: int = 1000,
) -> Tuple[Dict[str, dict], Dict[str, dict], Dict[str, List[dict]], int]:
    latest: Dict[str, dict] = {}
    completed: Dict[str, dict] = {}
    history: Dict[str, List[dict]] = {}
    initial_excluded = 0
    sample_cap = max(1, int(avg_samples))
    params: Dict[str, Any] = {
        "page_size": page_size,
        "page": 1,
        "ordering": "-created",
        "fields": RESTORE_POINT_FIELDS,
    }
    if needed:
        params["stream__name__in"] = ",".join(sorted(needed))

    per_stream_budget = sample_cap
    max_pages = max(
        5, (per_stream_budget * 3 * max(len(needed), 1) + page_size - 1) // page_size + 5
    )

    pages = 0
    endpoint = _endpoint(client, "replicationrestorepoints")
    while True:
        try:
            result = endpoint.get(**params)
        except Exception as exc:
            logging.warning("replicationrestorepoints fetch failed: %s", exc)
            break

        if isinstance(result, dict) and "results" in result:
            batch = result.get("results") or []
            has_next = bool(result.get("next"))
        elif isinstance(result, list):
            batch = result
            has_next = False
        else:
            break

        pages += 1
        for rp in batch:
            if not isinstance(rp, dict):
                continue
            stream_name = rp.get("stream_name")
            if not stream_name:
                continue
            key = str(stream_name)
            if needed and key not in needed:
                continue
            prev = latest.get(key)
            if prev is None or _rp_created_key(rp) > _rp_created_key(prev):
                latest[key] = rp

            if _is_complete_rp(rp):
                prev_c = completed.get(key)
                if prev_c is None or _rp_created_key(rp) > _rp_created_key(prev_c):
                    completed[key] = rp
                if is_initial_copy_rp(rp):
                    initial_excluded += 1
                    continue
                samples = history.setdefault(key, [])
                if len(samples) < sample_cap:
                    rp_id = rp.get("id")
                    if rp_id is None or all(s.get("id") != rp_id for s in samples):
                        samples.append(rp)

        if needed and needed <= latest.keys():
            if all(len(history.get(s, [])) >= sample_cap for s in needed):
                break
        if not has_next:
            break
        if pages >= max_pages:
            break
        params["page"] = int(params["page"]) + 1

    return latest, completed, history, initial_excluded


# ---------------------------------------------------------------------------
# Sync metrics
# ---------------------------------------------------------------------------


def rpo_for_stream(
    stream_name: Optional[str], completed_by_stream: Dict[str, dict]
) -> str:
    if not stream_name:
        return "-"
    rp = completed_by_stream.get(str(stream_name))
    if not rp:
        return "-"
    when = rp_completion_time(rp)
    if when is None:
        return "-"
    return format_ago(when)


def rpo_display_for_stream(
    stream: dict,
    ppath: dict,
    completed_by_stream: Dict[str, dict],
) -> str:
    if stream_shows_in_sync(stream, ppath):
        return "0"
    return rpo_for_stream(stream.get("name"), completed_by_stream)


def duration_for_stream(
    stream_name: Optional[str],
    latest_by_stream: Dict[str, dict],
    completed_by_stream: Dict[str, dict],
) -> str:
    if not stream_name:
        return "-"
    key = str(stream_name)
    latest = latest_by_stream.get(key)
    if latest and not rp_is_complete(latest):
        return rp_elapsed_since_start(latest)
    completed = completed_by_stream.get(key)
    if not completed:
        return "-"
    return rp_upload_duration(completed)


def sync_stats_for_stream(
    stream_name: Optional[str],
    completed_history: Dict[str, List[dict]],
) -> str:
    if not stream_name:
        return "-"
    samples = incremental_restore_points(completed_history.get(str(stream_name)) or [])
    durations: List[float] = []
    sizes: List[float] = []
    for rp in samples:
        dur, size = sync_sample_metrics(rp)
        if dur is not None:
            durations.append(dur)
        if size is not None:
            sizes.append(size)
    if not durations and not sizes:
        return "-"
    n = max(len(durations), len(sizes))
    parts: List[str] = []
    if durations:
        parts.append(format_duration(sum(durations) / len(durations)))
    if sizes:
        formatted = format_bytes(sum(sizes) / len(sizes))
        if formatted:
            parts.append(formatted)
    if not parts:
        return "-"
    return f"{' / '.join(parts)} ({n})"


def sync_sample_metrics(rp: dict) -> Tuple[Optional[float], Optional[float]]:
    return rp_upload_duration_secs(rp), rp_transfer_bytes(rp)


def transfer_status_for_stream(
    stream_name: Optional[str],
    ppath: dict,
    latest_by_stream: Dict[str, dict],
) -> Tuple[str, str]:
    rp = latest_by_stream.get(str(stream_name)) if stream_name else None
    ppath_upload_state = _norm(ppath.get("last_uploading_restore_point_state"))
    progress = progress_percent(rp)
    data = transfer_data_summary(rp)
    throughput = format_throughput(
        (rp or {}).get("network_bw_per_sec") if rp else None
    ) or format_throughput((rp or {}).get("bw") if rp else None)

    if rp:
        state = _norm(rp.get("state")).upper()
        promil_val = _to_float(rp.get("progress_promil"))
        complete = state in ("COMPLETE", "COMPLETED")
        if not complete and promil_val is not None:
            complete = progress_promil_as_percent(promil_val) >= 100.0
        if not complete:
            parts = ["Transferring"]
            if progress:
                parts.append(progress)
            if data:
                parts.append(f"({data})")
            if throughput:
                parts.append(throughput)
            return " ".join(parts), progress or "-"
        if state in ("COMPLETE", "COMPLETED") or complete:
            return "Idle", "-"
        label = state.title() if state else "Unknown"
        extras = []
        if progress and progress not in ("100%", "100.0%"):
            extras.append(progress)
        if data:
            extras.append(f"({data})")
        if throughput:
            extras.append(throughput)
        if extras:
            return f"{label} {' '.join(extras)}", progress or "-"
        return label, progress or "-"

    if ppath_upload_state.lower() == "idle":
        return "Idle", "-"
    if ppath_upload_state:
        return (
            _append_transfer_detail(ppath_upload_state, ppath_upload_data_summary(ppath)),
            "-",
        )
    return "-", "-"


def ppath_transfer_status(
    stream: dict, ppath: dict, latest_by_stream: Dict[str, dict]
) -> str:
    transfer, _progress = transfer_status_for_stream(
        stream.get("name"), ppath, latest_by_stream
    )
    if not is_transfer_active_status(transfer) and _norm(transfer).lower() in (
        "idle",
        "-",
        "",
    ):
        ppath_state = _norm(ppath.get("state") or ppath.get("protected_path_state"))
        if ppath_state.lower() not in _STEADY_PPATH_STATES:
            transfer = _append_transfer_detail(
                _transfer_ppath_state_label(ppath_state),
                ppath_upload_data_summary(ppath),
            )
    return annotate_transfer_status(transfer, stream, ppath)


def annotate_transfer_status(transfer: str, stream: dict, ppath: dict) -> str:
    if stream_shows_in_sync(stream, ppath):
        label = "In-Sync"
    else:
        label = transfer
    if stream_is_detached(stream):
        if label in ("", "-"):
            label = "Detached"
        elif not label.lower().endswith("(detached)"):
            label = f"{label} (detached)"
    if stream_is_disabled(stream, ppath):
        if label in ("", "-"):
            return "Disabled"
        if label.lower().endswith("(disabled)"):
            return label
        return f"{label} (disabled)"
    return label


def stream_shows_in_sync(stream: dict, ppath: dict) -> bool:
    return (
        stream_is_sync_replication(stream, ppath)
        and stream_state_is_active(stream, ppath)
        and stream_is_primary_sync_role(stream, ppath)
    )


# ---------------------------------------------------------------------------
# Multistream / standby
# ---------------------------------------------------------------------------


def replication_streams(ppath: dict) -> List[dict]:
    return [s for s in (ppath.get("replication_streams") or []) if isinstance(s, dict)]


def stby_streams_status(ppath: dict) -> str:
    if is_standalone_role(local_role(ppath)):
        return ""

    all_streams = replication_streams(ppath)
    streams = [s for s in all_streams if not stream_is_detached(s)]
    primary = [s for s in streams if not is_standby_role(s.get("role"))]
    standby = [s for s in streams if is_standby_role(s.get("role"))]
    members = ppath.get("members_info") or {}
    remote_members = [
        info
        for key, info in members.items()
        if str(key) != "current" and isinstance(info, dict)
    ]

    if len(primary) < 2 and len(remote_members) < 2:
        return ""

    if len(primary) >= 2:
        has = sum(1 for s in primary if not is_waiting_for_standby(s.get("state")))
        missing = sum(1 for s in primary if is_waiting_for_standby(s.get("state")))
        return _stby_streams_label(has, missing)

    has = len(standby)
    missing_keys: Set[str] = set()
    for stream in primary:
        if is_waiting_for_standby(stream.get("state")):
            missing_keys.add(
                f"stream:{stream.get('id') or stream.get('name') or id(stream)}"
            )
    for key, info in members.items():
        if isinstance(info, dict) and is_waiting_for_standby(info.get("state")):
            missing_keys.add(f"member:{key}")
    missing = len(missing_keys)
    if has == 0 and missing == 0:
        if all_streams and not streams:
            return "none"
        if remote_members and all(
            _norm(info.get("state")).lower() in _GOOD_MEMBER_STATES
            for info in remote_members
        ):
            return "full"
        return "none"
    return _stby_streams_label(has, missing)


def _stby_streams_label(has: int, missing: int) -> str:
    if has == 0 and missing == 0:
        return "none"
    if missing == 0:
        return "full"
    if has == 0:
        return "none"
    return "partial"


# ---------------------------------------------------------------------------
# Path / role / capability helpers
# ---------------------------------------------------------------------------


def format_remote_path(stream: dict, ppath: dict) -> str:
    peer = stream_peer_name(stream, ppath) or "-"
    if is_cloud_replication_stream(stream, ppath):
        bucket = (
            _norm(ppath.get("bucket_name"))
            or _norm(stream.get("target_exported_dir"))
            or "-"
        )
        return f"{bucket} @ {peer}"
    tenant = (
        stream.get("remote_tenant_name")
        or ppath.get("remote_tenant_name")
        or ppath.get("tenant_name")
        or "-"
    )
    path = stream.get("target_exported_dir") or ppath.get("source_dir") or "-"
    label = f"{tenant}:{path} @ {peer}"
    marker = remote_path_access_marker(stream, ppath)
    return f"{label}{marker}" if marker else label


def remote_path_access_marker(stream: dict, ppath: dict) -> str:
    if is_cloud_replication_stream(stream, ppath):
        return ""
    if not is_remote_destination_role(str(stream.get("remote_role") or "")):
        return ""
    cap = stream_capability(stream, ppath).upper()
    if cap == "ASYNC_REPLICATION":
        return " (RO)"
    if cap in ("SYNC_REPLICATION", "REPLICATION_AND_GN"):
        return " (RW)"
    return ""


def stream_peer_name(stream: dict, ppath: Optional[dict] = None) -> str:
    peer = _norm(stream.get("peer_cluster_name"))
    if peer:
        return peer
    peer = _norm(stream.get("replication_target_name"))
    if peer:
        return peer
    if ppath:
        return _norm(
            ppath.get("replication_target_name") or ppath.get("peer_cluster_name")
        )
    return ""


def stream_capability(stream: dict, ppath: dict) -> str:
    if is_cloud_replication_stream(stream, ppath):
        return "CLOUD_REPLICATION"
    return _norm(stream.get("capabilities") or ppath.get("capabilities"))


def ppath_capability(ppath: dict) -> str:
    if is_cloud_replication_ppath(ppath):
        return "CLOUD_REPLICATION"
    return _norm(ppath.get("capabilities"))


def is_cloud_replication_stream(stream: dict, ppath: Optional[dict] = None) -> bool:
    if stream.get("peer_cluster_name"):
        return False
    if stream.get("replication_target_name"):
        return True
    if ppath and ppath.get("bucket_name"):
        return True
    if (
        ppath
        and ppath.get("replication_target_name")
        and not stream.get("peer_cluster_name")
    ):
        return True
    return False


def is_cloud_replication_ppath(ppath: dict) -> bool:
    if ppath.get("bucket_name"):
        return True
    streams = replication_streams(ppath)
    if streams:
        return any(is_cloud_replication_stream(s, ppath) for s in streams)
    if ppath.get("vms_only") and ppath.get("replication_target_name"):
        return True
    return False


def local_role(ppath: dict) -> str:
    role = _norm(ppath.get("role"))
    if role:
        return role
    members = ppath.get("members_info") or {}
    current = members.get("current") or {}
    return _norm(current.get("role")) or "-"


def source_cluster(
    ppath: dict, remote_targets: Dict[str, str], local_cluster: str
) -> str:
    role = local_role(ppath)
    if is_standalone_role(role):
        return "-"
    if is_source_like_role(role):
        return local_cluster
    for peer, member_role in member_peer_rows(ppath, remote_targets):
        if is_source_like_role(member_role):
            return peer
    for stream in ppath.get("replication_streams") or []:
        if not isinstance(stream, dict):
            continue
        if is_source_like_role(stream.get("remote_role") or "") and stream.get(
            "peer_cluster_name"
        ):
            return str(stream.get("peer_cluster_name"))
    return "-"


def member_peer_rows(
    ppath: dict, remote_targets: Dict[str, str]
) -> List[Tuple[str, str]]:
    members = ppath.get("members_info") or {}
    rows: List[Tuple[str, str]] = []
    for key, info in members.items():
        if str(key) == "current" or not isinstance(info, dict):
            continue
        peer = remote_targets.get(str(key)) or str(key)
        rows.append((peer, _norm(info.get("role")) or "-"))
    rows.sort(key=lambda item: item[0].lower())
    return rows


def format_sync_interval(ppath: dict) -> str:
    raw = ppath.get("sync_interval")
    if raw in (None, ""):
        return "-"
    try:
        secs = int(raw)
    except (TypeError, ValueError):
        return "-"
    if secs <= 0:
        return "-"
    return format_duration(secs)


def annotate_sync_stats_failover_eta(stats: str, ppath: dict) -> str:
    eta = estimated_failover_duration(ppath)
    if not eta:
        return stats
    label = f"failover {eta}"
    if not stats or stats == "-":
        return label
    return f"{stats}; {label}"


def estimated_failover_duration(ppath: dict) -> Optional[str]:
    if not is_destination_like_role(local_role(ppath)):
        return None
    secs = _to_float(ppath.get("estimated_read_only_time"))
    if secs is None or secs < 0:
        return None
    return format_duration(secs)


# ---------------------------------------------------------------------------
# Role / state predicates
# ---------------------------------------------------------------------------


def _role_key(role: str) -> str:
    return _norm(role).lower().replace("_", " ").replace("-", " ")


def is_standalone_role(role: str) -> bool:
    key = _role_key(role)
    return key in ("standalone", "stand alone", "local")


def is_source_like_role(role: str) -> bool:
    key = _role_key(role)
    if key == "source":
        return True
    return "source" in key and "destination" not in key


def is_destination_like_role(role: str) -> bool:
    key = _role_key(role)
    if key == "destination":
        return True
    return "destination" in key and "source" not in key


def is_sync_secondary_role(role: str) -> bool:
    key = _role_key(role)
    return "secondary" in key and "sync" in key


def is_remote_destination_role(role: str) -> bool:
    return is_destination_like_role(role) or is_sync_secondary_role(role)


def is_standby_role(role: Any) -> bool:
    return "standby" in _role_key(str(role or ""))


def is_waiting_for_standby(state: Any) -> bool:
    return STANDBY_WAIT_STATE in _norm(state).lower()


def stream_is_detached(stream: dict) -> bool:
    return is_standalone_role(str(stream.get("remote_role") or ""))


def stream_is_disabled(stream: dict, ppath: dict) -> bool:
    enabled = stream.get("enabled")
    if enabled is None:
        enabled = ppath.get("enabled")
    return enabled is False


def stream_is_sync_replication(stream: dict, ppath: dict) -> bool:
    return stream_capability(stream, ppath).upper() == "SYNC_REPLICATION"


def stream_state_is_active(stream: dict, ppath: dict) -> bool:
    return _norm(stream.get("state") or ppath.get("state")).lower() == "active"


def stream_is_primary_sync_role(stream: dict, ppath: dict) -> bool:
    role = _norm(stream.get("role") or local_role(ppath))
    return _role_key(role) == "primary synchronous replication"


def is_transfer_active_status(status: str) -> bool:
    key = (status or "").strip().lower().replace("_", " ")
    if not key or key in ("-", "idle"):
        return False
    return (
        key.startswith("transferring")
        or key.startswith("uploading")
        or "in progress" in key
    )


# ---------------------------------------------------------------------------
# RP time / size helpers
# ---------------------------------------------------------------------------


def parse_api_time(value: Any) -> Optional[datetime]:
    if value in (None, ""):
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        for fmt in (
            "%Y-%m-%dT%H:%M:%S.%f",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
        ):
            try:
                dt = datetime.strptime(text.split("+")[0].split("Z")[0], fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def rp_completion_time(rp: dict) -> Optional[datetime]:
    for key in ("upload_finish_time", "created"):
        dt = parse_api_time(rp.get(key))
        if dt is not None and dt.year >= 2000:
            return dt
    return None


def format_duration(secs: float) -> str:
    total = int(secs)
    if total < 0:
        total = 0
    days, rem = divmod(total, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, seconds = divmod(rem, 60)
    parts: List[str] = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if seconds or not parts:
        parts.append(f"{seconds}s")
    return "".join(parts)


def format_ago(when: datetime, now: Optional[datetime] = None) -> str:
    now = now or datetime.now(timezone.utc)
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    delta = now - when.astimezone(timezone.utc)
    return f"{format_duration(delta.total_seconds())} ago"


def rp_point_number(rp: dict) -> Optional[int]:
    m = _RP_POINT_RE.search(str(rp.get("name") or ""))
    if not m:
        return None
    try:
        return int(m.group(1))
    except ValueError:
        return None


def is_initial_copy_rp(rp: dict) -> bool:
    point = rp_point_number(rp)
    if point == 1:
        return True
    name = str(rp.get("name") or "").lower()
    return "initial" in name and ("sync" in name or "copy" in name or "scan" in name)


def incremental_restore_points(samples: List[dict]) -> List[dict]:
    return [rp for rp in samples if not is_initial_copy_rp(rp)]


def rp_upload_duration_secs(rp: dict) -> Optional[float]:
    start = parse_api_time(rp.get("upload_start_time"))
    finish = parse_api_time(rp.get("upload_finish_time"))
    if start is None or finish is None:
        return None
    if start.year < 2000 or finish.year < 2000:
        return None
    secs = (finish - start).total_seconds()
    if secs < 0:
        return None
    return secs


def rp_upload_duration(rp: dict) -> str:
    secs = rp_upload_duration_secs(rp)
    if secs is None:
        return "-"
    return format_duration(secs)


def rp_transfer_bytes(rp: dict) -> Optional[float]:
    for key in ("physical_size", "logical_size"):
        n = _to_float(rp.get(key))
        if n is not None and n >= 0:
            return n
    return None


def rp_elapsed_since_start(rp: dict, now: Optional[datetime] = None) -> str:
    start = parse_api_time(rp.get("upload_start_time"))
    if start is None or start.year < 2000:
        start = parse_api_time(rp.get("created"))
    if start is None or start.year < 2000:
        return "-"
    now = now or datetime.now(timezone.utc)
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    secs = (now - start.astimezone(timezone.utc)).total_seconds()
    if secs < 0:
        secs = 0
    return format_duration(secs)


def rp_is_complete(rp: Optional[dict]) -> bool:
    if not rp:
        return False
    state = _norm(rp.get("state")).upper()
    if state in ("COMPLETE", "COMPLETED"):
        return True
    promil = _to_float(rp.get("progress_promil"))
    if promil is not None and progress_promil_as_percent(promil) >= 100.0:
        return True
    return False


def _is_complete_rp(rp: dict) -> bool:
    state = _norm(rp.get("state")).upper()
    return state in ("COMPLETE", "COMPLETED")


def _rp_created_key(rp: dict) -> Tuple[str, int]:
    return (str(rp.get("created") or ""), int(rp.get("id") or 0))


def _to_float(value: Any) -> Optional[float]:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def progress_promil_as_percent(promil: float) -> float:
    if promil > 100:
        return promil / 10.0
    return promil


def _rp_transfer_byte_pair(
    rp: Optional[dict],
) -> Tuple[Optional[float], Optional[float]]:
    if not rp:
        return None, None
    done = rp.get("physical_size")
    backlog = rp.get("physical_backlog")
    if done in (None, "") and backlog in (None, ""):
        done = rp.get("logical_size")
        backlog = rp.get("logical_backlog")
    return _to_float(done), _to_float(backlog)


def progress_percent(rp: Optional[dict]) -> Optional[str]:
    if not rp:
        return None
    done_n, backlog_n = _rp_transfer_byte_pair(rp)
    if done_n is not None and backlog_n is not None and (done_n + backlog_n) > 0:
        pct = 100.0 * done_n / (done_n + backlog_n)
        return f"{pct:.1f}%"
    promil = _to_float(rp.get("progress_promil"))
    if promil is None:
        return None
    pct = progress_promil_as_percent(promil)
    if pct <= 0:
        return None
    return f"{pct:g}%"


def format_bytes(num: Any) -> Optional[str]:
    if num in (None, ""):
        return None
    try:
        value = float(num)
    except (TypeError, ValueError):
        return None
    if value < 0:
        return None
    units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"]
    idx = 0
    while value >= 1024 and idx < len(units) - 1:
        value /= 1024
        idx += 1
    if idx == 0:
        return f"{int(value)}{units[idx]}"
    return f"{value:.1f}{units[idx]}"


def format_throughput(bps: Any) -> Optional[str]:
    n = _to_float(bps)
    if n is None or n <= 0:
        return None
    label = format_bytes(n)
    if not label:
        return None
    return f"{label}/s"


def transfer_data_summary(rp: Optional[dict]) -> Optional[str]:
    done_n, backlog_n = _rp_transfer_byte_pair(rp)
    has_done = done_n is not None and done_n > 0
    has_backlog = backlog_n is not None and backlog_n > 0
    if not has_done and not has_backlog:
        return None
    done_s = format_bytes(done_n if done_n is not None else 0)
    if done_n is not None and backlog_n is not None and backlog_n >= 0:
        total_s = format_bytes(done_n + backlog_n)
        if done_s and total_s:
            return f"{done_s}/{total_s}"
    if has_done and done_s:
        return f"{done_s} done"
    left_s = format_bytes(backlog_n)
    if left_s:
        return f"{left_s} left"
    return None


def ppath_upload_data_summary(ppath: dict) -> Optional[str]:
    done = ppath.get("last_uploading_restore_point_physical_size")
    if done in (None, ""):
        done = ppath.get("last_uploading_restore_point_logical_size")
    done_n = _to_float(done)
    if done_n is None or done_n <= 0:
        return None
    done_s = format_bytes(done_n)
    if not done_s:
        return None
    progress = _to_float(ppath.get("last_uploading_restore_point_progress"))
    if progress is not None and progress > 0:
        pct = progress_promil_as_percent(progress)
        return f"{pct:g}% {done_s} done"
    return f"{done_s} done"


def _append_transfer_detail(label: str, detail: Optional[str]) -> str:
    if not detail or not label or label == "-":
        return label
    if "(" in label:
        return label
    return f"{label} ({detail})"


def _transfer_ppath_state_label(state: str) -> str:
    return "_".join(_norm(state).split()).upper()


def rp_has_transfer_metrics(rp: Optional[dict]) -> bool:
    return bool(progress_percent(rp) or transfer_data_summary(rp))


def rp_from_stream_detail(detail: Optional[dict]) -> Optional[dict]:
    if not detail:
        return None
    state = _norm(detail.get("last_uploading_restore_point_state"))
    phys = _to_float(detail.get("last_uploading_restore_point_physical_size")) or 0.0
    logical = _to_float(detail.get("last_uploading_restore_point_logical_size")) or 0.0
    prog = _to_float(detail.get("last_uploading_restore_point_progress"))
    if prog is None or prog == 0:
        prog = _to_float(detail.get("progress"))
    bw = _to_float(detail.get("bw"))
    if bw is None:
        bw = _to_float(detail.get("network_bw_per_sec"))
    idle = state.lower() in ("", "idle")
    if idle and phys <= 0 and logical <= 0 and (prog is None or prog <= 0):
        return None
    if (
        phys <= 0
        and logical <= 0
        and (prog is None or prog <= 0)
        and (bw is None or bw <= 0)
    ):
        return None
    return {
        "name": f"{detail.get('name') or 'stream'} (upload)",
        "stream_name": detail.get("name"),
        "state": state or "IN_PROGRESS",
        "progress_promil": prog if prog is not None else 0,
        "physical_size": phys,
        "logical_size": logical,
        "physical_backlog": None,
        "logical_backlog": None,
        "network_bw_per_sec": bw,
        "upload_start_time": None,
        "upload_finish_time": None,
        "is_local": detail.get("is_source_ppath"),
    }


def apply_stream_detail_fallbacks(
    latest_by_stream: Dict[str, dict],
    stream_details: Dict[str, dict],
) -> Dict[str, dict]:
    for name, detail in stream_details.items():
        if rp_has_transfer_metrics(latest_by_stream.get(name)):
            continue
        synth = rp_from_stream_detail(detail)
        if synth:
            latest_by_stream[name] = synth
    return latest_by_stream


# ---------------------------------------------------------------------------
# API helpers
# ---------------------------------------------------------------------------


def _fetch_remote_targets(
    client: Any, whitelist: Optional[Dict[str, List[str]]]
) -> Dict[str, str]:
    try:
        rows = call_vast_api(
            client=client,
            endpoint="nativereplicationremotetargets",
            method="get",
            whitelist=whitelist,
        )
    except Exception as exc:
        logging.debug("nativereplicationremotetargets unavailable: %s", exc)
        return {}
    out: Dict[str, str] = {}
    for row in rows or []:
        if isinstance(row, dict) and row.get("id") is not None:
            out[str(row["id"])] = _norm(row.get("name")) or str(row["id"])
    return out


def _index_replication_streams(
    client: Any, whitelist: Optional[Dict[str, List[str]]]
) -> Dict[str, dict]:
    try:
        rows = call_vast_api(
            client=client,
            endpoint="replicationstreams",
            method="get",
            whitelist=whitelist,
        )
    except Exception as exc:
        logging.debug("replicationstreams unavailable: %s", exc)
        return {}
    out: Dict[str, dict] = {}
    for row in rows or []:
        if isinstance(row, dict) and row.get("name"):
            out[str(row["name"])] = row
    return out


def _collect_stream_names(ppaths: List[Dict[str, Any]]) -> Set[str]:
    names: Set[str] = set()
    for ppath in ppaths:
        for stream in replication_streams(ppath):
            name = stream.get("name")
            if name:
                names.add(str(name))
    return names


def _endpoint(client: Any, name: str) -> Any:
    if hasattr(client, "__getitem__"):
        try:
            return client[name]
        except Exception:
            pass
    obj = getattr(client, name, None)
    if obj is None:
        raise AttributeError(f"VAST client has no endpoint '{name}'")
    return obj


def _norm(value: Any) -> str:
    return str(value or "").strip()


def _dash(value: Any) -> str:
    text = _norm(value)
    return text if text else "-"


def _truthy(value: Any) -> bool:
    if value is True:
        return True
    if value in (False, None, "", 0):
        return False
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "y", "on")
    return bool(value)
