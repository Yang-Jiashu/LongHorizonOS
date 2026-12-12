"""LongHorizonOS E3 — observability read service (projection only).

Builds StatusView / inspect / explain / graph from the frozen Core's public
surface (VPG snapshot, Scheduler claims, Kernel Lease provider, D3 last repair
result).  Never mutates semantic state (OBS-G1..G12).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .observability import StatusView, TaskView

if TYPE_CHECKING:  # pragma: no cover
    from .os import AgentOS


def _validity_str(node: Any) -> str:
    v = getattr(node, "validity", None)
    return v.value if v is not None else "unverified"


def _lifecycle_str(node: Any) -> str:
    lc = getattr(node, "lifecycle", None)
    return lc.value if lc is not None else "proposed"


def build_status_view(os_: AgentOS, goal_id: str) -> StatusView:
    """Read-only status projection for a Goal."""
    gid = os_._gid_for(goal_id)
    if gid is None:
        g = os_._goals.get(goal_id)
        if g is not None:
            gid = os_._compile_goal(g)
    version = os_.vpg.get_graph(gid).current_version
    nodes, edges = os_.vpg.snapshot_projection(gid)
    tasks = {n.node_id: n for n in nodes.values() if getattr(n, "node_type", "") == "task"}
    artifacts = {
        n.node_id: n for n in nodes.values() if getattr(n, "node_type", "") == "artifact_ref"
    }
    evidence = {n.node_id: n for n in nodes.values() if getattr(n, "node_type", "") == "evidence"}
    goal_nodes = {n.node_id: n for n in nodes.values() if getattr(n, "node_type", "") == "goal"}

    # ownership from scheduler claims + Kernel Lease authority
    owner_by_task: dict[str, str | None] = {}
    lease_active: dict[str, bool] = {}
    for claim in os_.scheduler.claims:
        if claim.graph_id != gid:
            continue
        owner_by_task[claim.task_id] = claim.agent_id
        lid = getattr(claim, "lease_id", None)
        if lid:
            lease_active[claim.task_id] = os_._lease.get(lid) is not None

    # Index once in snapshot order. Keep the last produced artifact and
    # first supporting evidence, as in the original per-task scans.
    task_artifact: dict[str, str] = {}
    dependencies: dict[str, list[str]] = {}
    task_evidence: dict[str, str] = {}
    verif_task: dict[str, str] = {}
    for e in edges:
        if e.edge_type.value == "verifies":
            verif_task[e.source_node_id] = e.target_node_id
        elif e.edge_type.value == "produces" and e.target_node_id in artifacts:
            task_artifact[e.source_node_id] = e.target_node_id
        elif e.edge_type.value == "depends_on" and e.source_node_id in tasks:
            dependencies.setdefault(e.source_node_id, []).append(e.target_node_id)
    for e in edges:
        if e.edge_type.value == "produces" and e.source_node_id in verif_task:
            task = verif_task[e.source_node_id]
            task_evidence.setdefault(task, e.target_node_id)

    sv = StatusView(goal_id=goal_id, goal_state="OPEN", version=version)
    for tid, node in tasks.items():
        tv = TaskView(task_id=tid, lifecycle=_lifecycle_str(node), validity=_validity_str(node))
        tv.owner = owner_by_task.get(tid)
        tv.lease_active = lease_active.get(tid)
        if tid in task_artifact:
            artifact_node_id = task_artifact[tid]
            ar = artifacts[artifact_node_id]
            tv.artifact = getattr(ar, "artifact_id", artifact_node_id)
            tv.artifact_version = ar.version
        # supporting evidence + current applicability
        sev_evid = task_evidence.get(tid)
        if sev_evid:
            tv.supporting_evidence = sev_evid
            evnode = evidence.get(sev_evid)
            bound: tuple[Any | None, int] | None = None
            if evnode is not None and getattr(evnode, "artifact_bindings", None):
                b = evnode.artifact_bindings[0]
                bound = (getattr(b, "artifact_id", None), b.version)
            # current applicability: artifact version equals latest known
            cur = None
            bound_ver: int | None = None
            if bound and tv.artifact and bound[1] is not None:
                bound_ver = bound[1]
                cur = os_._facts.latest(tv.artifact)
            tv.evidence_current_applicable = bool(
                cur is None or (bound_ver is not None and bound_ver >= cur)
            )
        sv.tasks[tid] = tv.as_dict()
        if tv.validity == "verified":
            sv.verified.append(tid)
        elif tv.validity == "stale":
            sv.stale.append(tid)
        elif tv.validity == "unverified":
            sv.unverified.append(tid)
        if tv.owner:
            sv.owner_by_task[tid] = tv.owner
        if tv.lease_active is not None:
            sv.leases[tid] = tv.lease_active

    sv.ready = [candidate.task_id for candidate in os_.vpg.query_ready_frontier(gid)]
    sv.verified.sort()
    sv.stale.sort()
    sv.unverified.sort()

    repair = os_._last_repair_by_graph.get(gid) if gid is not None else None
    affected = set(repair.affected) if repair is not None else set()
    sv.preserved_verified = [t for t in sv.verified if t not in affected]
    if repair is not None:
        sv.repair_frontier = sorted(repair.frontier)
    frontier = set(sv.repair_frontier)
    stale = set(sv.stale)
    for t in sv.stale:
        if t not in frontier:
            deps = [dep for dep in dependencies.get(t, ()) if dep in stale]
            if repair is None and not deps:
                # After reopening, derive the display from sorted stale tasks.
                sv.repair_frontier.append(t)
                frontier.add(t)
            else:
                sv.blocked[t] = [{"dep": d, "reason": "depends on a STALE task"} for d in deps]
        sv.tasks[t]["in_repair_frontier"] = t in frontier
    goal_node = next(iter(goal_nodes.values()), None)
    sv.goal_state = _lifecycle_str(goal_node).upper() if goal_node is not None else "OPEN"
    return sv
