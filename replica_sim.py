"""Local one-primary/two-replica replication simulator.

Topology is one primary + two replicas in a single process, driven by a virtual
millisecond clock so runs are deterministic in tests and instant in the UI.

Core concepts
-------------
* marker -- every write returns ``e{epoch}@{lsn}``.  The epoch (term) is part of
  the marker on purpose: after a failover LSN counters restart at 0 in the new
  term, so a raw LSN comparison would happily "confirm" that the new primary has
  caught up with an old-term write.  Reads compare epochs first and reject
  retired/future-term markers explicitly (``STALE_EPOCH``).
* replica watermark -- how far a replica has applied the *current* term's log.
  A read carrying a marker waits up to the wait budget for a replica to reach it.
* primary fallback -- if the wait budget is spent, a bounded share of reads may
  be served by the primary (rolling quota over the last N read decisions).  The
  primary also has a queue-wait cap, so a read storm cannot pile every lagging
  read onto it.  When both admit budgets are closed the read fails explicitly.
"""

from __future__ import annotations

import json
import math
import re
import threading
from collections import deque
from dataclasses import dataclass
from typing import Any

MARKER_RE = re.compile(r"^e(\d+)@(\d+)$")

DEFAULTS: dict[str, Any] = {
    "wait_budget_ms": 240.0,       # per-read wait for a replica to reach the marker
    "wait_step_ms": 8.0,
    "fallback_window": 30,         # rolling read-decision window
    "fallback_limit_pct": 30.0,    # max share of that window served by the primary
    "primary_queue_wait_ms": 60.0, # max time a read may queue behind primary lanes
    "primary_lanes": 2,
    "primary_service_ms": 12.0,
    "strong_ack_wait_ms": 150.0,   # strong write waits this long for one replica
    "replication_rate": 0.5,       # LSN per virtual ms (r1)
    "replication_rate_r2": 0.42,
    "latency_primary_ms": 2.0,
    "latency_r1_ms": 4.0,
    "latency_r2_ms": 8.0,
}

CONFIG_BOUNDS: dict[str, tuple[float, float]] = {
    "wait_budget_ms": (0.0, 2000.0),
    "wait_step_ms": (0.5, 50.0),
    "fallback_window": (5.0, 200.0),
    "fallback_limit_pct": (0.0, 100.0),
    "primary_queue_wait_ms": (0.0, 1000.0),
    "primary_lanes": (1.0, 16.0),
    "primary_service_ms": (0.0, 200.0),
    "strong_ack_wait_ms": (0.0, 1000.0),
    "replication_rate": (0.0, 5.0),
    "replication_rate_r2": (0.0, 5.0),
    "latency_primary_ms": (0.0, 500.0),
}

# reason -> outcome class
REASON_OUTCOME: dict[str, str] = {
    "REPLICA_FRESH": "served",
    "REPLICA_WAIT": "served",
    "REPLICA_NO_MARKER": "served",
    "PRIMARY_FALLBACK": "fallback",
    "PRIMARY_NO_MARKER": "fallback",
    "STALE_EPOCH": "rejected",
    "WAIT_BUDGET_EXHAUSTED": "rejected",
    "PRIMARY_BACKPRESSURE": "rejected",
    "NO_HEALTHY_NODE": "rejected",
    "INVALID_MARKER": "rejected",
    "WRITE_ACCEPTED": "write",
    "WRITE_QUORUM": "write",
    "WRITE_DEGRADED": "write",
    "FAILOVER": "event",
    "RESYNC": "event",
    "RESET": "event",
}

REASON_LABEL: dict[str, str] = {
    "REPLICA_FRESH": "replica already at marker",
    "REPLICA_WAIT": "waited for replica",
    "REPLICA_NO_MARKER": "no marker / freshest replica",
    "PRIMARY_FALLBACK": "primary fallback (within quota)",
    "PRIMARY_NO_MARKER": "no marker / primary",
    "STALE_EPOCH": "marker from a different term",
    "WAIT_BUDGET_EXHAUSTED": "wait cap spent, fallback closed",
    "PRIMARY_BACKPRESSURE": "primary queue over cap",
    "NO_HEALTHY_NODE": "no healthy node",
    "INVALID_MARKER": "malformed marker",
    "WRITE_ACCEPTED": "write accepted (eventual)",
    "WRITE_QUORUM": "write acked by replica",
    "WRITE_DEGRADED": "write acked without replica",
    "FAILOVER": "term advanced",
    "RESYNC": "retired node rejoined",
    "RESET": "cluster reset",
}


def parse_marker(marker: str) -> tuple[int, int]:
    m = MARKER_RE.match((marker or "").strip())
    if not m:
        raise ValueError(f"bad marker {marker!r}; expected e<epoch>@<lsn>")
    return int(m.group(1)), int(m.group(2))


def fmt_marker(epoch: int, lsn: int) -> str:
    return f"e{epoch}@{lsn}"


class SimError(Exception):
    """A caller/consistency error that surfaces as an explicit API failure."""


@dataclass
class Node:
    id: str
    role: str = "replica"          # primary | replica | retired
    epoch: int = 1
    lsn: int = 0                   # primary: committed log position in its term
    applied: float = 0.0           # replica: log position applied for current term
    applied_at: float = 0.0        # virtual time at which `applied` was last settled
    latency_ms: float = 4.0
    rate: float = 0.5              # LSN per virtual ms
    paused: bool = False           # replication stream frozen (still readable)
    down: bool = False             # unreachable for reads + replication
    note: str = ""


class ReplicationSimulator:
    def __init__(self, config: dict[str, Any] | None = None):
        self.lock = threading.RLock()
        self.config: dict[str, Any] = dict(DEFAULTS)
        if config:
            self.config.update(config)
        self._decision_seq = 0
        self._build()

    # ------------------------------------------------------------------ setup
    def _build(self) -> None:
        self._now = 0.0
        self.epoch = 1
        self.nodes = [
            Node("p", role="primary", latency_ms=self.config["latency_primary_ms"],
                 note="initial primary"),
            Node("r1", rate=self.config["replication_rate"],
                 latency_ms=self.config["latency_r1_ms"]),
            Node("r2", rate=self.config["replication_rate_r2"],
                 latency_ms=self.config["latency_r2_ms"]),
        ]
        self.primary = self.nodes[0]
        self.decisions: deque[dict] = deque(maxlen=400)
        self.events: deque[dict] = deque(maxlen=40)
        self.counters: dict[str, int] = {}
        window = max(1, int(self.config["fallback_window"]))
        # The quota window starts pre-filled with "served by replica" decisions so
        # a cold start gets its full rolling allowance instead of 0/0.
        self.quota_window: deque[bool] = deque([False] * window, maxlen=window)
        self.primary_lanes: list[float] = [0.0] * int(self.config["primary_lanes"])
        self.lag_history: deque[dict] = deque(maxlen=240)
        self.reads_total = 0
        self.wait_sum_ms = 0.0
        self.wait_max_ms = 0.0
        self.last_writes: deque[dict] = deque(maxlen=12)
        self.last_scenario: dict | None = None
        self._last_sample_at = -1e9

    def reset(self) -> dict:
        with self.lock:
            self._build()
            self._record(kind="event", marker=fmt_marker(self.epoch, 0), node="",
                         reason="RESET",
                         detail="cluster reset: one primary + two replicas, term e1")
            return self.state()

    # --------------------------------------------------------------- helpers
    @property
    def replicas(self) -> list[Node]:
        return [n for n in self.nodes if n.role == "replica"]

    def _node(self, node_id: str) -> Node:
        for n in self.nodes:
            if n.id == node_id:
                return n
        raise SimError(f"unknown node {node_id!r}")

    def _watermark(self, node: Node, now: float) -> float:
        """How far `node` has applied the *current* term log, as of `now`."""
        if node.role == "primary":
            return float(node.lsn)
        if node.role != "replica" or node.epoch != self.epoch:
            return float(node.applied)
        if node.paused or node.down:
            return float(node.applied)
        elapsed = max(0.0, now - node.applied_at)
        return min(float(self.primary.lsn), float(node.applied) + node.rate * elapsed)

    def _settle(self, node: Node, now: float) -> float:
        w = self._watermark(node, now)
        if node.role == "replica" and not node.paused and not node.down:
            node.applied = w
            node.applied_at = now
        return w

    def _settle_all(self, now: float | None = None) -> None:
        now = self._now if now is None else now
        self.primary.applied = float(self.primary.lsn)
        self.primary.applied_at = now
        for n in self.replicas:
            if n.epoch == self.epoch:
                self._settle(n, now)

    def _advance(self, ms: float) -> None:
        self._now += max(0.0, ms)

    def tick(self, real_ms: float) -> None:
        """Advance the virtual clock (called by the server's wall-clock ticker)."""
        with self.lock:
            self._advance(real_ms)
            self._settle_all()
            self.sample_lag()

    def _quota_limit(self) -> int:
        cap = self.quota_window.maxlen or len(self.quota_window) or 1
        return int(math.floor(cap * float(self.config["fallback_limit_pct"]) / 100.0))

    def _quota_used(self) -> int:
        return sum(1 for x in self.quota_window if x)

    def _lag(self, node: Node, now: float) -> float:
        if node.role != "replica" or node.epoch != self.epoch:
            return 0.0
        return max(0.0, float(self.primary.lsn) - self._watermark(node, now))

    # ------------------------------------------------------------- recording
    def _record(self, *, kind: str, marker: str, node: str, reason: str, detail: str,
                waited_ms: float = 0.0, budget_ms: float | None = None,
                fallback: bool = False, phase: str = "manual",
                extra: dict | None = None) -> dict:
        if kind == "read":
            self.reads_total += 1
            self.wait_sum_ms += waited_ms
            self.wait_max_ms = max(self.wait_max_ms, waited_ms)
            self.quota_window.append(fallback)
        self._decision_seq += 1
        outcome = REASON_OUTCOME.get(reason, "event")
        self.counters[reason] = self.counters.get(reason, 0) + 1
        rec = {
            "id": self._decision_seq,
            "t_ms": round(self._now, 1),
            "kind": kind,
            "marker": marker,
            "node": node,
            "reason": reason,
            "label": REASON_LABEL.get(reason, reason),
            "outcome": outcome,
            "ok": outcome != "rejected",
            "detail": detail,
            "waited_ms": round(waited_ms, 1),
            "budget_ms": budget_ms,
            "fallback": fallback,
            "phase": phase,
            "quota_used": self._quota_used(),
            "quota_limit": self._quota_limit(),
            "epoch": self.epoch,
        }
        if extra:
            rec.update(extra)
        self.decisions.append(rec)
        return json.loads(json.dumps(rec))

    # ------------------------------------------------------------------ write
    def write(self, mode: str = "eventual", phase: str = "manual") -> dict:
        if mode not in ("eventual", "strong"):
            raise SimError("mode must be 'eventual' or 'strong'")
        with self.lock:
            self._settle_all()
            p = self.primary
            if p.down:
                raise SimError("primary is down")
            p.lsn += 1
            p.applied = float(p.lsn)
            p.applied_at = self._now
            marker = fmt_marker(self.epoch, p.lsn)
            waited = 0.0
            acked = "accepted"
            if mode == "strong":
                deadline = self._now + float(self.config["strong_ack_wait_ms"])
                while True:
                    replicas = [n for n in self.replicas
                                if n.epoch == self.epoch and not n.down]
                    if any(self._watermark(n, self._now) >= p.lsn for n in replicas):
                        acked = "quorum"
                        break
                    if self._now >= deadline:
                        acked = "degraded_quorum"
                        break
                    self._advance(min(float(self.config["wait_step_ms"]), deadline - self._now))
                    self._settle_all()
                waited = max(0.0, self._now - (deadline - float(self.config["strong_ack_wait_ms"])))
            info = {
                "mode": mode,
                "marker": marker,
                "epoch": self.epoch,
                "lsn": p.lsn,
                "ack": acked,
                "waited_ms": round(waited, 1),
                "term_note": "the marker carries the term; never compare raw LSNs across terms",
                "t_ms": round(self._now, 1),
            }
            reason = {"accepted": "WRITE_ACCEPTED", "quorum": "WRITE_QUORUM",
                      "degraded_quorum": "WRITE_DEGRADED"}[acked]
            detail = {
                "accepted": f"appended {marker} on {p.id}; eventual commit, no replica wait",
                "quorum": f"appended {marker}; one replica reached it in {waited:.0f}ms",
                "degraded_quorum": (
                    f"appended {marker}; no replica reached it within "
                    f"{self.config['strong_ack_wait_ms']:.0f}ms — acknowledged on degraded quorum"
                ),
            }[acked]
            self._record(kind="write", marker=marker, node=p.id, reason=reason,
                         detail=detail, waited_ms=waited, phase=phase,
                         extra={"mode": mode, "ack": acked})
            self.last_writes.appendleft(info)
            return info

    def burst(self, count: int = 25, phase: str = "manual") -> dict:
        with self.lock:
            count = max(1, min(int(count), 500))
            for _ in range(count):
                self.write("eventual", phase=phase)
            return {"count": count, "last_marker": self.last_writes[0]["marker"],
                    "t_ms": round(self._now, 1)}

    # --------------------------------------------------------------- faults
    def set_fault(self, node_id: str, fault: str, amount: float | None = None) -> dict:
        with self.lock:
            node = self._node(node_id)
            now = self._now
            self._settle_all()

            if fault == "rejoin":
                if node.role != "retired":
                    raise SimError("rejoin applies to a retired primary only")
                node.role = "replica"
                node.epoch = self.epoch
                node.lsn = 0
                node.applied = 0.0
                node.applied_at = now
                node.paused = False
                node.down = False
                node.note = f"rejoined as replica of {self.primary.id}; applied restarts at 0"
                rec = self._record(kind="event", marker=fmt_marker(self.epoch, 0),
                                   node=node.id, reason="RESYNC",
                                   detail=f"{node.id} resynced from scratch as a replica in e{self.epoch}; "
                                          f"its old-term LSN bookkeeping is discarded")
                self.events.append(rec)
                return self.state()

            if node.role == "retired":
                raise SimError("retired primary cannot take faults; rejoin it first")

            if fault == "pause":
                if node.role != "replica":
                    raise SimError("only a replica's replication stream can be paused")
                node.paused = True
                node.applied_at = now
                node.note = "replication paused"
            elif fault == "resume":
                if node.role != "replica":
                    raise SimError("only a replica's replication stream can be resumed")
                node.paused = False
                node.applied_at = now
                node.note = ""
            elif fault == "down":
                if node.role == "primary":
                    raise SimError("use failover to retire a primary")
                node.down = True
                node.paused = False
                node.note = "unreachable"
            elif fault == "up":
                node.down = False
                node.applied_at = now
                node.note = ""
            elif fault == "lag":
                if node.role != "replica":
                    raise SimError("lag injection only applies to replicas")
                gap = float(amount if amount is not None else 60.0)
                node.applied = max(0.0, self._watermark(node, now) - gap)
                node.applied_at = now
                node.note = f"lag injected ({gap:.0f} LSN)"
            else:
                raise SimError(f"unknown fault {fault!r}")
            return self.state()

    def set_node_params(self, node_id: str, latency_ms: float | None = None,
                        rate: float | None = None) -> dict:
        with self.lock:
            node = self._node(node_id)
            if node.role == "retired":
                raise SimError("retired primary cannot be configured; rejoin it first")
            self._settle_all()
            if latency_ms is not None:
                node.latency_ms = max(0.0, float(latency_ms))
            if rate is not None:
                if node.role == "primary":
                    raise SimError("replication rate applies to replicas")
                node.rate = max(0.0, float(rate))
                node.applied_at = self._now
            return self.state()

    def update_config(self, patch: dict) -> dict:
        with self.lock:
            for key, (lo, hi) in CONFIG_BOUNDS.items():
                if key not in patch:
                    continue
                value = float(patch[key])
                value = max(lo, min(hi, value))
                self.config[key] = int(value) if isinstance(DEFAULTS[key], int) else value
            window = max(1, int(self.config["fallback_window"]))
            if window != (self.quota_window.maxlen or 0):
                self.quota_window = deque(self.quota_window, maxlen=window)
            lanes = int(self.config["primary_lanes"])
            if lanes != len(self.primary_lanes):
                self.primary_lanes = (self.primary_lanes + [0.0] * lanes)[:lanes]
            return self.state()

    # --------------------------------------------------------------- failover
    def failover(self, target: str | None = None, phase: str = "manual") -> dict:
        with self.lock:
            self._settle_all()
            candidates = [n for n in self.replicas
                          if n.epoch == self.epoch and not n.down and not n.paused]
            if not candidates:
                candidates = [n for n in self.replicas
                              if n.epoch == self.epoch and not n.down]
            if target is not None:
                node = self._node(target)
                if node not in candidates:
                    raise SimError(f"{target} is not a promotable replica")
                candidates = [node]
            if not candidates:
                raise SimError("no promotable replica (all unreachable or retired)")
            chosen = max(candidates, key=lambda n: (self._watermark(n, self._now),
                                                    -self.nodes.index(n)))
            old = self.primary
            old_term = self.epoch
            applied_at_promotion = self._watermark(chosen, self._now)
            self.epoch += 1
            chosen.role = "primary"
            chosen.epoch = self.epoch
            chosen.lsn = 0
            chosen.applied = 0.0
            chosen.applied_at = self._now
            chosen.paused = False
            chosen.down = False
            chosen.note = (f"promoted from replica at {fmt_marker(old_term, int(applied_at_promotion))}")
            self.primary = chosen
            old.role = "retired"
            old.paused = False
            old.note = f"retired primary (term e{old_term}); rejoin to resync"
            for n in self.nodes:
                if n is chosen or n is old:
                    continue
                n.role = "replica"
                n.epoch = self.epoch
                n.applied = 0.0
                n.applied_at = self._now
            self.primary_lanes = [0.0] * int(self.config["primary_lanes"])
            detail = (
                f"term e{old_term} -> e{self.epoch}; {chosen.id} promoted at applied "
                f"{fmt_marker(old_term, int(applied_at_promotion))}; {old.id} retired. "
                f"Old-term markers e{old_term}@* are not valid in e{self.epoch} because "
                f"per-term LSN counters restart at 0."
            )
            rec = self._record(kind="event", marker=fmt_marker(self.epoch, 0),
                               node=chosen.id, reason="FAILOVER", detail=detail, phase=phase,
                               extra={"from_epoch": old_term, "to_epoch": self.epoch,
                                      "old_primary": old.id,
                                      "promoted_at_marker": fmt_marker(old_term, int(applied_at_promotion))})
            self.events.append(rec)
            return {
                "epoch": self.epoch,
                "from_epoch": old_term,
                "primary": chosen.id,
                "old_primary": old.id,
                "promoted_watermark": fmt_marker(old_term, int(applied_at_promotion)),
                "warning": "per-term LSN counters restart at 0; compare epochs before LSNs",
            }

    # ------------------------------------------------------------------ read
    def read(self, marker: str | None = None, wait_budget_ms: float | None = None,
             phase: str = "manual", load: bool = False) -> dict:
        with self.lock:
            self._settle_all()
            budget = float(self.config["wait_budget_ms"] if wait_budget_ms is None else wait_budget_ms)
            budget = max(0.0, budget)
            start = self._now

            if marker is not None and str(marker).strip() == "":
                marker = None
            if marker:
                try:
                    m_epoch, m_lsn = parse_marker(marker)
                except ValueError as exc:
                    return self._fail("INVALID_MARKER", marker, "", f"unparseable marker: {exc}",
                                      phase=phase, load=load)
                if m_epoch != self.epoch:
                    if m_epoch < self.epoch:
                        where = f"which is retired; current term is e{self.epoch}"
                    else:
                        where = f"which is ahead of the current term e{self.epoch}"
                    detail = (
                        f"marker {marker} belongs to term e{m_epoch}, {where}. "
                        f"LSN {m_lsn} means a different log position in e{self.epoch}, so this read "
                        f"fails explicitly (STALE_EPOCH) instead of being routed; a new primary "
                        f"cannot prove it caught up with a previous term's marker."
                    )
                    return self._fail("STALE_EPOCH", marker, self.primary.id, detail,
                                      phase=phase, load=load)
                return self._read_with_marker(marker, m_lsn, budget, start, phase, load)

            return self._read_no_marker(phase, load)

    def _read_with_marker(self, marker: str, m_lsn: int, budget: float,
                          start: float, phase: str, load: bool) -> dict:
        candidates = [n for n in self.replicas
                      if n.epoch == self.epoch and not n.down]  # paused ones count: reachable but frozen
        while True:
            self._settle_all()
            eligible = [n for n in candidates if self._watermark(n, self._now) >= m_lsn]
            if eligible:
                return self._serve_replica(eligible, marker, m_lsn,
                                           self._now - start, budget, phase, load)
            if self._now - start >= budget:
                break
            step = min(float(self.config["wait_step_ms"]), budget - (self._now - start))
            self._advance(step)
        waited = self._now - start
        self._settle_all()
        return self._primary_fallback(
            marker=marker, m_lsn=m_lsn, waited=waited, budget=budget,
            candidates=candidates,
            situation=(f"waited {waited:.0f}ms (cap {budget:.0f}ms); "
                       f"{len(candidates)} reachable replica(s) still below e{self.epoch}@{m_lsn}"),
            phase=phase, load=load,
        )

    def _read_no_marker(self, phase: str, load: bool) -> dict:
        live = [n for n in self.replicas if n.epoch == self.epoch and not n.down]
        if live:
            best = max(live, key=lambda n: (self._watermark(n, self._now), -n.latency_ms))
            return self._serve(best, "REPLICA_NO_MARKER", "", (
                f"no marker supplied: served freshest reachable replica {best.id} "
                f"(same-term e{self.epoch}); no read-your-writes guarantee is claimed"
            ), 0.0, None, phase, load)
        return self._primary_fallback(
            marker="", m_lsn=None, waited=0.0, budget=0.0, candidates=[],
            situation="no marker supplied and no reachable replica",
            phase=phase, load=load, no_marker=True,
        )

    def _serve_replica(self, eligible: list[Node], marker: str, m_lsn: int,
                       waited: float, budget: float, phase: str, load: bool) -> dict:
        best = min(eligible, key=lambda n: (n.latency_ms, n.id))
        reason = "REPLICA_FRESH" if waited <= 0.05 else "REPLICA_WAIT"
        detail = (f"{best.id} applied {int(self._watermark(best, self._now))} >= marker LSN {m_lsn} "
                  f"at e{self.epoch}; remaining lag {self._lag(best, self._now):.0f} LSN")
        if reason == "REPLICA_WAIT":
            detail += f"; waited {waited:.0f}ms of {budget:.0f}ms budget"
        return self._serve(best, reason, marker, detail, waited, budget, phase, load)

    def _serve(self, node: Node, reason: str, marker: str, detail: str,
               waited_ms: float, budget_ms: float | None, phase: str, load: bool) -> dict:
        self._advance(node.latency_ms)
        self._settle_all()
        self._record(kind="read", marker=marker, node=node.id, reason=reason,
                     detail=detail, waited_ms=waited_ms, budget_ms=budget_ms, phase=phase,
                     extra={"observed": fmt_marker(self.epoch, int(self._watermark(node, self._now))),
                            "lag_lsn": int(self._lag(node, self._now)) if node.role == "replica" else 0,
                            "latency_ms": node.latency_ms, "load": load})
        return json.loads(json.dumps(self.decisions[-1]))

    def _fail(self, reason: str, marker: str, node: str, detail: str,
              phase: str = "manual", load: bool = False, waited: float = 0.0,
              budget: float | None = None, fallback: bool = False,
              extra: dict | None = None) -> dict:
        base = {"load": load}
        if extra:
            base.update(extra)
        self._record(kind="read", marker=marker, node=node, reason=reason,
                     detail=detail, waited_ms=waited, budget_ms=budget,
                     fallback=fallback, phase=phase, extra=base)
        rec = json.loads(json.dumps(self.decisions[-1]))
        rec["error"] = detail
        return rec

    def _primary_fallback(self, *, marker: str, m_lsn: int | None, waited: float,
                          budget: float, candidates: list[Node], situation: str,
                          phase: str, load: bool, no_marker: bool = False) -> dict:
        p = self.primary
        used, limit = self._quota_used(), self._quota_limit()
        window = self.quota_window.maxlen or 0
        quota_detail = f"primary fallback quota {used}/{limit} in the last {window} read decisions"

        if used >= limit:
            reason = "NO_HEALTHY_NODE" if (no_marker and not candidates) else "WAIT_BUDGET_EXHAUSTED"
            detail = (f"{situation}; {quota_detail} — closed. Read fails explicitly rather than "
                      f"queuing at the primary. Wait cap {budget:.0f}ms.")
            return self._fail(reason, marker, p.id, detail, phase=phase, load=load,
                              waited=waited, budget=budget, fallback=False,
                              extra={"replicas_below": len(candidates)})

        lane = min(self.primary_lanes)
        queue_wait = max(0.0, lane - self._now)
        cap = float(self.config["primary_queue_wait_ms"])
        if queue_wait > cap:
            detail = (f"{situation}; quota open ({used}/{limit}) but primary queue wait "
                      f"{queue_wait:.0f}ms exceeds cap {cap:.0f}ms. Read fails explicitly instead of "
                      f"every lagging read piling onto the primary.")
            return self._fail("PRIMARY_BACKPRESSURE", marker, p.id, detail, phase=phase, load=load,
                              waited=waited, budget=budget, fallback=False,
                              extra={"queue_wait_ms": round(queue_wait, 1), "queue_cap_ms": cap})

        self._advance(queue_wait)
        idx = self.primary_lanes.index(lane)
        self.primary_lanes[idx] = max(self._now, lane) + float(self.config["primary_service_ms"])
        self._advance(p.latency_ms)
        self._settle_all()
        reason = "PRIMARY_NO_MARKER" if no_marker else "PRIMARY_FALLBACK"
        lag = max((self._lag(n, self._now) for n in candidates), default=0.0)
        detail = (f"{situation}; served by primary {p.id} inside the fallback quota "
                  f"({used + 1}/{limit} of last {window}); queue wait {queue_wait:.0f}ms <= cap {cap:.0f}ms")
        if no_marker:
            detail += "; no read-your-writes guarantee claimed"
        self._record(kind="read", marker=marker, node=p.id, reason=reason, detail=detail,
                     waited_ms=waited, budget_ms=budget or None, fallback=True, phase=phase,
                     extra={"observed": fmt_marker(self.epoch, p.lsn), "lag_lsn": int(round(lag)),
                            "latency_ms": p.latency_ms, "queue_wait_ms": round(queue_wait, 1),
                            "queue_cap_ms": cap, "load": load})
        return json.loads(json.dumps(self.decisions[-1]))

    # -------------------------------------------------------------- scenarios
    def run_failover_storm(self, read_count: int = 120, stale_pct: int = 20,
                           no_marker_pct: int = 20) -> dict:
        """Trigger a failover *and* a read surge in one run.

        Phase 1 seeds a backlog, then promotes a replica while both replicas'
        replication streams are paused.  Writes continue on the new primary
        (new term), so there is a real new-term marker to chase.
        Phase 2 fires the read surge: old-term markers (must be rejected), no-marker
        reads, and new-term marker reads (must wait / fall back / fail explicitly).
        Halfway through, replication resumes, so the tail of the surge shows graded
        recovery instead of a single all-or-nothing result.
        """
        with self.lock:
            self.reset()
            for _ in range(30):
                self.write("eventual", phase="scenario-seed")
            seed_marker = self.last_writes[0]["marker"]
            self._advance(40.0)
            self._settle_all()
            # unthrottled sampling so the lag chart has real points after a run
            self.sample_lag(min_gap=0.0)

            for r in self.replicas:
                self.set_fault(r.id, "pause")
            self._advance(80.0)
            self._settle_all()
            self.sample_lag(min_gap=0.0)
            old_primary = self.primary.id
            before_epoch = self.epoch
            fo = self.failover(phase="scenario-failover")
            self.sample_lag(min_gap=0.0)
            for _ in range(8):
                self.write("eventual", phase="scenario-failover")
            surge_marker = self.last_writes[0]["marker"]
            self._advance(30.0)
            self._settle_all()
            self.sample_lag(min_gap=0.0)

            start_seq = self._decision_seq
            stale = max(0, read_count * stale_pct // 100)
            none = max(0, read_count * no_marker_pct // 100)
            fresh = max(0, read_count - stale - none)
            groups = [["stale"] * stale, ["nomarker"] * none, ["fresh"] * fresh]
            order: list[str] = []
            row = 0
            while len(order) < read_count:
                for gi in range(3):
                    if row < len(groups[gi]) and len(order) < read_count:
                        order.append(groups[gi][row])
                row += 1
                if all(len(g) <= row for g in groups):
                    break

            heal_at = read_count // 2
            for i, cat in enumerate(order):
                if i == heal_at:
                    for r in self.replicas:
                        self.set_fault(r.id, "resume")
                    self.sample_lag(min_gap=0.0)
                if cat == "stale":
                    self.read(seed_marker, phase="scenario-storm", load=True)
                elif cat == "nomarker":
                    self.read(None, phase="scenario-storm", load=True)
                else:
                    self.read(surge_marker, phase="scenario-storm", load=True)
                if i % max(1, read_count // 8) == 0:
                    self.sample_lag(min_gap=0.0)
            self.sample_lag(min_gap=0.0)

            storm = [d for d in self.decisions if d["id"] > start_seq]

            def count(*reasons: str, since: int = start_seq) -> int:
                return sum(1 for d in self.decisions
                           if d["id"] > since and d["reason"] in reasons)

            served_replica = count("REPLICA_FRESH", "REPLICA_WAIT")
            fallbacks = count("PRIMARY_FALLBACK", "PRIMARY_NO_MARKER")
            stale_rejected = count("STALE_EPOCH")
            budget_rejected = count("WAIT_BUDGET_EXHAUSTED", "PRIMARY_BACKPRESSURE")
            no_marker_served = count("REPLICA_NO_MARKER")
            max_wait = max((d["waited_ms"] for d in storm), default=0.0)

            heal_start = self._decision_seq
            for _ in range(12):
                self.read(surge_marker, phase="scenario-heal")
            healed = count("REPLICA_FRESH", "REPLICA_WAIT", since=heal_start)

            limit = self._quota_limit()
            window = self.quota_window.maxlen or 1
            flags = [1 if d["fallback"] else 0 for d in storm]
            worst_window = 0
            for i in range(max(0, len(flags) - window + 1)):
                worst_window = max(worst_window, sum(flags[i:i + window]))

            checks = [
                {"name": "failover advanced the term",
                 "ok": fo["epoch"] == before_epoch + 1,
                 "detail": f"e{before_epoch} -> e{fo['epoch']}; primary {old_primary} -> {fo['primary']}"},
                {"name": "old-term markers never served",
                 "ok": stale_rejected == stale and stale > 0,
                 "detail": f"{stale_rejected}/{stale} reads with {seed_marker} rejected as STALE_EPOCH"},
                {"name": "lagging reads wait, then fall back or fail explicitly",
                 "ok": budget_rejected > 0 and max_wait <= self.config["wait_budget_ms"] + 1,
                 "detail": f"{budget_rejected} explicit rejections; max wait {max_wait:.0f}ms "
                           f"(cap {self.config['wait_budget_ms']:.0f}ms)"},
                {"name": "read surge does not pile onto the primary",
                 "ok": fallbacks < read_count * 0.5 and worst_window <= max(limit, 1),
                 "detail": f"{fallbacks}/{read_count} reads served by primary; worst "
                           f"{window}-decision window {worst_window}/{limit} fallbacks"},
                {"name": "replicas recover after replication resumes",
                 "ok": healed >= 8,
                 "detail": f"{healed}/12 post-surge reads served by replicas at {surge_marker}"},
            ]
            summary = {
                "name": "failover + read storm",
                "epoch_before": before_epoch,
                "epoch_after": fo["epoch"],
                "old_primary": old_primary,
                "new_primary": fo["primary"],
                "seed_marker": seed_marker,
                "surge_marker": surge_marker,
                "reads": read_count,
                "served_replica": served_replica,
                "primary_fallback": fallbacks,
                "stale_rejected": stale_rejected,
                "budget_rejected": budget_rejected,
                "no_marker_served": no_marker_served,
                "max_wait_ms": round(max_wait, 1),
                "healed_reads": healed,
                "checks": checks,
                "ok": all(c["ok"] for c in checks),
                "finished_at_ms": round(self._now, 1),
            }
            self.last_scenario = summary
            return summary

    # ------------------------------------------------------------------ state
    def sample_lag(self, min_gap: float = 120.0) -> None:
        with self.lock:
            now = self._now
            if now - self._last_sample_at < min_gap:
                return
            self._last_sample_at = now
            samples = {"t_ms": round(now, 1)}
            for node in self.nodes:
                # only a same-term replica has a meaningful lag; others are null
                # so the chart shows a gap, never a fake zero.
                samples[node.id] = (round(self._lag(node, now), 1)
                                    if node.role == "replica" and node.epoch == self.epoch
                                    and not node.down else None)
            self.lag_history.append(samples)

    def state(self) -> dict:
        with self.lock:
            now = self._now
            nodes = []
            for n in self.nodes:
                wm = self._watermark(n, now)
                running = (n.role == "replica" and n.epoch == self.epoch
                           and not n.down and not n.paused)
                lag = self._lag(n, now)
                nodes.append({
                    "id": n.id, "role": n.role, "epoch": n.epoch,
                    "lsn": n.lsn, "applied": round(wm, 1),
                    "lag_lsn": round(lag, 1),
                    "lag_ms": round(lag / n.rate, 1) if running and n.rate > 0 else None,
                    "latency_ms": n.latency_ms, "rate": n.rate,
                    "paused": n.paused, "down": n.down, "note": n.note,
                    "reachable": n.role != "retired" and not n.down,
                    "usable": n.role == "replica" and n.epoch == self.epoch and not n.down,
                    "replicating": running,
                })
            used, limit = self._quota_used(), self._quota_limit()
            counters = {r: self.counters.get(r, 0) for r in REASON_OUTCOME}
            served = sum(counters[r] for r in ("REPLICA_FRESH", "REPLICA_WAIT", "REPLICA_NO_MARKER"))
            fallback = sum(counters[r] for r in ("PRIMARY_FALLBACK", "PRIMARY_NO_MARKER"))
            rejected = sum(counters[r] for r in ("STALE_EPOCH", "WAIT_BUDGET_EXHAUSTED",
                                                 "PRIMARY_BACKPRESSURE", "NO_HEALTHY_NODE",
                                                 "INVALID_MARKER"))
            return {
                "epoch": self.epoch,
                "now_ms": round(now, 1),
                "primary": self.primary.id,
                "config": dict(self.config),
                "nodes": nodes,
                "quota": {"used": used, "limit": limit,
                          "window": self.quota_window.maxlen or 0,
                          "pct": self.config["fallback_limit_pct"]},
                "primary_queue": {
                    "lanes": len(self.primary_lanes),
                    "busy_ms": [round(max(0.0, x - now), 1) for x in self.primary_lanes],
                    "cap_ms": self.config["primary_queue_wait_ms"],
                },
                "wait_stats": {
                    "reads": self.reads_total,
                    "avg_ms": round(self.wait_sum_ms / self.reads_total, 1) if self.reads_total else 0.0,
                    "max_ms": round(self.wait_max_ms, 1),
                    "budget_ms": self.config["wait_budget_ms"],
                },
                "counters": {**counters,
                             "outcome_served": served,
                             "outcome_fallback": fallback,
                             "outcome_rejected": rejected},
                "decisions": list(self.decisions)[-100:],
                "events": list(self.events)[-10:],
                "lag_history": list(self.lag_history),
                "last_writes": list(self.last_writes),
                "scenario": self.last_scenario,
            }


def main() -> None:
    sim = ReplicationSimulator()
    summary = sim.run_failover_storm()
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
