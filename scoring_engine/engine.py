"""Scoring engine - the processing logic, independent of Kafka (YOU implement this file).

main.py moves bytes between Kafka and Engine.handle(); tests/harness.py feeds the same class from an
in-memory broker. Do not import Kafka here.
"""
from __future__ import annotations

from core import Leaderboard, WindowAggregator

T_TELEMETRY, T_BUOY, T_RIDE, T_CONTROL = "telemetry", "buoy", "ride", "control"


class Engine:
    def __init__(self, out_topics: dict, best_n: int = 2, window_ms: int = 30_000, lateness_ms: int = 20_000):
        """out_topics has the keys 'leaderboard', 'windows' and 'late' (topic names)."""
        self.out = out_topics
        self.stats = {"ok": 0, "late": 0, "dup": 0, "ride_applied": 0, "ride_ignored": 0}
        self.lb = Leaderboard(best_n=best_n)
        self.win = WindowAggregator(size_ms=window_ms, allowed_lateness_ms=lateness_ms)
        self.sources: dict[tuple[str, int], int | None] = {}  # (kind, partition) -> max_event_time
        self.idle_sources = set()  # (kind, partition)
        self._last_standings: list[dict] = []
        self._heat_id: str | None = None

    # ---- event-time clock ---------------------------------------------------------------
    def add_source(self, kind: str, partition: int) -> None:
        """Register an input partition that contributes to the watermark (called by main.py /
        the harness for every telemetry and buoy partition before the first record is handled)."""
        if kind in ("telemetry", "buoy"):
            self.sources.setdefault((kind, partition), None)

    def set_idle(self, kind: str, partition: int, idle: bool) -> list[tuple]:
        """Mark a partition idle (caught up with the log and silent) or active again. An idle
        partition does not hold the watermark back. Returns the windows that closed because the
        clock moved (same tuples as handle)."""
        self.add_source(kind, partition)
        if idle:
            self.idle_sources.add((kind, partition))
        else:
            self.idle_sources.discard((kind, partition))
        return self._update_watermark()

    def restore_window(self, value: dict) -> None:
        """Called at start-up once per record found on the windows topic."""
        self.win.restore_closed(value["athlete_id"], value["window_start"], value["mask"])

    def handle(self, kind: str, partition: int, offset: int, key, v: dict) -> list[tuple]:
        """Process one input record and return the records to publish as (topic, key, value) tuples.

        kind 'control'   heat_start: register the athletes, remember the heat end, start the clock
        kind 'telemetry' add to the window stage; 'late' readings go to the late topic
                         (key 'athlete|ts')
        kind 'buoy'      only moves the clock (why? see D4 — last windows close after athletes stop)
        kind 'ride'      merge into the leaderboard; publish only rows that changed (key = athlete_id)

        After every record, publish the windows that closed (key 'athlete|window_start').

        Clock: the watermark given to the window stage is the MINIMUM, over the active (not idle)
        partitions registered with add_source(), of the largest event time seen in each. It never
        moves backwards.
        Output values: see section 4.3 of the assignment for the exact fields.
        """
        out: list[tuple] = []
        ts = v.get("ts", 0)

        # --- update per-partition max event time (for watermark) -------------------------
        if kind == "telemetry":
            self.add_source(kind, partition)
            source = (kind, partition)
            previous = self.sources[source]
            self.sources[source] = ts if previous is None else max(previous, ts)
            self.idle_sources.discard(source)
            out.extend(self._update_watermark())
            aid = key
            res = self.win.add(aid, ts, v.get("speed_kmh", 0), v.get("hr_bpm", 0),
                               v.get("accel_g", 0), src=(partition, offset))
            if res == "ok":
                self.stats["ok"] += 1
            elif res == "dup":
                self.stats["dup"] += 1
            elif res == "late":
                self.stats["late"] += 1
                late_key = f"{aid}|{ts}"
                late_val = {
                    "heat_id": self._heat_id or v.get("heat_id", "H1"),
                    "athlete_id": aid,
                    "ts": ts,
                    "reason": "late"
                }
                out.append((self.out["late"], late_key, late_val))

        elif kind == "buoy":
            self.add_source(kind, partition)
            source = (kind, partition)
            previous = self.sources[source]
            self.sources[source] = ts if previous is None else max(previous, ts)
            self.idle_sources.discard(source)
            out.extend(self._update_watermark())

        # --- control events -------------------------------------------------------------
        elif kind == "control":
            if v.get("event") == "heat_start":
                athletes = v.get("athletes", [])
                self._heat_id = v.get("heat_id", "H1")
                self.lb.register(athletes)
                self._last_standings = self.lb.standings()
                for a in athletes:
                    self.win.expected.add(a)

        # --- ride scores ----------------------------------------------------------------
        elif kind == "ride":
            aid = key
            ride_id = v.get("ride_id")
            rev = v.get("rev", 1)
            score_x10 = v.get("score_x10", 0)
            valid = v.get("status", "valid") == "valid"
            previous = self.lb.standings()
            changed = self.lb.apply_score(ride_id, aid, rev, score_x10, ts, valid=valid)
            if changed:
                self.stats["ride_applied"] += 1
            else:
                self.stats["ride_ignored"] += 1

            current = self.lb.standings()
            diffs = Leaderboard.diff(current, previous)
            self._last_standings = current
            for r in diffs:
                lb_val = {
                    "heat_id": self._heat_id or v.get("heat_id", "H1"),
                    "athlete_id": r["athlete_id"],
                    "rank": r["rank"],
                    "total_x10": r["total_x10"],
                    "best_x10": r["best_x10"],
                    "rides_counted": r["rides_counted"]
                }
                out.append((self.out["leaderboard"], r["athlete_id"], lb_val))

        # --- emit any windows that just closed ------------------------------------------
        closed = self.win.pop_closed()
        for cw in closed:
            cw["heat_id"] = self._heat_id or ""
            w_key = f"{cw['athlete_id']}|{cw['window_start']}"
            out.append((self.out["windows"], w_key, cw))

        return out

    def _update_watermark(self) -> list[tuple]:
        """Advance the global watermark to the min of all active partition maxima and emit
        any windows that have just become old enough to close."""
        active_times = [t for kp, t in self.sources.items() if kp not in self.idle_sources]
        out: list[tuple] = []
        if active_times and all(t is not None for t in active_times):
            wm = min(active_times)
            if self.win.watermark is None or wm > self.win.watermark:
                self.win.advance_watermark(wm)
                closed = self.win.pop_closed()
                for cw in closed:
                    cw["heat_id"] = self._heat_id or ""
                    w_key = f"{cw['athlete_id']}|{cw['window_start']}"
                    out.append((self.out["windows"], w_key, cw))
        return out

    def drain(self) -> list[tuple]:
        """Close every remaining open window. Called only by offline runs at end of input."""
        out: list[tuple] = []
        closed = self.win.pop_closed(flush=True)
        for cw in closed:
            cw["heat_id"] = self._heat_id or ""
            w_key = f"{cw['athlete_id']}|{cw['window_start']}"
            out.append((self.out["windows"], w_key, cw))
        return out

    def commit_offsets(self, next_offsets: dict) -> dict:
        """Return safe commit offsets: for telemetry partitions that still feed open windows,
        hold the commit back to the smallest offset still needed; buoy offsets are always safe."""
        return self.win.low_water(next_offsets)
