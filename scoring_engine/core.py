"""Scoring engine - stream-processing building blocks (YOU implement this file).

Two classes, no Kafka and no I/O. Everything here must be testable with `python -m unittest`.
Read section 5 of the assignment (the Design Decision Register) before you write any code.
"""
from __future__ import annotations

SLOT_MS = 500          # telemetry period; one bit of the window mask per slot
SPEED_SCALE = 100      # speed_kmh has 2 decimals  -> integer arithmetic only, see Q3.2
HR_SCALE = 10          # hr_bpm has 1 decimal
ACC_SCALE = 100        # accel_g has 2 decimals


class Leaderboard:
    """Standing of each athlete = sum of the `best_n` highest VALID final ride scores.

    A ride is identified by `ride_id`; each message about it carries a revision number `rev`.
    Required properties (they are tested):
      * the highest revision wins, whatever the arrival order;
      * applying the same message twice changes nothing;
      * applying a set of messages in any order gives the same standings.
    Scores are integers in tenths of a point (score_x10 = 84 means 8.4).
    """

    def __init__(self, best_n: int = 2, athletes=()):
        self.best_n = best_n
        self.athletes = {a: {"total_x10": 0, "best_x10": 0, "rides": {}, "rides_counted": 0} for a in athletes}

    def register(self, athletes) -> None:
        """Make athletes appear in the standings even before their first scored ride."""
        for a in athletes:
            if a not in self.athletes:
                self.athletes[a] = {"total_x10": 0, "best_x10": 0, "rides": {}, "rides_counted": 0}

    def apply_score(self, ride_id: str, athlete_id: str, rev: int, score_x10: int, event_ts_ms: int,
                    valid: bool = True) -> bool:
        """Merge one message. Return True only if the state changed. A void ride (valid=False) counts as 0 and
        is excluded from `rides_counted`."""
        if athlete_id not in self.athletes:
            self.register([athlete_id])

        ath = self.athletes[athlete_id]
        if ride_id in ath["rides"] and ath["rides"][ride_id]["rev"] >= rev:
            return False

        ath["rides"][ride_id] = {"rev": rev, "score": score_x10 if valid else 0, "valid": valid}

        scores = [r["score"] for r in ath["rides"].values() if r["valid"]]
        top = sorted(scores, reverse=True)[:self.best_n]

        ath["total_x10"] = sum(top)
        ath["best_x10"] = top[0] if top else 0
        ath["rides_counted"] = len(top)
        return True

    def standings(self) -> list[dict]:
        """Rows sorted by (-total_x10, -best_x10, athlete_id). Each row:
        {"athlete_id", "total_x10", "best_x10", "rides_counted", "rank"}  (rank starts at 1, unique)."""
        res = []
        for aid, data in self.athletes.items():
            res.append({
                "athlete_id": aid,
                "total_x10": data["total_x10"],
                "best_x10": data["best_x10"],
                "rides_counted": data["rides_counted"],
                "rank": 0
            })
        res.sort(key=lambda r: (-r["total_x10"], -r["best_x10"], r["athlete_id"]))
        for i, row in enumerate(res, 1):
            row["rank"] = i
        return res

    @staticmethod
    def diff(current: list[dict], previous: list[dict]) -> list[dict]:
        """Rows of `current` that are new or different from `previous` (matched by athlete_id)."""
        prev_map = {r["athlete_id"]: r for r in previous}
        changed = []
        for r in current:
            if r["athlete_id"] not in prev_map or r != prev_map[r["athlete_id"]]:
                changed.append(r)
        return changed


class WindowAggregator:
    """Tumbling event-time windows per athlete, driven by a watermark.

    Definitions (all times are epoch milliseconds):
      window_start = ts - ts % size_ms
      watermark    = the largest event time seen so far on ANY input (global, not per athlete)
      a window is closed when watermark >= window_end + allowed_lateness_ms
      add() returns 'late' if the record's window is closed or would be closed at the current watermark,
                    'dup'  if the record's 500 ms slot is already counted for that window,
                    'ok'   otherwise
    Closed windows are remembered together with the bitmask of the slots they contained (`closed`), so that a
    record replayed after a restart can be told apart: slot set -> 'dup', slot not set -> 'late'.
    """
    SLOT_MS = SLOT_MS

    def __init__(self, size_ms: int = 30_000, allowed_lateness_ms: int = 20_000, expected=(), empty_until=None):
        self.size_ms = size_ms
        self.allowed_lateness = allowed_lateness_ms
        self.expected = set(expected)
        self.empty_until = empty_until
        self.watermark: int | None = None
        self.closed = {} # (aid, ws) -> mask_int
        self.open = {} # (aid, ws) -> integer sums, maxima, mask and source offsets

    def add(self, athlete_id, ts_ms, speed_kmh, hr_bpm, accel_g, src=None) -> str:
        """src = (partition, offset) of the Kafka record; used by low_water(). Return 'ok' | 'late' | 'dup'."""
        ws = ts_ms - (ts_ms % self.size_ms)
        window_end = ws + self.size_ms
        slot = (ts_ms - ws) // self.SLOT_MS

        # Check if the window for this record is already closed
        if (athlete_id, ws) in self.closed:
            if (self.closed[(athlete_id, ws)] >> slot) & 1:
                return 'dup'
            return 'late'

        window_closed = (self.watermark is not None and self.watermark >= window_end + self.allowed_lateness)
        if window_closed:
            return 'late'

        # Window is still open
        if (athlete_id, ws) not in self.open:
            self.open[(athlete_id, ws)] = {
                "count": 0, "sum_speed": 0, "max_speed": None, "sum_hr": 0, "max_hr": None, "max_acc": None,
                "mask": 0, "sources": []
            }

        w = self.open[(athlete_id, ws)]
        if (w["mask"] >> slot) & 1:
            return 'dup'

        if src is not None:
            w["sources"].append(src)

        speed = int(round(speed_kmh * SPEED_SCALE))
        heart_rate = int(round(hr_bpm * HR_SCALE))
        acceleration = int(round(accel_g * ACC_SCALE))
        w["mask"] |= (1 << slot)
        w["count"] += 1
        w["sum_speed"] += speed
        w["max_speed"] = speed if w["max_speed"] is None else max(w["max_speed"], speed)
        w["sum_hr"] += heart_rate
        w["max_hr"] = heart_rate if w["max_hr"] is None else max(w["max_hr"], heart_rate)
        w["max_acc"] = acceleration if w["max_acc"] is None else max(w["max_acc"], acceleration)

        if athlete_id not in self.expected:
            self.expected.add(athlete_id)

        return 'ok'

    def advance_watermark(self, ts_ms: int) -> None:
        if self.watermark is None or ts_ms > self.watermark:
            self.watermark = ts_ms

    def pop_closed(self, flush: bool = False) -> list[dict]:
        closed_wins = []
        to_delete = []
        for (aid, ws), w in self.open.items():
            if flush or (self.watermark is not None and self.watermark >= ws + self.size_ms + self.allowed_lateness):
                mask_hex = hex(w["mask"])[2:]
                closed_wins.append({
                    "athlete_id": aid,
                    "window_start": ws,
                    "window_end": ws + self.size_ms,
                    "count": w["count"],
                    "speed_mean": w["sum_speed"] / (w["count"] * SPEED_SCALE) if w["count"] > 0 else 0,
                    "speed_max": w["max_speed"] / SPEED_SCALE if w["max_speed"] is not None else 0,
                    "hr_mean": w["sum_hr"] / (w["count"] * HR_SCALE) if w["count"] > 0 else 0,
                    "hr_max": w["max_hr"] / HR_SCALE if w["max_hr"] is not None else 0,
                    "accel_max": w["max_acc"] / ACC_SCALE if w["max_acc"] is not None else 0,
                    "mask": mask_hex
                })
                self.closed[(aid, ws)] = w["mask"]
                to_delete.append((aid, ws))

        for k in to_delete:
            del self.open[k]

        # Ensure all expected athletes have a row if we are closing windows
        if closed_wins:
            all_starts = {w["window_start"] for w in closed_wins}
            for ws in all_starts:
                for aid in self.expected:
                    if (aid, ws) not in self.closed and (aid, ws) not in self.open:
                        closed_wins.append({
                            "athlete_id": aid,
                            "window_start": ws,
                            "window_end": ws + self.size_ms,
                            "count": 0,
                            "speed_mean": 0.0, "speed_max": 0.0,
                            "hr_mean": 0.0, "hr_max": 0.0,
                            "accel_max": 0.0, "mask": "0"
                        })
                        self.closed[(aid, ws)] = 0

        closed_wins.sort(key=lambda r: (r["window_start"], r["athlete_id"]))
        return closed_wins

    def restore_closed(self, athlete_id: str, window_start: int, mask_hex: str) -> None:
        self.closed[(athlete_id, window_start)] = int(mask_hex, 16)
        self.advance_watermark(window_start + self.size_ms + self.allowed_lateness)
        if athlete_id not in self.expected:
            self.expected.add(athlete_id)

    def low_water(self, next_offsets: dict) -> dict:
        """For each partition in next_offsets, the offset that may be committed without losing records that
        still belong to an open window."""
        res = dict(next_offsets)
        min_open_per_part = {}
        for w in self.open.values():
            for part, off in w["sources"]:
                if part not in min_open_per_part or off < min_open_per_part[part]:
                    min_open_per_part[part] = off

        for part, nxt_off in next_offsets.items():
            if part in min_open_per_part:
                res[part] = min(nxt_off, min_open_per_part[part])
        return res