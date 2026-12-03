## D11 — Alarm design, in particular the silent athlete

**Choice.** Configure three InfluxDB 3 Processing Engine triggers delivered through the notifier plugin to the webhook:
- `hr_critical`: `field_conditions=hr_bpm>185-CRITICAL`, `trigger_count=10`, on `athlete_telemetry` — an athlete's heart rate above 185 bpm for ten consecutive readings.
- `signal_lost`: `field_conditions=count<20-WARNING`, `trigger_count=1`, on `athlete_window` — fewer than 20 counted readings in a 30 s window, which catches the athlete whose device went silent.
- `hs_advisory`: `field_conditions=hs_m>8-WARNING`, `trigger_count=3`, on `buoy_conditions` — significant wave height above 8 m for three consecutive buoy readings.

**Alternatives considered.**
1. A single deadman rule on every measurement (alert when no data arrives at all). Rejected: deadman only detects total silence across a whole table; it cannot distinguish "athlete a04 stopped" from "the whole platform is down", and it cannot express a per-athlete condition.
2. Relying solely on write-triggered threshold rules on `athlete_telemetry` for `signal_lost`. Rejected: a write-trigger fires only when a write arrives. If an athlete's device stops sending, no write occurs, so `hr_bpm>185` style conditions can never evaluate — the absence of data is invisible to them.
3. A separate heartbeat topic measured in processing time. Rejected: section 4.3 already has the engine publish an empty window (`count = 0`) for every registered athlete in every 30 s window, including silent ones. Reusing that existing signal avoids adding another pipeline.

**Justification.** A write-triggered threshold rule can never fire when data stops, because the rule is evaluated on each incoming row; no row means no evaluation. The empty window solves this: the scoring engine writes `athlete_window` rows with `count = 0` for a silent athlete (section 4.3, Figure 3b). The `signal_lost` trigger then sees `count < 20` on `athlete_window` and fires even though no telemetry arrived for that athlete. Severities: `hr_critical` is CRITICAL (a sustained heart rate above 185 bpm is a safety risk for the safety team), `signal_lost` and `hs_advisory` are WARNING (the athlete may recover, and high waves are an advisory rather than an individual emergency). `trigger_count=10` for hr_critical avoids a single spurious reading raising a false alarm; `trigger_count=3` for hs_advisory smooths buoy noise; `trigger_count=1` for signal_lost because a single empty window already means 30 s of silence.

**Cost.** The empty-window mechanism doubles the `athlete_window` write volume for silent athletes (one row per 30 s window instead of none) and means `signal_lost` fires 30 s after silence begins rather than instantly — acceptable for a safety advisory but not a millisecond-level kill switch.

**Evidence.** With seed 2026, `verify` reports A1 `signal_lost` alert for athlete `a04` (the athlete whose device lost signal for 45 s) and A2 `hr_critical`/`hr_sustained` for athlete `a01` (heart rate above 185 during a wipeout), and A3 `hs_advisory` from buoy readings — all delivered to the webhook at `http://webhook:8080/alerts`.
