-- ============================================================================
-- Nazare heat - live dashboard SQL (section 4.6)
-- Data source uid: nazare-influxdb (InfluxDB 3 Core, Flight SQL over HTTP/2)
-- ============================================================================

-- Panel 1: Current leaderboard.
SELECT athlete_id, heat_id, pos, total_x10, best_x10, rides_counted
FROM (
    SELECT athlete_id, heat_id, pos, total_x10, best_x10, rides_counted,
           ROW_NUMBER() OVER (PARTITION BY athlete_id ORDER BY time DESC) AS row_num
    FROM leaderboard
)
WHERE row_num = 1
ORDER BY pos;

-- Panel 2: raw HR and 30-second hr_max for selected athlete(s).
-- Grafana $__timeFilter could not be runtime-validated without Docker; use a 6-hour fallback.
-- Ref A: raw heart rate.
SELECT time, athlete_id, hr_bpm AS hr_raw
FROM athlete_telemetry
WHERE time >= now() - interval '6 hours'
  AND athlete_id IN (${athlete:sqlstring})
ORDER BY time;

-- Ref B: 30-second window maximum.
SELECT window_start AS time, athlete_id, hr_max AS hr_max_30s
FROM athlete_window
WHERE window_start >= now() - interval '6 hours'
  AND athlete_id IN (${athlete:sqlstring})
ORDER BY window_start;

-- Panel 3: Significant wave height (buoy b01).
SELECT time, hs_m
FROM buoy_conditions
WHERE buoy_id = 'b01'
  AND time >= now() - interval '6 hours'
ORDER BY time;

-- Panel 4: Number of recent late events per athlete.
SELECT athlete_id, COUNT(*) AS late_events
FROM late_event
WHERE time >= now() - interval '1 hour'
GROUP BY athlete_id
ORDER BY late_events DESC, athlete_id;
