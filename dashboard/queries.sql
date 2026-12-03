-- ============================================================================
-- Nazare heat - live dashboard SQL (section 4.6)
-- Data source uid: nazare-influxdb (InfluxDB 3 Core, Flight SQL over HTTP/2)
-- One query block per panel, in panel order (1..4).
-- ============================================================================

-- Panel 1: Current leaderboard — latest standing per athlete (one row per athlete).
SELECT athlete_id, heat_id, pos, total_x10, best_x10, rides_counted
FROM leaderboard
WHERE ts >= now() - interval '15 minutes'
ORDER BY pos;

-- Panel 2: Heart rate and 30 s maximum of one selected athlete (default a01).
SELECT ts, hr_bpm
FROM athlete_telemetry
WHERE athlete_id = 'a01'
  AND ts >= now() - interval '15 minutes'
ORDER BY ts;

SELECT athlete_id, MAX(hr_bpm) AS hr_max_30s
FROM athlete_telemetry
WHERE ts >= now() - interval '30 seconds'
GROUP BY athlete_id;

-- Panel 3: Significant wave height (buoy b01).
SELECT ts, hs_m
FROM buoy_conditions
WHERE buoy_id = 'b01'
  AND ts >= now() - interval '15 minutes'
ORDER BY ts;

-- Panel 4: Number of late events per athlete.
SELECT athlete_id, COUNT(*) AS late_count
FROM late_event
GROUP BY athlete_id
ORDER BY late_count DESC;
