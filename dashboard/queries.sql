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

-- Panel 2: Moving average of the latest 30 heart-rate readings by selected athlete(s).
-- ${athlete:sqlstring} defaults to All.
SELECT time,
       athlete_id,
       AVG(hr_bpm) OVER (
           PARTITION BY athlete_id
           ORDER BY time
           ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
       ) AS hr_avg_30
FROM athlete_telemetry
WHERE time >= now() - interval '15 minutes'
  AND athlete_id IN (${athlete:sqlstring})
ORDER BY time;

-- Panel 3: Significant wave height (buoy b01).
SELECT time, hs_m
FROM buoy_conditions
WHERE buoy_id = 'b01'
  AND time >= now() - interval '15 minutes'
ORDER BY time;

-- Panel 4: Recent late-event alerts (one row per reading, not an aggregate count).
SELECT time, athlete_id, heat_id, reason
FROM late_event
WHERE time >= now() - interval '1 hour'
ORDER BY time DESC
LIMIT 100;

-- Panel 5: Latest scored wave per athlete and ride.
SELECT time,
       athlete_id,
       ride_id,
       score_x10 / 10.0 AS score,
       wave_height_m,
       status,
       rev
FROM (
    SELECT time,
           athlete_id,
           ride_id,
           score_x10,
           wave_height_m,
           status,
           rev,
           ROW_NUMBER() OVER (
               PARTITION BY athlete_id, ride_id
               ORDER BY rev DESC, time DESC
           ) AS revision_rank
    FROM ride_score
    WHERE time >= now() - interval '24 hours'
      AND athlete_id IN (${athlete:sqlstring})
)
WHERE revision_rank = 1
ORDER BY time DESC
LIMIT 100;
