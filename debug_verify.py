#!/usr/bin/env python3
import sys
sys.path.insert(0, '.')
sys.path.insert(0, 'scripts/verify')
import scenario as sc_mod
from kafka import KafkaConsumer, TopicPartition
import json

# Get reference
sc = sc_mod.build_scenario(2026)
exp_w, exp_late = sc.expected_windows()
print('Expected windows:', len(exp_w), 'Expected late:', len(exp_late))
unique = sc.counts()['telemetry_total']
print('Unique telemetry:', unique)

# Read Kafka topics
c = KafkaConsumer(bootstrap_servers='kafka:9092', enable_auto_commit=False,
                  value_deserializer=lambda b: json.loads(b), key_deserializer=lambda b: b.decode() if b else None)
TOPICS = {'leaderboard': 'nazare.leaderboard', 'windows': 'nazare.metrics.window', 'late': 'nazare.telemetry.late'}
out = {}
for name, topic in TOPICS.items():
    tps = [TopicPartition(topic, p) for p in sorted(c.partitions_for_topic(topic) or [])]
    c.assign(tps)
    c.seek_to_beginning(*tps)
    end = c.end_offsets(tps)
    recs = []
    while any(c.position(tp) < end[tp] for tp in tps):
        for _, batch in c.poll(timeout_ms=500).items():
            recs += [(r.key, r.value) for r in batch]
    out[name] = {key: value for key, value in recs}
c.close()

ctl = [v for v in out['leaderboard'].values() if 'event' in v and v['event'] == 'heat_start']
if not ctl:
    sys.exit('No heat_start found')
t0 = int(ctl[0]['ts'])

got_w = {(v['athlete_id'], int(v['window_start']) - t0): int(v['count']) for v in out['windows'].values() if int(v['count']) > 0}
got_late = {(v['athlete_id'], int(v['ts']) - t0) for v in out['late'].values()}

print(f'Got windows: {len(got_w)}, Got late: {len(got_late)}')
print(f'Sum got_w: {sum(got_w.values())}')
print(f'Total: {sum(got_w.values()) + len(got_late)} vs expected {unique}')

# Find mismatches
wrong = [k for k in set(got_w) | set(exp_w) if got_w.get(k) != exp_w.get(k)]
print(f'Wrong windows: {len(wrong)}')
for k in sorted(wrong)[:20]:
    print(f'  Window ({k[0]}, ws={k[1]}): got={got_w.get(k)}, exp={exp_w.get(k)}')

diff_late = got_late ^ exp_late
print(f'Late symmetric diff: {len(diff_late)}')
only_got = got_late - exp_late
only_exp = exp_late - got_late
print(f'Only in got: {len(only_got)}, Only in exp: {len(only_exp)}')
for x in sorted(list(only_got)[:10]):
    val = next((v for v in out['late'].values() if (v['athlete_id'], int(v['ts'])-t0) == x), None)
    print(f'  Extra late: {x}, val={val}')
