"""Reconstruct dependency waiting queues from the paired 1B write traces."""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
from statistics import mean


START = 1010
INTERVAL = 10
WRITES = 100
WARM = START + 200
END = START + INTERVAL * WRITES
MID = (WARM + END) // 2
RELEASES = {'leader_commit': 'leader_commit_ms', 'follower_commit': 'follower_commit_ms'}
DEFAULT_INPUT = (Path(__file__).resolve().parents[1] / '1b/results/1b-run-001/writes.csv')


def occupancy(intervals):
    """Count half-open intervals [arrival, release) at each virtual millisecond."""
    changes = Counter()
    for arrival, release in intervals:
        if not START <= arrival <= release:
            raise ValueError('invalid waiting interval')
        changes[arrival] += 1
        changes[release] -= 1
    last_release = max(release for _, release in intervals)
    current = 0
    counts = []
    for time in range(START, max(END, last_release + 1)):
        current += changes[time]
        counts.append(current)
    if current or min(counts) < 0 or sum(counts) != sum(r - a for a, r in intervals):
        raise ValueError('waiting-count conservation failed')
    return counts, last_release


def stats(counts, last_release):
    early = counts[WARM - START:MID - START]
    late = counts[MID - START:END - START]
    return dict(steady_mean=mean(early + late), early_mean=mean(early), late_mean=mean(late),
                peak=max(counts), wait_task_ms=sum(counts),
                drain_ms=last_release - (END - INTERVAL))


def load(path):
    groups = defaultdict(dict)
    with path.open(encoding='utf-8', newline='') as stream:
        for row in csv.DictReader(stream):
            key = (int(row['seed']), int(row['link_ms']))
            request = int(row['request'])
            arrival = int(row['ingress_ms'])
            leader, follower = (int(row[field]) for field in RELEASES.values())
            if request in groups[key] or arrival != START + request * INTERVAL or not arrival <= leader <= follower:
                raise ValueError(f'inconsistent timeline: {key}, request {request}')
            groups[key][request] = (arrival, leader, follower)
    if set(groups) != {(seed, delay) for seed in range(1, 21) for delay in (5, 50)} or any(
            set(requests) != set(range(WRITES)) for requests in groups.values()):
        raise ValueError('expected all 40 paired runs and 4,000 writes')
    return groups


def write_csv(path, rows):
    with path.open('x', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--input', type=Path, default=DEFAULT_INPUT)
    args = parser.parse_args()
    groups = load(args.input)
    runs, timelines = [], defaultdict(list)
    report = dict(input_sha256=hashlib.sha256(args.input.read_bytes()).hexdigest(),
                  steady_window_ms=[WARM, END], groups={}, paired_delta={})
    for (seed, delay), requests in sorted(groups.items()):
        for i, condition in enumerate(RELEASES, 1):
            counts, last_release = occupancy([(r[0], r[i]) for r in requests.values()])
            runs.append(dict(seed=seed, link_ms=delay, release=condition, **stats(counts, last_release)))
            timelines[delay, condition].append(counts)
    for condition in RELEASES:
        by_delay = {d: {r['seed']: r for r in runs if (r['link_ms'], r['release']) == (d, condition)} for d in (5, 50)}
        keys = ('steady_mean', 'early_mean', 'late_mean', 'peak', 'wait_task_ms', 'drain_ms')
        report['groups'][condition] = {d: {k: mean(r[k] for r in by_delay[d].values()) for k in keys} for d in by_delay}
        deltas = {k: [by_delay[50][s][k] - by_delay[5][s][k] for s in by_delay[5]] for k in keys}
        report['paired_delta'][condition] = {k: dict(mean=mean(v), min=min(v), max=max(v), positive=sum(x > 0 for x in v)) for k, v in deltas.items()}
    series = []
    for (delay, condition), traces in sorted(timelines.items()):
        for offset in range(max(map(len, traces))):
            values = [t[offset] if offset < len(t) else 0 for t in traces]
            series.append(dict(time_ms=START + offset, link_ms=delay, release=condition,
                               mean_waiting=mean(values), max_waiting=max(values)))
    args.output.mkdir(parents=True, exist_ok=False)
    write_csv(args.output / 'runs.csv', runs)
    write_csv(args.output / 'timeline.csv', series)
    (args.output / 'summary.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
