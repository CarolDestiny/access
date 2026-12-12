"""Replay balanced dependent tasks against 1D per-node commit traces."""
import argparse
from collections import defaultdict
import csv
import hashlib
import json
import math
from pathlib import Path
import re
from statistics import mean


TIME = re.compile(r'\[(\d+) ms\]')
WRITE = re.compile(r'  process .* WorkloadWrite request=(\d+) ')
COMMIT = re.compile(r'    leader committed index=(\d+) command=write-(\d+) ')
STATE = re.compile(r'    state node=(\d+) .* commit_index=(\d+)->(\d+)')
CRASH = re.compile(r'    leader (\d+) crashed in term ')
MODES = ('off', 'probe', 'biased')
DEADLINE = 3000
ACTIVE_END = 1010


def inspect(path):
    arrivals, indices, local = {}, {}, defaultdict(dict)
    crash = None
    complete = False
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            if m := TIME.fullmatch(line.rstrip()):
                time = int(m[1])
            elif m := WRITE.match(line):
                arrivals[int(m[1])] = time
            elif m := COMMIT.match(line):
                index, request = map(int, m.groups())
                if indices.setdefault(request, index) != index:
                    raise ValueError(f'inconsistent committed index: {path}')
            elif m := STATE.fullmatch(line.rstrip()):
                node, old, new = map(int, m.groups())
                if new < old:
                    raise ValueError(f'commit index rolled back: {path}')
                for index in range(old + 1, new + 1):
                    local[node].setdefault(index, time)
            elif m := CRASH.match(line):
                if crash is not None:
                    raise ValueError(f'multiple crashes: {path}')
                crash = (time, int(m[1]))
            elif line.startswith('Simulation completed;'):
                complete = True
    if not complete or arrivals != {i: 10 * (i + 1) for i in range(100)} or len(set(indices.values())) != len(indices):
        raise ValueError(f'invalid trace: {path}')
    return arrivals, indices, local, crash


def quantiles(tasks):
    # A common relative deadline makes observed values a prefix of the distribution.
    observed = sorted(t['wait_ms'] for t in tasks if t['wait_ms'] is not None)
    return {f'p{p}_ms': observed[k-1] if (k := math.ceil(p * len(tasks) / 100)) <= len(observed) else None
            for p in (50, 99)}


def rows_to_csv(path, rows):
    with path.open('x', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path, help='1D run directory containing logs and runs.csv')
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    pairs = defaultdict(dict)
    with (args.source / 'runs.csv').open(newline='', encoding='utf-8') as stream:
        for row in csv.DictReader(stream):
            pairs[row['suite'], row['topology_seed'], row['raft_seed']][row['mode']] = row
    tasks, nodes, runs = [], [], []
    skipped = defaultdict(int)
    for (suite, topology, seed), modes in sorted(pairs.items()):
        first = {int(r['first_ms']) for r in modes.values()}
        if set(modes) != set(MODES) or len(first) != 1:
            raise ValueError('expected matched run-003 first elections')
        prefix = f'{suite}-{topology or "given"}-s{seed}'
        paths = {m: args.source / 'logs' / f'{prefix}-{m}.log' for m in MODES}
        traces = {m: inspect(path) for m, path in paths.items()}
        crashes = {trace[3] for trace in traces.values()}
        if len(crashes) != 1:
            raise ValueError(f'unmatched failures: {prefix}')
        crash = crashes.pop()
        if suite == 'crash' and crash is None:
            skipped['no_actual_crash'] += 1
            continue
        start = crash[0] if crash else first.pop() + 100
        live = [i for i in range(5) if crash is None or i != crash[1]]
        arrivals = traces['off'][0]
        # Rotate the starting replica by seed to distribute remainder tasks across nodes.
        eligible = [(request, time) for request, time in arrivals.items() if start < time < ACTIVE_END]
        if not eligible:
            skipped['no_post_warmup_writes'] += 1
            continue
        for mode, (_, indices, local, _) in traces.items():
            key = dict(suite=suite, topology_seed=topology, raft_seed=seed, mode=mode)
            per_node = defaultdict(list)
            for position, (request, time) in enumerate(eligible):
                node = live[(position + int(seed)) % len(live)]
                ready = local[node].get(indices.get(request))
                if ready is not None and ready < time:
                    raise ValueError(f'write ready before arrival: {prefix}')
                wait = ready - time if ready is not None and ready <= time + DEADLINE else None
                task = dict(**key, node=node, request=request, ingress_ms=time, wait_ms=wait)
                per_node[node].append(task)
                tasks.append(task)
            averages, followup_averages = [], []
            for node in live:
                group = per_node[node]
                waiting = []
                for t in range(start, ACTIVE_END):
                    waiting.append(sum(x['ingress_ms'] <= t and (x['wait_ms'] is None or t < x['ingress_ms'] + x['wait_ms']) for x in group))
                averages.append(mean(waiting))
                # Queue area equals the sum of waiting intervals; cap each at the shared deadline.
                followup = sum(x['wait_ms'] if x['wait_ms'] is not None else DEADLINE for x in group)
                followup_averages.append(followup / (ACTIVE_END - start + DEADLINE))
                nodes.append(dict(**key, node=node, offered=len(group), ready=sum(x['wait_ms'] is not None for x in group),
                                  mean_waiting=averages[-1], peak_waiting=max(waiting),
                                  followup_mean_waiting=followup_averages[-1],
                                  **(quantiles(group) if group else dict(p50_ms=None, p99_ms=None))))
            runs.append(dict(**key, offered=len(eligible), mean_total_waiting=sum(averages),
                             node_mean_waiting_range=max(averages)-min(averages),
                             followup_mean_total_waiting=sum(followup_averages),
                             followup_node_mean_waiting_range=max(followup_averages)-min(followup_averages)))
    report = dict(source_runs_sha256=hashlib.sha256((args.source / 'runs.csv').read_bytes()).hexdigest(),
                  followup_ms=DEADLINE, skipped=dict(skipped), suites={})
    for suite in ('random', 'crash'):
        report['suites'][suite] = {}
        for mode in MODES:
            group = [t for t in tasks if (t['suite'], t['mode']) == (suite, mode)]
            run = [r for r in runs if (r['suite'], r['mode']) == (suite, mode)]
            report['suites'][suite][mode] = dict(runs=len(run), tasks=len(group),
                ready=sum(t['wait_ms'] is not None for t in group), **quantiles(group),
                mean_total_waiting=mean(r['mean_total_waiting'] for r in run),
                mean_node_waiting_range=mean(r['node_mean_waiting_range'] for r in run),
                followup_mean_total_waiting=mean(r['followup_mean_total_waiting'] for r in run),
                followup_mean_node_waiting_range=mean(r['followup_node_mean_waiting_range'] for r in run))
    assert all(report['suites'][suite]['off'] == report['suites'][suite]['probe'] for suite in report['suites'])
    args.output.mkdir(parents=True, exist_ok=False)
    for name, rows in (('tasks', tasks), ('nodes', nodes), ('runs', runs)):
        rows_to_csv(args.output / f'{name}.csv', rows)
    (args.output / 'summary.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
