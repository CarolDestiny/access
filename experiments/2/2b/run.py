#!/usr/bin/env python3
"""Collect fixed-workload Raft capacity baselines for Experiment 2B."""

import argparse
from collections import Counter, deque
import csv
import hashlib
import json
from pathlib import Path
import platform
import re
import runpy
import subprocess
import zipfile


BASE = runpy.run_path(str(Path(__file__).resolve().parents[1] / '2a' / 'run.py'))
NODES = BASE['NODES']
START, END, STOP = BASE['START_MS'], BASE['END_MS'], BASE['STOP_MS']
WIDTH = BASE['WINDOW_MS']
LIMITS = (0, 1, 2, 3, 4, 8, 16)
CAP = re.compile(r'  capacity (arrival|service|cutoff) at=(\d+) node=(\d+)(?: event=(\d+))? depth=(\d+)(?: wait=(\d+))?')
BOOST = re.compile(r'  capacity boost at=(\d+) node=(-?\d+) limit=(\d+)')
STABLE_VALIDATION = re.compile(r'    validation: election_safety=(passed|failed) committed_log_consistency=(passed|failed) majority_replication=(passed|failed) expected_writes=(passed|failed) committed_entries=(\d+)')
COMMIT = re.compile(r'    leader committed index=\d+ command=write-(\d+) quorum_through=\d+ quorum_nodes=[\d,]+')
WINDOW_FIELDS = ('start_ms', 'node', 'arrivals', 'services', 'delayed', 'wait_ms_sum', 'wait_ms_max', 'depth_end', 'depth_peak')


def require(condition, text):
    if not condition:
        raise ValueError(text)


def percentile(values, n):
    return sorted(values)[(len(values) * n + 99) // 100 - 1] if values else None


def inspect(path, writes, limit, boost):
    queues = [deque() for _ in range(NODES)]
    depth = [0] * NODES
    windows = []
    stats = [Counter() for _ in range(NODES)]
    start_depth = [0] * NODES
    end_depth = None
    arrivals, commits = {}, {}
    elections, roles, role_changes = [], ['Follower'] * NODES, []
    prewindow_roles = None
    now, event, handled = None, None, 0
    validation, stop, completed = None, False, False
    boost_record, cutoffs = None, {}
    service_time, used = -1, [0] * NODES
    mark = START + WIDTH
    pending_service = None
    activity = Counter()

    def advance(at):
        nonlocal mark, stats, end_depth
        while mark <= min(at, END):
            for node, row in enumerate(stats):
                windows.append((mark - WIDTH, node, row['arrivals'], row['services'], row['delayed'],
                                row['wait_ms_sum'], row['wait_ms_max'], depth[node],
                                max(row['depth_peak'], start_depth[node] if mark == START + WIDTH else 0)))
            stats = [Counter(depth_peak=value) for value in depth]
            if mark == END:
                end_depth = depth.copy()
            mark += WIDTH

    with path.open(encoding='utf-8') as source:
        for raw in source:
            line = raw.rstrip('\n')
            if match := CAP.fullmatch(line):
                kind, at, node, seq, size, wait = match.groups()
                at, node, size = int(at), int(node), int(size)
                require(limit and event is None and 0 <= node < NODES and (now is None or at >= now), 'unexpected capacity record')
                advance(at)
                if at < START:
                    start_depth[node] = size
                queue = queues[node]
                if kind == 'arrival':
                    queue.append((int(seq), at))
                elif kind == 'service':
                    require(bool(queue), 'service from empty queue')
                    first, arrival = queue.popleft()
                    wait = int(wait)
                    require((first, at - arrival) == (int(seq), wait) and pending_service is None, 'FIFO or wait mismatch')
                    pending_service = (first, wait, at, node)
                    if service_time != at:
                        service_time, used = at, [0] * NODES
                    used[node] += 1
                    cap = boost if boost_record == node and at >= START else limit
                    require(used[node] <= cap, 'per-node service limit exceeded')
                else:
                    require(at == STOP and node not in cutoffs, 'unexpected cutoff')
                    cutoffs[node] = size
                require(len(queue) == size, 'queue depth mismatch')
                depth[node] = size
                if START <= at < END:
                    row = stats[node]
                    row['depth_peak'] = max(row['depth_peak'], size, start_depth[node] if mark == START + WIDTH else 0)
                    if kind == 'arrival':
                        row['arrivals'] += 1
                    elif kind == 'service':
                        row['services'] += 1
                        row['delayed'] += wait > 0
                        row['wait_ms_sum'] += wait
                        row['wait_ms_max'] = max(row['wait_ms_max'], wait)
                continue
            if '  capacity ' in line[:11]:
                match = BOOST.fullmatch(line)
                require(match and boost and boost_record is None and int(match[1]) == START and int(match[3]) == boost, 'invalid boost record')
                boost_record = int(match[2])
                continue
            if match := BASE['TIME'].fullmatch(line):
                require(event is None and (now is None or int(match[1]) > now), 'invalid time boundary')
                now = int(match[1])
                advance(now)
            elif match := BASE['PROCESS'].fullmatch(line):
                require(event is None and not stop and now is not None and int(match[1]) == handled + 1, 'dispatch sequence error')
                handled += 1
                kind, fields = match[2], match[3]
                target = BASE['number'](fields, BASE['EVENTS'][kind][0]) if kind in BASE['EVENTS'] else None
                require(kind in BASE['EVENTS'] or kind in BASE['GLOBAL'], f'unexpected event {kind}')
                if limit and target is not None:
                    service_id = int(line.split('event #', 1)[1].split(' ', 1)[0])
                    wait_match = re.search(r'capacity_wait=(\d+)ms', line)
                    require(wait_match and pending_service == (service_id, int(wait_match[1]), now, target), 'capacity service and dispatch differ')
                    pending_service = None
                else:
                    require(pending_service is None, 'service lacks dispatch')
                if now >= START and prewindow_roles is None:
                    prewindow_roles = roles.copy()
                if kind == 'WorkloadWrite':
                    request = BASE['number'](fields, 'request')
                    require(request == len(arrivals) and now == (request + 1) * BASE['INTERVAL_MS'], 'unexpected workload arrival')
                    arrivals[request] = now
                if kind == 'Stop':
                    require(now == STOP and (not limit or len(cutoffs) == NODES), 'unexpected simulation stop')
                event = (kind, target, fields)
            elif line.startswith('    result='):
                require(event is not None, 'event result outside dispatch')
                stop = event[0] == 'Stop'
                require(line == ('    result=simulation_stopped' if stop else '    result=processed'), 'unexpected dispatch result')
                event = None
            elif match := STABLE_VALIDATION.fullmatch(line):
                require(event and event[0] == 'Stop' and validation is None, 'unexpected validation record')
                validation = dict(zip(('election_safety', 'committed_log_consistency', 'majority_replication', 'expected_writes', 'committed_entries'), (*match.groups()[:4], int(match[5]))))
            elif match := BASE['STATE'].fullmatch(line):
                node, before, after = int(match[1]), match[2], match[3]
                require(event and roles[node] == before, 'inconsistent role transition')
                roles[node] = after
                if before != after and START <= now < END:
                    role_changes.append([now, node, before, after])
                if before != 'Leader' and after == 'Leader':
                    elections.append([now, node])
            elif match := COMMIT.fullmatch(line):
                commits.setdefault(int(match[1]), now)
            elif line == f'Simulation completed; processed_events={handled}':
                completed = True
            if event and START <= now < END:
                kind, target, fields = event
                if line.startswith('  process ') and target is not None:
                    metric = kind
                    if kind == 'AppendEntriesRequest':
                        entries = BASE['number'](fields, 'entries')
                        metric += 'Data' if entries else 'Empty'
                        activity[target, 'entries_received'] += entries
                    activity[target, metric] += 1
                elif match := BASE['INLINE_WRITE'].fullmatch(line):
                    activity[int(match[1]), 'ClientWrite'] += 1
                elif match := BASE['SEND'].fullmatch(line):
                    leader = BASE['number'](match[1], 'leader')
                    entries = BASE['number'](match[1], 'entries')
                    activity[leader, 'append_data_sent' if entries else 'append_empty_sent'] += 1
                    activity[leader, 'entries_sent'] += entries
                elif target is not None and kind.endswith('Timeout') and line.startswith('    ignored:'):
                    activity[target, 'ignored_' + kind] += 1
    require(completed and stop and validation is not None and len(arrivals) == writes and len(windows) == NODES * ((END - START) // WIDTH), 'incomplete run')
    require(set(commits) <= set(arrivals) and all(commits[i] >= arrivals[i] for i in commits), 'commit without a prior write')
    require(not boost or boost_record is not None, 'missing boost decision')
    require(end_depth is not None, 'missing end-of-window depth')
    cohort = [i for i, at in arrivals.items() if START <= at < END]
    latencies = [commits[i] - arrivals[i] for i in cohort if i in commits]
    committed_in_window = sum(START <= at < END for at in commits.values())
    require(prewindow_roles is not None, 'missing roles')
    leaders = [i for i, role in enumerate(prewindow_roles or []) if role == 'Leader']
    return windows, activity, {
        'validation': validation, 'elections': elections, 'leader_at_window_start': leaders[0] if len(leaders) == 1 else None,
        'role_changes_in_window': role_changes, 'boosted_node': boost_record,
        'cutoff_depth': [cutoffs.get(i, 0) for i in range(NODES)],
        'window_end_depth': end_depth, 'unique_committed_by_cutoff': len(commits),
        'offered_in_window': len(cohort), 'unique_commits_in_window': committed_in_window,
        'commits_per_second': committed_in_window * 1000 / (END - START),
        'cohort_committed_by_cutoff': len(latencies), 'cohort_uncommitted_at_cutoff': len(cohort) - len(latencies),
        'observed_commit_p50_ms': percentile(latencies, 50), 'observed_commit_p99_ms': percentile(latencies, 99),
    }


def archive_hashes(path):
    with zipfile.ZipFile(path) as archive:
        hashes = json.loads(archive.read('provenance/sha256.json'))
    return hashes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--reference-2a', type=Path, help='optional local 2A archive for byte-exact unlimited comparisons')
    parser.add_argument('--seeds', nargs='+', type=int, default=list(range(1, 21)))
    parser.add_argument('--limits', nargs='+', type=int, default=list(LIMITS), help='0 denotes unlimited; diagnosis needs 2')
    args = parser.parse_args()
    if (len(set(args.seeds)) != len(args.seeds) or any(not 0 <= s < 2**64 for s in args.seeds)
            or len(set(args.limits)) != len(args.limits) or any(not 0 <= n < 2**32 for n in args.limits)):
        parser.error('seeds and limits must be unique unsigned integers in range')
    binary = args.binary.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    for sub in ('configs', 'logs'):
        (output / sub).mkdir()
    hashes = archive_hashes(args.reference_2a) if args.reference_2a else {}
    digest = BASE['digest']
    binary_hash = digest(binary)
    fields = ('seed', 'mode', 'limit', 'boost')
    runs, rows, counts = [], [], []
    for seed in args.seeds:
        prefix_hash = None
        for mode in BASE['MODES']:
            writes = BASE['WRITES'] if mode == 'write' else 0
            config = output / 'configs' / f'{seed:03d}-{mode}.json'
            BASE['dump'](config, BASE['configuration'](seed, writes))
            for limit, boost in [(limit, 0) for limit in args.limits] + ([(2, 16)] if mode == 'write' and 2 in args.limits else []):
                identity = (seed, mode, limit, boost)
                log = output / 'logs' / f'{seed:03d}-{mode}-{limit}-{boost}.log'
                cmd = [str(binary), '--config', str(config), '--scenario', 'load', '--event-log', str(log)]
                if limit:
                    cmd += ['--events-per-ms', str(limit)]
                if boost:
                    cmd += ['--boost-leader', str(boost)]
                call = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
                try:
                    windows, activity, result = inspect(log, writes, limit, boost)
                    passed = all(value == 'passed' for key, value in result['validation'].items() if key != 'committed_entries')
                    require(call.returncode == (0 if passed else 1), 'exit status differs from completed validation')
                    if mode == 'write' and limit == 2:
                        prefix = hashlib.sha256()
                        with log.open('rb') as source:
                            for line in source:
                                if (match := BASE['TIME'].fullmatch(line.decode().rstrip())) and int(match[1]) >= START:
                                    break
                                if (match := CAP.fullmatch(line.decode().rstrip())) and int(match[2]) >= START:
                                    break
                                if line.startswith(b'  capacity boost '):
                                    break
                                prefix.update(line)
                        if boost:
                            require(prefix.hexdigest() == prefix_hash, 'diagnosis diverged before intervention')
                            expected = result['leader_at_window_start']
                            require(result['boosted_node'] == (-1 if expected is None else expected), 'boost did not target the leader at intervention')
                        else:
                            prefix_hash = prefix.hexdigest()
                    reference = f'logs/{seed:03d}-{mode}.log'
                    comparison = None
                    if not limit and reference in hashes:
                        comparison = digest(log) == hashes[reference]
                        require(comparison, 'unlimited trace differs from 2A archive')
                        require(digest(config) == hashes[f'configs/{seed:03d}-{mode}.json'], 'unlimited configuration differs from 2A archive')
                except (ValueError, OSError) as error:
                    raise ValueError(f'{identity}: {error}\n{call.stdout}{call.stderr}') from error
                rows.extend((*identity, *row) for row in windows)
                counts.extend((*identity, node, metric, value) for (node, metric), value in sorted(activity.items()))
                runs.append(dict(zip(fields, identity), **result, config=config.relative_to(output).as_posix(),
                                 config_sha256=digest(config), log=log.relative_to(output).as_posix(), matches_2a=comparison))
    require(digest(binary) == binary_hash, 'simulator binary changed during the batch')
    BASE['csv_write'](output / 'queues.csv', (*fields, *WINDOW_FIELDS), rows)
    BASE['csv_write'](output / 'activity.csv', (*fields, 'node', 'metric', 'count'), counts)
    BASE['dump'](output / 'summary.json', {
        'binary_sha256': binary_hash, 'script_sha256': digest(Path(__file__)), 'source_2a_script_sha256': digest(Path(BASE['__file__'])),
        'platform': platform.platform(), 'python': platform.python_version(), 'window_ms': [START, END, WIDTH],
        'seeds': args.seeds, 'limits': args.limits, 'runs': runs,
    })
    print(f'{len(runs)} runs; {sum(r["matches_2a"] is True for r in runs)} unlimited traces match 2A; output: {output}')


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.TimeoutExpired, zipfile.BadZipFile) as error:
        raise SystemExit(str(error)) from error
