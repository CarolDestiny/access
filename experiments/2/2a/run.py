#!/usr/bin/env python3
"""Collect paired, unthrottled Raft event-load measurements."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import platform
import re
import subprocess


NODES = 5
START_MS, END_MS, WINDOW_MS = 1000, 6000, 100
STOP_MS = 6500
INTERVAL_MS = 10
WRITES = END_MS // INTERVAL_MS
MODES = ('idle', 'write')
METRICS = (
    'handled_events', 'client_write', 'inline_client_write', 'heartbeat_timer', 'election_timer',
    'vote_request', 'vote_response', 'append_empty_received',
    'append_data_received', 'append_response', 'append_response_advancing_commit',
    'append_empty_sent', 'append_data_sent', 'entries_sent', 'entries_received',
    'entries_appended', 'leader_entries_committed',
)
TIME = re.compile(r'\[(\d+) ms\]')
PROCESS = re.compile(r'  process (\d+) \| event #\d+ (\w+)(.*?) \(scheduled=.*\)')
SEND = re.compile(r'    enqueue #\d+ AppendEntriesRequest\b(.*)')
INLINE_WRITE = re.compile(r'    local ClientWrite request=\d+ target=(\d+) executed inline')
STATE = re.compile(r'    state node=(\d+) role=(\w+)->(\w+) .* commit_index=(\d+)->(\d+)')
APPENDED = re.compile(r'    appended log indexes (\d+)\.\.(\d+)')
VALIDATION = re.compile(
    r'    validation: election_safety=passed committed_log_consistency=passed '
    r'majority_replication=passed expected_writes=passed committed_entries=(\d+)'
)
EVENTS = {
    'ClientWrite': ('target', 'client_write'),
    'HeartbeatTimeout': ('leader', 'heartbeat_timer'),
    'ElectionTimeout': ('node', 'election_timer'),
    'RequestVoteRequest': ('target', 'vote_request'),
    'RequestVoteResponse': ('candidate', 'vote_response'),
    'AppendEntriesRequest': ('follower', None),
    'AppendEntriesResponse': ('leader', 'append_response'),
}
GLOBAL = {'WorkloadWrite', 'ClientWriteResponse', 'Stop'}


def number(text, field):
    match = re.search(rf'\b{field}=(\d+)\b', text)
    if not match:
        raise ValueError(f'missing {field}: {text}')
    return int(match[1])


def digest(path):
    hasher = hashlib.sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            hasher.update(block)
    return hasher.hexdigest()


def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n', encoding='utf-8')


def event_blocks(path, expected_writes):
    """Yield completed dispatches with their processing time and nested lines."""
    now, count, validated, stopped, completed = None, 0, False, False, False
    arrival = 0
    event = None
    with path.open(encoding='utf-8') as source:
        for raw in source:
            line = raw.rstrip('\n')
            if match := TIME.fullmatch(line):
                if event is not None or (now is not None and int(match[1]) <= now):
                    raise ValueError('invalid time boundary')
                now = int(match[1])
            elif match := PROCESS.fullmatch(line):
                if stopped or event is not None or now is None or int(match[1]) != count + 1:
                    raise ValueError('invalid dispatch sequence')
                count += 1
                event = (now, match[2], match[3], [])
                if match[2] == 'WorkloadWrite':
                    if number(match[3], 'request') != arrival or now != (arrival + 1) * INTERVAL_MS:
                        raise ValueError('unexpected workload arrival')
                    arrival += 1
            elif line.startswith('    result='):
                if event is None:
                    raise ValueError('result without dispatch')
                stopped = event[1] == 'Stop'
                expected = '    result=simulation_stopped' if stopped else '    result=processed'
                if line != expected or (stopped and now != STOP_MS):
                    raise ValueError(f'unexpected dispatch result: {line}')
                yield event
                event = None
            elif line.startswith('    validation:'):
                match = VALIDATION.fullmatch(line)
                if (validated or event is None or event[1] != 'Stop' or not match
                        or int(match[1]) != expected_writes):
                    raise ValueError(f'invalid simulator validation: {line}')
                validated = True
            elif event is not None:
                event[3].append(line)
            elif line == f'Simulation completed; processed_events={count}':
                completed = True
            elif line and not line.startswith(('  enqueue ', '  scenario=')):
                raise ValueError(f'unrecognized trace line: {line}')
    if event is not None or not (validated and stopped and completed) or arrival != expected_writes:
        raise ValueError('incomplete trace or unexpected workload count')


def inspect_trace(path, expected_writes):
    windows = [{key: [0] * NODES for key in METRICS}
               for _ in range((END_MS - START_MS) // WINDOW_MS)]
    elections = []
    changes = []
    for now, kind, fields, notes in event_blocks(path, expected_writes):
        if kind not in EVENTS and kind not in GLOBAL:
            raise ValueError(f'unexpected event kind: {kind}')
        states = [match for note in notes if (match := STATE.fullmatch(note))]
        for state in states:
            node, before, after = int(state[1]), state[2], state[3]
            if before != after:
                changes.append((now, node, before, after))
                if after == 'Leader':
                    elections.append((now, node))
        if not START_MS <= now < END_MS:
            continue
        bucket = windows[(now - START_MS) // WINDOW_MS]
        if kind in EVENTS:
            field, metric = EVENTS[kind]
            node = number(fields, field)
            ignored_timer = kind.endswith('Timeout') and any(
                note.startswith('    ignored:') for note in notes)
            if not ignored_timer:
                bucket['handled_events'][node] += 1
                if metric is not None:
                    bucket[metric][node] += 1
            if kind == 'AppendEntriesRequest':
                entries = number(fields, 'entries')
                bucket['append_data_received' if entries else 'append_empty_received'][node] += 1
                bucket['entries_received'][node] += entries
                for note in notes:
                    if match := APPENDED.fullmatch(note):
                        bucket['entries_appended'][node] += int(match[2]) - int(match[1]) + 1
            elif kind == 'ClientWrite':
                bucket['entries_appended'][node] += sum(
                    note.startswith('    leader appended request=') for note in notes)
            elif kind == 'AppendEntriesResponse':
                advanced = sum(int(state[5]) - int(state[4]) for state in states
                               if int(state[1]) == node and state[2] == state[3] == 'Leader')
                if advanced > 0:
                    bucket['append_response_advancing_commit'][node] += 1
                    bucket['leader_entries_committed'][node] += advanced
        for note in notes:
            if kind == 'WorkloadWrite' and (match := INLINE_WRITE.fullmatch(note)):
                node = int(match[1])
                bucket['client_write'][node] += 1
                bucket['inline_client_write'][node] += 1
                bucket['handled_events'][node] += 1
                bucket['entries_appended'][node] += sum(
                    detail.startswith('    leader appended request=') for detail in notes)
            if match := SEND.fullmatch(note):
                leader = number(match[1], 'leader')
                entries = number(match[1], 'entries')
                bucket['append_data_sent' if entries else 'append_empty_sent'][leader] += 1
                bucket['entries_sent'][leader] += entries

    roles = ['Follower'] * NODES
    changed_in_window = False
    for now, node, before, after in changes:
        if now < START_MS:
            roles[node] = after
        elif now < END_MS:
            changed_in_window = True
    leaders = [node for node, role in enumerate(roles) if role == 'Leader']
    stable = len(leaders) == 1 and roles.count('Follower') == NODES - 1 and not changed_in_window
    return windows, elections, leaders[0] if stable else None


def configuration(seed, writes):
    return {
        'cluster': {'nodes': NODES, 'seed': seed, 'election_timeout_ms': [150, 300],
                    'heartbeat_interval_ms': 50},
        'networks': {'homogeneous': {'delay_ms': 5, 'jitter_ms': 2}},
        'scenarios': {'load': {'network': 'homogeneous', 'faults': [], 'max_time_ms': STOP_MS,
                               'workload': {'writes': writes, 'interval_ms': INTERVAL_MS}}},
    }


def run_case(binary, output, seed, mode):
    writes = WRITES if mode == 'write' else 0
    name = f'{seed:03d}-{mode}'
    config = output / 'configs' / f'{name}.json'
    log = output / 'logs' / f'{name}.log'
    dump(config, configuration(seed, writes))
    result = subprocess.run([str(binary), '--config', str(config), '--scenario', 'load',
                             '--event-log', str(log)], capture_output=True, text=True, timeout=120)
    if result.returncode != 0:
        raise ValueError(f'{name}: simulator exit {result.returncode}\n{result.stdout}{result.stderr}')
    try:
        windows, elections, leader = inspect_trace(log, writes)
    except ValueError as error:
        raise ValueError(f'{name}: {error}') from error
    return windows, {
        'seed': seed, 'mode': mode, 'writes': writes, 'stable_leader': leader,
        'elections': elections, 'config': config.relative_to(output).as_posix(),
        'config_sha256': digest(config), 'log': log.relative_to(output).as_posix(),
    }


def csv_write(path, fields, rows):
    with path.open('w', encoding='utf-8', newline='') as out:
        writer = csv.writer(out, lineterminator='\n')
        writer.writerow(fields)
        writer.writerows(rows)


def collect(binary, output, seeds):
    output.mkdir(parents=True, exist_ok=False)
    for folder in ('configs', 'logs'):
        (output / folder).mkdir()
    binary_hash = digest(binary)
    runs, window_rows, node_rows, pair_rows = [], [], [], []
    for seed in seeds:
        cases = {mode: run_case(binary, output, seed, mode) for mode in MODES}
        leaders = {run['stable_leader'] for _, run in cases.values()}
        paired = len(leaders) == 1 and None not in leaders
        for mode, (windows, run) in cases.items():
            runs.append(dict(run, paired=paired))
            if not paired:
                continue
            leader = run['stable_leader']
            for node in range(NODES):
                role = 'leader' if node == leader else 'follower'
                for index, bucket in enumerate(windows):
                    window_rows.append((seed, mode, node, role, START_MS + index * WINDOW_MS,
                                        *(bucket[metric][node] for metric in METRICS)))
                for metric in METRICS:
                    values = [bucket[metric][node] for bucket in windows]
                    node_rows.append((seed, mode, node, role, metric, sum(values) / len(values), max(values)))
        if paired:
            leader = next(iter(leaders))
            for metric in METRICS:
                means = {}
                for mode, (windows, _) in cases.items():
                    counts = [sum(bucket[metric][node] for bucket in windows) for node in range(NODES)]
                    leaders_mean = counts[leader] / len(windows)
                    follower_mean = (sum(counts) - counts[leader]) / (len(windows) * (NODES - 1))
                    means[mode] = (leaders_mean, follower_mean)
                    pair_rows.append((seed, mode, metric, leaders_mean, follower_mean,
                                      leaders_mean / follower_mean if follower_mean else None))
                pair_rows.append((seed, 'write_minus_idle', metric,
                                  means['write'][0] - means['idle'][0],
                                  means['write'][1] - means['idle'][1], None))
    if digest(binary) != binary_hash:
        raise ValueError('simulator binary changed during the batch')
    csv_write(output / 'windows.csv', ('seed', 'mode', 'node', 'role', 'start_ms', *METRICS), window_rows)
    csv_write(output / 'nodes.csv', ('seed', 'mode', 'node', 'role', 'metric', 'mean', 'peak'), node_rows)
    csv_write(output / 'pairs.csv', ('seed', 'mode', 'metric', 'leader_mean', 'follower_mean', 'ratio'), pair_rows)
    summary = []
    for mode in MODES:
        for role in ('leader', 'follower'):
            for metric in METRICS:
                rows = [row for row in node_rows if row[1] == mode and row[3:5] == (role, metric)]
                if rows:
                    summary.append({'mode': mode, 'role': role, 'metric': metric, 'node_runs': len(rows),
                                    'mean': sum(row[5] for row in rows) / len(rows),
                                    'peak': max(row[6] for row in rows)})
    included = sum(run['mode'] == 'idle' and run['paired'] for run in runs)
    dump(output / 'summary.json', {
        'binary_sha256': binary_hash, 'script_sha256': digest(Path(__file__)),
        'platform': platform.platform(), 'python': platform.python_version(),
        'window': {'start_ms': START_MS, 'end_ms_exclusive': END_MS, 'width_ms': WINDOW_MS},
        'seeds': seeds, 'included_pairs': included, 'excluded_pairs': len(seeds) - included,
        'runs': runs, 'metrics': summary,
    })
    print(f'{len(runs)} runs; {included}/{len(seeds)} stable pairs; output: {output}')
    return 0 if included else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('output', type=Path, help='new output directory')
    parser.add_argument('--seeds', type=int, nargs='+', default=list(range(1, 21)))
    args = parser.parse_args()
    if len(set(args.seeds)) != len(args.seeds) or any(not 0 <= seed < 2**64 for seed in args.seeds):
        parser.error('seeds must be unique unsigned 64-bit integers')
    try:
        return collect(args.binary.resolve(strict=True), args.output.resolve(), args.seeds)
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    raise SystemExit(main())
