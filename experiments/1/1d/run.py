"""Run paired standard, probe-only, and latency-biased Raft trials."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re
from statistics import mean
import subprocess


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
MANIFEST = HERE.parent / '1a/results/1a-run-001/manifest.jsonl'
MODES = ('off', 'probe', 'biased')
STAMP = re.compile(r'\[(\d+) ms\]')
EVENT = re.compile(r'  process \d+ \| event #\d+ (.*?) \(scheduled=')
WORK = re.compile(r'WorkloadWrite request=(\d+) ')
VOTE = re.compile(r'RequestVoteResponse candidate=(\d+) voter=\d+ term=(\d+) ')
COMMIT = re.compile(r'leader committed index=(\d+) command=write-(\d+) ')
LOCAL = re.compile(r'state node=0 .* commit_index=(\d+)->(\d+)')
VALID = re.compile(r'validation: election_safety=(passed|failed) committed_log_consistency=(passed|failed) majority_replication=(passed|failed) expected_writes=(passed|failed) committed_entries=(\d+)')


def inspect(path, horizon):
    work, commits, local = {}, {}, {}
    elections = []
    attempts = penalties = requests = responses = 0
    crash = None
    checked = None
    completed = False
    trajectory = hashlib.sha256()
    event = ''
    with path.open(encoding='utf-8') as stream:
        for raw in stream:
            line = raw.rstrip()
            if line.startswith('['):
                time = int(STAMP.fullmatch(line)[1])
            elif line.startswith('  process '):
                event = EVENT.match(line)[1]
                if event.startswith('LatencyProbeRequest '):
                    requests += 1
                elif event.startswith('LatencyProbeResponse '):
                    responses += 1
                elif not event.startswith(('LatencyProbeTick', 'LatencyProbeDeadline ')):
                    trajectory.update(f'{time}:{event}\n'.encode())
                if match := WORK.match(event):
                    work[int(match[1])] = time
            elif line.startswith('    '):
                note = line.strip()
                if note == 'elected Leader: quorum reached':
                    vote = VOTE.match(event)
                    elections.append((time, int(vote[1]), int(vote[2])))
                elif note == 'started election; cast self-vote':
                    attempts += 1
                elif note.startswith('election latency penalty:'):
                    penalties += 1
                elif match := COMMIT.match(note):
                    index, request = map(int, match.groups())
                    commits.setdefault(request, (time, index))
                elif match := LOCAL.fullmatch(note):
                    old, new = map(int, match.groups())
                    for index in range(old + 1, new + 1):
                        local.setdefault(index, time)
                elif note.startswith('leader ') and ' crashed in term ' in note and crash is None:
                    crash = time
                elif note.startswith('validation:'):
                    checked = VALID.fullmatch(note).groups()
            elif line.startswith('Simulation completed; processed_events='):
                completed = True
    if not completed or checked is None or set(work) != set(range(100)):
        raise ValueError(f'incomplete trace: {path}')
    writes = []
    for request, ingress in sorted(work.items()):
        commit, index = commits.get(request, (None, None))
        visible = local.get(index)
        if commit is not None and not ingress <= commit <= horizon:
            raise ValueError('invalid Leader commit time')
        # If N0 led the commit, its own commit-index transition is the release.
        if visible is not None and not commit <= visible <= horizon:
            raise ValueError('invalid N0 commit time')
        writes.append(dict(request=request, ingress_ms=ingress, commit_ms=commit, local_ms=visible))
    after = next((time - crash for time, _, _ in elections if crash is not None and time > crash), None)
    return dict(first_ms=elections[0][0] if elections else None, first_node=elections[0][1] if elections else None,
                elections=len(elections), attempts=attempts, penalties=penalties, probe_requests=requests,
                probe_responses=responses, crash_ms=crash, recovery_ms=after,
                checks_passed=all(v == 'passed' for v in checked[:3]), writes_passed=checked[3] == 'passed',
                committed_entries=int(checked[4]), trajectory_sha256=trajectory.hexdigest()), writes


def write_csv(path, rows):
    with path.open('x', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def distribution(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    return {f'p{p}': values[(len(values) * p + 99) // 100 - 1] for p in (50, 95)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('exe', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    exe, out = args.exe.resolve(strict=True), args.output.resolve()
    manifest = MANIFEST.read_bytes()
    base = (ROOT / 'scenarios.json').read_bytes()
    cases = []
    for row in map(json.loads, manifest.splitlines()):
        if row['raft_seed'] % 10 == 1:
            cases.append(('random', row['topology_seed'], row['raft_seed'], row['latency_matrix_ms']))
    if len(cases) != 100:
        raise ValueError('expected 100 distinct 1A topologies')
    matrix = json.loads(base)['networks']['heterogeneous']['latency_matrix_ms']
    cases.extend(('crash', None, seed, matrix) for seed in range(1, 21))
    out.mkdir(parents=True, exist_ok=False)
    (out / 'configs').mkdir()
    (out / 'logs').mkdir()
    runs, writes = [], []
    for n, (suite, topology, seed, matrix) in enumerate(cases, 1):
        config = json.loads(base)
        config['cluster']['seed'] = seed
        config['networks']['heterogeneous']['latency_matrix_ms'] = matrix
        scenario = config['scenarios']['heterogeneous_writes']
        horizon = scenario['max_time_ms']
        if suite == 'crash':
            scenario['faults'] = [{'type': 'crash_leader', 'at_ms': 500}]
        name = f'{suite}-{topology or "given"}-s{seed}'
        path = out / 'configs' / (name + '.json')
        path.write_text(json.dumps(config, indent=2) + '\n', encoding='utf-8')
        for mode in MODES:
            log = out / 'logs' / f'{name}-{mode}.log'
            process = subprocess.run([str(exe), '--scenario', 'heterogeneous_writes', '--config', str(path),
                                      '--latency-election', mode, '--event-log', str(log)],
                                     capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=60)
            result, trace = inspect(log, horizon)
            if process.returncode != int(not (result['checks_passed'] and result['writes_passed'])):
                raise ValueError(f'CLI status disagrees with completed validation: {log}\n{process.stderr}')
            ids = dict(suite=suite, topology_seed=topology, raft_seed=seed, mode=mode)
            observation_end = 1000
            waiting = sum(max(0, min(r['local_ms'] if r['local_ms'] is not None else observation_end, observation_end) - r['ingress_ms']) for r in trace) / observation_end if suite == 'random' else None
            runs.append(dict(**ids, **result, committed_writes=sum(r['commit_ms'] is not None for r in trace),
                             local_writes=sum(r['local_ms'] is not None for r in trace), mean_waiting_first_second=waiting))
            writes.extend(dict(**ids, **r) for r in trace)
        if n % 20 == 0:
            print(f'{n}/{len(cases)} matched cases', flush=True)
    write_csv(out / 'runs.csv', runs)
    write_csv(out / 'writes.csv', writes)
    report = dict(exe_sha256=hashlib.sha256(exe.read_bytes()).hexdigest(),
                  manifest_sha256=hashlib.sha256(manifest).hexdigest(), scenarios_sha256=hashlib.sha256(base).hexdigest())
    for suite in ('random', 'crash'):
        report[suite] = {}
        for mode in MODES:
            group = [r for r in runs if r['suite'] == suite and r['mode'] == mode]
            trace = [r for r in writes if r['suite'] == suite and r['mode'] == mode]
            info = dict(runs=len(group), safety_passes=sum(r['checks_passed'] for r in group), all_writes_passes=sum(r['writes_passed'] for r in group),
                        committed_writes=sum(r['committed_writes'] for r in group), first_election_ms=distribution(r['first_ms'] for r in group),
                        first_election_missing=sum(r['first_ms'] is None for r in group), attempts=sum(r['attempts'] for r in group),
                        elections=sum(r['elections'] for r in group), penalties=sum(r['penalties'] for r in group),
                        processed_probe_packets=sum(r['probe_requests'] + r['probe_responses'] for r in group))
            if suite == 'random':
                info.update(local_writes=sum(r['local_writes'] for r in group),
                            ingress_to_local_commit_ms=distribution(r['local_ms'] - r['ingress_ms'] for r in trace if r['local_ms'] is not None),
                            mean_waiting_first_second=mean(r['mean_waiting_first_second'] for r in group))
            else:
                info.update(crashes=sum(r['crash_ms'] is not None for r in group),
                            recovered=sum(r['recovery_ms'] is not None for r in group),
                            recovery_ms=distribution(r['recovery_ms'] for r in group))
            report[suite][mode] = info
    report['off_probe_matching_raft_trajectories'] = sum(runs[i]['trajectory_sha256'] == runs[i+1]['trajectory_sha256'] for i in range(0, len(runs), 3))
    (out / 'summary.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
