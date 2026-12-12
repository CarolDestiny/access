"""Paired direction check, not a replacement for the archived 2A/2B batches."""
import argparse
from concurrent.futures import ProcessPoolExecutor
import csv
import json
from pathlib import Path
import re
import runpy
import statistics
import subprocess

HERE = Path(__file__).resolve().parent
B = runpy.run_path(str(HERE.parent / '2b' / 'run.py'))
A = B['BASE']
A['EVENTS']['AckTimeout'] = ('follower', 'ack_timer')
MODES = {'G0': [], 'G1': ['--ack-delay-ms', '20'], 'G3': ['--pressure-ack-ms', '20'],
         'G4': ['--quorum-ack-ms', '20'], 'G4R': ['--ranked-ack-ms', '20'],
         'G3-10': ['--pressure-ack-ms', '10'], 'G4C': ['--cost-ack-ms', '20'],
         'G4J': ['--joint-ack-ms', '20'], 'G4D': ['--direct-ack-ms', '20']}
POLICY = re.compile(r'    ACK policy .* gain=(\d+) budget=(\d+)')


def run(case):
    binary, config, limit, mode = case
    log = config.with_name(f'{config.stem}-{limit}-{mode}.log')
    args = [str(binary), '--config', str(config), '--scenario', 'load', '--event-log', str(log), *MODES[mode]]
    if limit:
        args.extend(['--events-per-ms', str(limit)])
    proc = subprocess.run(args, capture_output=True, text=True, timeout=120)
    _, activity, result = B['inspect'](log, A['WRITES'], limit, 0)
    check = result['validation']
    if (any(check[k] != 'passed' for k in ('election_safety', 'committed_log_consistency', 'majority_replication'))
            or proc.returncode != int(check['expected_writes'] != 'passed')):
        raise ValueError(f'{log}: {check}, exit {proc.returncode}')
    leader = result['leader_at_window_start']
    stable = leader is not None and not result['role_changes_in_window']
    delayed = short = severe = joint_only = 0
    if mode not in ('G0', 'G1'):
        now = 0
        with log.open(encoding='utf8') as trace:
            for line in trace:
                if line.startswith('['):
                    now = int(line[1:].split()[0])
                elif B['START'] <= now < B['END'] and (match := POLICY.match(line)):
                    delayed += int(match[2]) > 0
                    severe += int(match[2]) > 0 and ' severe=1 ' in line
                    short += int(match[2]) == 10
                    joint_only += mode == 'G4J' and int(match[2]) == 10 and int(match[1]) == 0
    network, seed = config.stem.split('-')
    return dict(network=network, seed=int(seed), limit=limit, mode=mode, leader=leader, stable=stable,
                throughput=result['commits_per_second'], p50=result['observed_commit_p50_ms'],
                p99=result['observed_commit_p99_ms'], completed=result['cohort_committed_by_cutoff'],
                offered=result['offered_in_window'], full=check['expected_writes'] == 'passed',
                responses=activity[leader, 'AppendEntriesResponse'] if stable else None,
                copies=activity[leader, 'entries_sent'] if stable else None,
                timers=sum(activity[i, 'AckTimeout'] for i in range(A['NODES'])),
                delayed=delayed, short=short, severe=severe, joint_only=joint_only, max_end_depth=max(result['window_end_depth']))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--seeds', type=int, default=20)
    parser.add_argument('--workers', type=int, default=4)
    parser.add_argument('--network', choices=['homogeneous', 'heterogeneous'], default='homogeneous')
    parser.add_argument('--modes', nargs='+', choices=MODES, default=list(MODES))
    args = parser.parse_args()
    modes = {key: MODES[key] for key in args.modes}
    if args.seeds < 1 or args.workers < 1:
        parser.error('seeds and workers must be positive')
    binary = args.binary.resolve(strict=True)
    digest = A['digest'](binary)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    networks = json.loads((HERE.parents[2] / 'scenarios.json').read_text(encoding='utf8'))['networks']
    cases = []
    for seed in range(1, args.seeds + 1):
        config = output / f'{args.network}-{seed:03d}.json'
        data = A['configuration'](seed, A['WRITES'])
        if args.network != 'homogeneous':
            data['networks'] = {args.network: networks[args.network]}
            data['scenarios']['load']['network'] = args.network
        A['dump'](config, data)
        for limit in (0, 1, 2, 3, 4):
            for mode in modes:
                cases.append((binary, config, limit, mode))
    with ProcessPoolExecutor(args.workers) as pool:
        rows = list(pool.map(run, cases))
    if A['digest'](binary) != digest:
        raise ValueError('binary changed during probe')
    A['dump'](output / 'settings.json', dict(binary_sha256=digest, modes=modes, seeds=args.seeds,
                                            network=args.network, runner_sha256=A['digest'](Path(__file__))))
    with (output / 'runs.csv').open('w', encoding='utf8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print('limit mode median(rate p50 p99) completed offered stable full')
    for limit, mode in sorted({(r['limit'], r['mode']) for r in rows}):
        group = [r for r in rows if (r['limit'], r['mode']) == (limit, mode)]
        print(limit, mode, *(statistics.median(r[k] for r in group) if all(r[k] is not None for r in group)
                             else 'NA' for k in ('throughput', 'p50', 'p99')),
              *(sum(r[k] for r in group) for k in ('completed', 'offered', 'stable', 'full')))


if __name__ == '__main__':
    main()
