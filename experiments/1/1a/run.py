"""Run all paired experiment 1A cases and summarize the first elections."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
import hashlib
import json
from pathlib import Path
import platform
import re
import subprocess


SCENARIOS = ('normal_writes', 'heterogeneous_writes')
TIME = re.compile(r'\[(\d+) ms\]')
VOTE = re.compile(r'  process \d+ \| event #\d+ RequestVoteResponse candidate=(\d+) voter=\d+ term=(\d+) granted=true ')
VALIDATION = re.compile(r'    validation: election_safety=(passed|failed) committed_log_consistency=(passed|failed) majority_replication=(passed|failed) expected_writes=(passed|failed) committed_entries=(\d+)')


def sha256(path):
    with path.open('rb') as stream:
        digest = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def inspect_log(path):
    first = None
    validation = None
    completed = False
    time = None
    vote = None
    with path.open(encoding='utf-8') as stream:
        for raw in stream:
            line = raw.rstrip('\r\n')
            if line.startswith('['):
                time = int(TIME.fullmatch(line)[1])
                vote = None
            elif line.startswith('  process '):
                vote = VOTE.match(line)
            elif line == '    elected Leader: quorum reached' and first is None:
                if vote is None or time is None:
                    raise ValueError('election without a vote response/time')
                first = (int(vote[1]), int(vote[2]), time)
            elif line.startswith('    validation:'):
                validation = VALIDATION.fullmatch(line)
                if validation is None:
                    raise ValueError('unrecognized validation record')
            elif line.startswith('Simulation completed; processed_events='):
                completed = True
    return first, validation, completed


def node_costs(matrix):
    costs = []
    for i, row in enumerate(matrix):
        rtts = sorted(delay + matrix[j][i] for j, delay in enumerate(row) if i != j)
        costs.append((sum(rtts) / len(rtts), rtts[1]))
    return costs


def run_case(exe, output, case):
    record, config_path, scenario, costs = case
    log = output / 'logs' / f'{config_path.stem}-{scenario}.log'
    result = dict(config=config_path.name, topology_seed=record['topology_seed'],
                  raft_seed=record['raft_seed'], scenario=scenario,
                  log=log.relative_to(output).as_posix(), exit_code=None,
                  status='runtime_error', validation=None, committed_entries=None,
                  leader=None, term=None, first_election_ms=None, mean_rtt_ms=None,
                  quorum_rtt_ms=None, mean_ratio=None, quorum_ratio=None,
                  mean_cost_class=None, detail='')
    try:
        process = subprocess.run([str(exe), '--config', str(config_path), '--scenario',
                                  scenario, '--event-log', str(log)], capture_output=True,
                                 text=True, encoding='utf-8', errors='replace', timeout=60)
    except (OSError, subprocess.TimeoutExpired) as error:
        result['detail'] = str(error)
        return result
    result['exit_code'] = process.returncode
    if not log.is_file():
        result.update(status='missing_log', detail=process.stderr.strip() or process.stdout.strip())
        return result
    try:
        first, validation, completed = inspect_log(log)
        if first is not None:
            node, term, time = first
            if not 0 <= node < len(costs):
                raise ValueError('leader outside cluster')
            means, quorums = zip(*costs)
            worst = max(means)
            cost_class = 'other'
            if means[node] == worst and worst > min(means):
                cost_class = 'unique_worst' if means.count(worst) == 1 else 'tied_worst'
            result.update(leader=node, term=term, first_election_ms=time,
                          mean_rtt_ms=means[node], quorum_rtt_ms=quorums[node],
                          mean_ratio=means[node] / min(means), quorum_ratio=quorums[node] / min(quorums),
                          mean_cost_class=cost_class)
    except (TypeError, ValueError, OSError) as error:
        result.update(status='log_error', detail=str(error))
        return result
    if not completed or validation is None:
        result['detail'] = process.stderr.strip() or 'simulation trace did not complete'
    else:
        passed = all(validation[i] == 'passed' for i in range(1, 5))
        result.update(validation='passed' if passed else 'failed', committed_entries=int(validation[5]))
        if not passed:
            result['status'] = 'validation_failed'
        elif process.returncode != 0:
            result['detail'] = process.stderr.strip() or process.stdout.strip()
        else:
            result['status'] = 'ok' if first else 'no_leader'
    return result


def distribution(values):
    values = sorted(values)
    if not values:
        return None
    return dict(min=values[0], p50=values[(len(values) + 1) // 2 - 1],
                p95=values[(len(values) * 95 + 99) // 100 - 1], max=values[-1])


def summarize(rows, topologies):
    report = {}
    for scenario in SCENARIOS:
        group = [row for row in rows if row['scenario'] == scenario]
        complete = [row for row in group if row['validation'] is not None]
        elected = [row for row in complete if row['leader'] is not None]
        high = [row for row in elected if row['mean_ratio'] >= 1.5]
        report[scenario] = dict(
            planned=len(group), statuses=dict(Counter(row['status'] for row in group)),
            first_elected=len(elected), no_leader_by_cutoff=len(complete) - len(elected),
            node_counts=dict(Counter(row['leader'] for row in elected)),
            mean_ratio=distribution(row['mean_ratio'] for row in elected),
            quorum_ratio=distribution(row['quorum_ratio'] for row in elected),
            first_election_ms=distribution(row['first_election_ms'] for row in elected),
            mean_ratio_at_least_1_5=len(high), mean_ratio_at_least_1_5_share=len(high) / len(group),
            mean_ratio_at_least_2=sum(row['mean_ratio'] >= 2 for row in elected),
            topologies_with_high_cost=len({row['topology_seed'] for row in high}),
            unique_worst=sum(row['mean_cost_class'] == 'unique_worst' for row in elected),
            tied_worst=sum(row['mean_cost_class'] == 'tied_worst' for row in elected),
            highest_mean_cost_case=max(elected, key=lambda row: row['mean_ratio'], default=None))
    report['uniform_random_node_high_cost_share'] = sum(
        sum(mean >= 1.5 * min(means) for mean in means) / len(means)
        for means in topologies.values()) / len(topologies)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('exe', type=Path)
    parser.add_argument('configs', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--jobs', type=int, default=4)
    args = parser.parse_args()
    exe, configs, output = (value.resolve() for value in (args.exe, args.configs, args.output))
    if args.jobs < 1 or not exe.is_file():
        parser.error('a simulator executable and a positive --jobs are required')
    manifest = configs / 'manifest.jsonl'
    records = [json.loads(line) for line in manifest.read_text(encoding='utf-8').splitlines()]
    if len(records) != 1000:
        parser.error('expected the full 1000-case manifest')
    topologies, cases = {}, []
    for index, record in enumerate(records):
        seed, raft_seed = 10001 + index // 10, index + 1
        name = f't{seed}-r{raft_seed}.json'
        path = configs / name
        if (record['topology_seed'], record['raft_seed'], record['config']) != (seed, raft_seed, name):
            parser.error(f'unexpected manifest case: {name}')
        if sha256(path) != record['config_sha256']:
            parser.error(f'config hash mismatch: {name}')
        config = json.loads(path.read_text(encoding='utf-8'))
        matrix = config['networks']['heterogeneous']['latency_matrix_ms']
        if config['cluster']['seed'] != raft_seed or matrix != record['latency_matrix_ms']:
            parser.error(f'config does not match manifest: {name}')
        costs = node_costs(matrix)
        topologies[seed] = [mean for mean, _ in costs]
        delay = config['networks']['homogeneous']['delay_ms']
        cases.extend(((record, path, SCENARIOS[0], [(2 * delay, 2 * delay)] * len(matrix)),
                      (record, path, SCENARIOS[1], costs)))
    output.mkdir(parents=True, exist_ok=False)
    (output / 'logs').mkdir()
    rows = []
    with (output / 'runs.csv').open('x', encoding='utf-8', newline='') as stream:
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            writer = None
            for index, row in enumerate(pool.map(lambda case: run_case(exe, output, case), cases), 1):
                if writer is None:
                    writer = csv.DictWriter(stream, fieldnames=row.keys())
                    writer.writeheader()
                writer.writerow(row)
                rows.append(row)
                if index % 200 == 0:
                    print(f'Processed {index}/{len(cases)} runs', flush=True)
    report = summarize(rows, topologies)
    report['provenance'] = dict(manifest_sha256=sha256(manifest), executable_sha256=sha256(exe),
                                python=platform.python_version(), platform=platform.platform())
    (output / 'summary.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    return int(any(row['status'] not in ('ok', 'no_leader', 'validation_failed') for row in rows))


if __name__ == '__main__':
    raise SystemExit(main())
