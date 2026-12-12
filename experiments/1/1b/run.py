"""Build and run the isolated 1B experiment without modifying simulator sources."""
import argparse
import csv
import json
from pathlib import Path
import re
import shutil
import subprocess


ROOT = Path(__file__).resolve().parents[3]
SEEDS = range(1, 21)
WRITES = 100
START = 1010
STOP = 3000
TIME = re.compile(r'\[(\d+) ms\]')
APPEND = re.compile(r'leader appended request=(\d+) command=write-\d+ index=(\d+)')
COMMIT = re.compile(r'leader committed index=(\d+) command=write-(\d+) ')
FOLLOWER = re.compile(r'state node=0 .* commit_index=(\d+)->(\d+)')
REQUEST = re.compile(r'ClientWrite request=(\d+) command=write-\d+ target=0 client=0 ')
REDIRECT = re.compile(r'ClientWriteResponse request=(\d+) server=0 client=0 result=redirect leader=1 term=1 ')
PROCESS = re.compile(r'  process \d+ \| event #\d+ (.*)')


def build(output, cmake_options):
    source = output / 'source'
    source.mkdir()
    for name in ('include', 'src'):
        shutil.copytree(ROOT / name, source / name)
    for name in ('CMakeLists.txt', 'vcpkg.json'):
        shutil.copyfile(ROOT / name, source / name)
    simulator = source / 'src/simulator.cpp'
    text = simulator.read_text(encoding='utf-8')
    election = 'if (!events::send_election_timeout(scheduler_, nodes_, network_name_, election_timeout_min_, election_timeout_max_, seed_, node, nodes_[static_cast<std::size_t>(node)].election_timer_generation()))'
    write = 'if (!events::send_workload_write(scheduler_, nodes_, network_name_, election_timeout_min_, election_timeout_max_, seed_, at, request_id, expected_commands_.back()))'
    offset = 'const auto at = workload_interval_ * static_cast<std::chrono::milliseconds::rep>(request_id + 1);'
    for before, after in (
        ('#include "config.hpp"', '#include "config.hpp"\n#include "election_timeout_event.hpp"'),
        (election, 'if (!scheduler_.schedule(std::make_unique<events::ElectionTimeoutEvent>(\n'
                   '                                std::chrono::milliseconds{node == 1 ? 200 : 500}, node,\n'
                   '                                nodes_[static_cast<std::size_t>(node)].election_timer_generation(),\n'
                   '                                scheduler_, nodes_, network_name_, election_timeout_min_, election_timeout_max_, seed_)))'),
        (offset, 'const auto at = std::chrono::milliseconds{1000} + workload_interval_ * static_cast<std::chrono::milliseconds::rep>(request_id + 1);'),
        (write, 'if (!scheduler_.schedule(std::make_unique<events::ClientWriteEvent>(at, client_node_, request_id,\n'
                '                                expected_commands_.back(), scheduler_, nodes_, network_name_,\n'
                '                                election_timeout_min_, election_timeout_max_, seed_, client_node_)))'),
    ):
        if text.count(before) != 1:
            raise ValueError('experiment source patch no longer matches: ' + before)
        text = text.replace(before, after)
    simulator.write_text(text, encoding='utf-8')
    obj = output / 'build'
    subprocess.run(['cmake', '-S', str(source), '-B', str(obj), '-G', 'Ninja',
                    '-DBUILD_TESTING=OFF', *cmake_options], check=True)
    subprocess.run(['cmake', '--build', str(obj), '--parallel', '4'], check=True)
    exe = obj / 'raftsim.exe'
    return exe if exe.is_file() else obj / 'raftsim'


def inspect(path):
    ingress, redirect, append, commit, follower = {}, {}, {}, {}, {}
    elections = []
    event = ''
    validated = False
    for line in path.open(encoding='utf-8'):
        line = line.rstrip()
        if stamp := TIME.fullmatch(line):
            time = int(stamp[1])
        elif process := PROCESS.fullmatch(line):
            event = process[1]
            if match := REQUEST.match(event):
                ingress[int(match[1])] = time
            if match := REDIRECT.match(event):
                redirect[int(match[1])] = time
        elif line.startswith('    '):
            note = line.strip()
            if note == 'elected Leader: quorum reached':
                elections.append((time, event))
            elif match := APPEND.fullmatch(note):
                request, index = map(int, match.groups())
                if request in append or not event.startswith(f'ClientWrite request={request} command=write-{request} target=1 client=0 redirected_term=1 '):
                    raise ValueError('unexpected Leader append: ' + event)
                append[request] = (time, index)
            elif match := COMMIT.match(note):
                index, request = map(int, match.groups())
                if request in commit:
                    raise ValueError('duplicate Leader commit')
                commit[request] = (time, index)
            elif match := FOLLOWER.fullmatch(note):
                old, new = map(int, match.groups())
                for index in range(old + 1, new + 1):
                    follower[index] = time
            elif note == 'validation: election_safety=passed committed_log_consistency=passed majority_replication=passed expected_writes=passed committed_entries=100':
                validated = True
    expected = set(range(WRITES))
    if not validated or len(elections) != 1 or not elections[0][1].startswith('RequestVoteResponse candidate=1 ') or elections[0][0] >= START or any(set(stage) != expected for stage in (ingress, redirect, append, commit)):
        raise ValueError(f'unexpected election, validation or request counts in {path}')
    rows = []
    for request in sorted(expected):
        a, index = append[request]
        c, committed_index = commit[request]
        i, r, f = ingress[request], redirect[request], follower[index]
        if not (i == START + 10 * request == r <= a <= c <= f < STOP and index == committed_index):
            raise ValueError(f'inconsistent request timeline: {request}: {i,r,a,c,f,index,committed_index}')
        rows.append(dict(request=request, log_index=index, ingress_ms=i, redirect_ms=r,
                         append_ms=a, leader_commit_ms=c, follower_commit_ms=f,
                         ingress_to_append_ms=a-i, append_to_commit_ms=c-a,
                         commit_to_follower_ms=f-c, ingress_to_commit_ms=c-i,
                         ingress_to_follower_ms=f-i))
    return rows, elections[0][0]


def quantiles(values):
    values = sorted(values)
    return {f'p{p}': values[(len(values) * p + 99)//100-1] for p in (50, 95)}


def peak(rows, release):
    changes = {}
    for row in rows:
        for time, delta in ((row['ingress_ms'], 1), (row[release], -1)):
            changes[time] = changes.get(time, 0) + delta
    current = maximum = 0
    for time in sorted(changes):
        current += changes[time]
        maximum = max(current, maximum)
    return maximum


def write_csv(path, rows):
    with path.open('x', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--cmake-option', action='append', default=[])
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    exe = build(out, args.cmake_option)
    config_dir, log_dir = out / 'configs', out / 'logs'
    config_dir.mkdir()
    log_dir.mkdir()
    all_rows, runs = [], []
    for seed in SEEDS:
        for delay in (5, 50):
            matrix = [[0 if i == j else 5 for j in range(5)] for i in range(5)]
            matrix[0][1] = matrix[1][0] = delay
            config = dict(cluster=dict(nodes=5, seed=seed, election_timeout_ms=[150, 300], heartbeat_interval_ms=50),
                          networks=dict(link=dict(latency_matrix_ms=matrix, jitter_ms=2)),
                          scenarios=dict(exp1b=dict(network='link', workload=dict(writes=WRITES, interval_ms=10),
                                                   faults=[], max_time_ms=STOP)))
            stem = f's{seed}-d{delay}'
            config_path, log_path = config_dir / (stem + '.json'), log_dir / (stem + '.log')
            config_path.write_text(json.dumps(config, indent=2) + '\n', encoding='utf-8')
            result = subprocess.run([str(exe), '--config', str(config_path), '--scenario', 'exp1b', '--event-log', str(log_path)],
                                    capture_output=True, text=True, encoding='utf-8', errors='replace')
            if result.returncode:
                raise RuntimeError(f'{stem}: {result.stdout} {result.stderr}')
            rows, elected = inspect(log_path)
            all_rows.extend(dict(seed=seed, link_ms=delay, **row) for row in rows)
            runs.append(dict(seed=seed, link_ms=delay, elected_ms=elected, writes=len(rows),
                             peak_wait_commit=peak(rows, 'leader_commit_ms'), peak_wait_follower=peak(rows, 'follower_commit_ms'),
                             mean_wait_commit=sum(row['ingress_to_commit_ms'] for row in rows)/1000,
                             mean_wait_follower=sum(row['ingress_to_follower_ms'] for row in rows)/1000)
                        )
            print(f'{stem}: {len(rows)} writes', flush=True)
    write_csv(out / 'writes.csv', all_rows)
    write_csv(out / 'runs.csv', runs)
    metrics = [k for k in all_rows[0] if '_to_' in k]
    report = {str(delay): {key: quantiles(row[key] for row in all_rows if row['link_ms'] == delay)
                           for key in metrics} for delay in (5, 50)}
    fast = {(r['seed'], r['request']): r for r in all_rows if r['link_ms'] == 5}
    report['paired_delta_ms'] = {key: quantiles(r[key] - fast[r['seed'], r['request']][key]
                                                for r in all_rows if r['link_ms'] == 50) for key in metrics}
    (out / 'summary.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
