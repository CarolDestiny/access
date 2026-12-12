"""Check formal 2C replay coverage and summarize paired 2A/2B results."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
from statistics import mean, median
import zipfile

HERE = Path(__file__).resolve().parent
SEEDS = range(1, 21)
LIMITS = (0, 1, 2, 3, 4, 8, 16)
POLICIES = ('G0', 'G4J')


def check(ok, context):
    if not ok:
        raise ValueError(str(context))


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def rows(path):
    with path.open(encoding='utf8', newline='') as f:
        yield from csv.DictReader(f)


def save(path, data):
    with path.open('x', encoding='utf8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(data[0]))
        writer.writeheader()
        writer.writerows(data)


def frozen(k):
    return HERE.parent / k / 'results' / (k + '-run-001')


def manifest(k):
    archive = HERE.parent / k / 'archives' / (k + '-run-001.zip')
    check(digest(archive) == (frozen(k) / 'archive.sha256').read_text().split()[0], archive)
    with zipfile.ZipFile(archive) as z:
        return json.loads(z.read('provenance/sha256.json'))


def keys(r):
    return int(r['seed']), r['mode'], int(r['limit']), int(r['boost'])


def verify_queues(data, runs):
    depths = {}
    for row in data:
        key = keys(row)
        node = int(row['node'])
        run = runs[key]
        at, depth = depths.get((key, node), (1000, None))
        cap = key[3] if run['boosted_node'] == node else key[2]
        end, served = int(row['depth_end']), int(row['services'])
        check(int(row['start_ms']) == at and 0 <= node < 5 and 0 <= end <= int(row['depth_peak']), row)
        check(0 <= int(row['delayed']) <= served <= cap * 100, row)
        if depth is not None:
            check(depth + int(row['arrivals']) - served == end, row)
        depths[key, node] = at + 100, end
    check(len(depths) == 1500, 'missing node queues')
    for (key, node), value in depths.items():
        check(value == (6000, runs[key]['window_end_depth'][node]), (key, node))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--frozen', action='store_true', help='require exact original Windows logs and tables')
    args = parser.parse_args()
    base, out = args.batch, args.output
    settings = read(base / 'settings.json')
    check(settings['flags'] == {'G0': [], 'G4J': ['--joint-ack-ms', '20']}, 'unexpected flags')
    refs = {k: manifest(k) for k in ('2a', '2b')} if args.frozen else {}
    load, performance, detail = [], [], []
    leaders, inputs = {}, {}
    for policy in POLICIES:
        windows, queues, activity = [], [], []
        runs, hashes = {}, {}
        for seed in SEEDS:
            folder = base / policy / f'{seed:03d}'
            for k in ('2a', '2b'):
                d = folder / k
                summary = read(d / 'summary.json')
                check(summary['binary_sha256'] == settings['binary_sha256'] and summary['seeds'] == [seed], d)
                check(summary['script_sha256'] == settings['scripts'][k], d)
                check(len(summary['runs']) == (2 if k == '2a' else 15), d)
                for r in summary['runs']:
                    identity = seed, r['mode']
                    config = digest(d / r['config'])
                    check(r['seed'] == seed and config == r['config_sha256'] == inputs.setdefault(identity, config), d)
                    h = digest(d / r['log'])
                    if args.frozen and policy == 'G0':
                        check(refs[k][r['log']] == h and refs[k][r['config']] == config, r['log'])
                    if k == '2a':
                        check(r['paired'] and leaders.setdefault(seed, r['stable_leader']) == r['stable_leader'], d)
                        hashes[identity] = h
                        continue
                    key = keys(r)
                    check(key not in runs and not r['role_changes_in_window'] and r['leader_at_window_start'] == leaders[seed], key)
                    check(all(r['validation'][x] == 'passed' for x in ('election_safety', 'committed_log_consistency', 'majority_replication')), key)
                    check(r['offered_in_window'] == (500 if r['mode'] == 'write' else 0), key)
                    check(r['cohort_committed_by_cutoff'] + r['cohort_uncommitted_at_cutoff'] == r['offered_in_window'], key)
                    if not r['limit']:
                        check(h == hashes[identity], key)
                    runs[key] = r
            windows.extend(rows(folder / '2a/windows.csv'))
            queues.extend(rows(folder / '2b/queues.csv'))
            activity.extend(rows(folder / '2b/activity.csv'))
        check(len(windows) == 10000 and len(queues) == 75000 and len(runs) == 300, policy)
        verify_queues(queues, runs)
        if args.frozen and policy == 'G0':
            for k, name, data in [('2a','windows',windows), ('2b','queues',queues), ('2b','activity',activity)]:
                check(data == list(rows(frozen(k) / (name + '.csv'))), name)
        for mode in ('idle', 'write'):
            for role in ('leader', 'follower'):
                group = [r for r in windows if r['mode'] == mode and r['role'] == role]
                for metric in list(group[0])[5:]:
                    values = [int(r[metric]) for r in group]
                    load.append(dict(policy=policy, mode=mode, role=role, metric=metric, mean=mean(values), peak=max(values)))
        counts = {(keys(a), int(a['node']), a['metric']): int(a['count']) for a in activity}
        for key, r in runs.items():
            leader = r['leader_at_window_start']
            detail.append(dict(policy=policy, seed=key[0], mode=key[1], limit=key[2], boost=key[3], leader=leader,
                rate=r['commits_per_second'], p50=r['observed_commit_p50_ms'], p99=r['observed_commit_p99_ms'],
                completed=r['cohort_committed_by_cutoff'], offered=r['offered_in_window'], committed=r['unique_committed_by_cutoff'],
                full=r['validation']['expected_writes']=='passed', max_end_depth=max(r['window_end_depth']),
                responses=counts.get((key,leader,'AppendEntriesResponse'),0), copies=counts.get((key,leader,'entries_sent'),0),
                timers=sum(counts.get((key,node,'AckTimeout'),0) for node in range(5))))
        for limit, boost in [(n,0) for n in LIMITS] + [(2,16)]:
            group = [r for r in detail if (r['policy'],r['mode'],r['limit'],r['boost']) == (policy,'write',limit,boost)]
            check(len(group)==20, (policy,limit,boost))
            performance.append(dict(policy=policy,limit=limit,boost=boost,
                **{k:median(r[k] for r in group) for k in ('rate','p50','p99')},
                **{k:sum(r[k] for r in group) for k in ('completed','offered','full')},
                max_end_depth=max(r['max_end_depth'] for r in group),
                **{k:mean(r[k] for r in group) for k in ('responses','copies','timers')}))
    out.mkdir(parents=True, exist_ok=False)
    save(out / 'load.csv', load)
    save(out / 'performance.csv', performance)
    save(out / 'runs.csv', detail)
    (out / 'checks.json').write_text(json.dumps(dict(settings, frozen_exact=args.frozen, stable_pairs_per_policy=20,
        unlimited_log_pairs=80, node_windows_2a=20000, node_windows_2b=150000, runs_2b=len(detail),
        incomplete={p:sum(not r['full'] for r in detail if r['policy']==p) for p in POLICIES}), indent=2)+'\n', encoding='utf8')


if __name__ == '__main__':
    main()
