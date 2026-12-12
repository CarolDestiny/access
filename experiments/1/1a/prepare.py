"""Prepare experiment 1A without running Raft or selecting outcomes."""
import argparse
import hashlib
import json
import random
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def topology(seed):
    rng = random.Random(seed)
    matrix = [[0] * 5 for _ in range(5)]
    for i in range(5):
        for j in range(i + 1, 5):
            matrix[i][j] = matrix[j][i] = rng.randint(3, 120)
    return matrix


def costs(matrix):
    result = []
    for i, row in enumerate(matrix):
        rtts = sorted(row[j] + matrix[j][i] for j in range(5) if j != i)
        result.append({'node': i, 'mean_rtt_ms': sum(rtts) / 4,
                       'quorum_rtt_ms': rtts[1]})
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    raw = (ROOT / 'scenarios.json').read_bytes()
    config = json.loads(raw)
    if config['cluster']['nodes'] != 5:
        parser.error('experiment 1A requires five nodes')
    args.output.mkdir(parents=True, exist_ok=False)
    with (args.output / 'manifest.jsonl').open('x', encoding='utf-8', newline='\n') as manifest:
        for index in range(100):
            seed = 10001 + index
            matrix = topology(seed)
            config['networks']['heterogeneous']['latency_matrix_ms'] = matrix
            node_costs = costs(matrix)
            for repeat in range(10):
                raft_seed = 1 + index * 10 + repeat
                config['cluster']['seed'] = raft_seed
                name = f't{seed}-r{raft_seed}.json'
                data = (json.dumps(config, indent=2) + '\n').encode('utf-8')
                (args.output / name).write_bytes(data)
                record = {'config': name, 'topology_seed': seed, 'raft_seed': raft_seed,
                          'latency_matrix_ms': matrix, 'nodes': node_costs,
                          'source_sha256': hashlib.sha256(raw).hexdigest(),
                          'config_sha256': hashlib.sha256(data).hexdigest()}
                print(json.dumps(record), file=manifest)


if __name__ == '__main__':
    main()
