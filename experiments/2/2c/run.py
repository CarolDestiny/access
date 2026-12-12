"""Replay frozen 2A and 2B in isolated seed workers; never edit the original runners."""
import argparse
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import platform
import runpy
import subprocess
import sys

HERE = Path(__file__).resolve().parent
B = runpy.run_path(str(HERE.parent / '2b' / 'run.py'))
A = B['BASE']
FLAGS = {'G0': [], 'G4J': ['--joint-ack-ms', '20']}


class Simulator:
    def __init__(self, flags):
        self.flags = flags

    def run(self, command, **kwargs):
        return subprocess.run([command[0], *self.flags, *command[1:]], **kwargs)


def replay(job):
    binary, output, policy, seed = job
    folder = output / policy / f'{seed:03d}'
    # Only the runner namespaces in this worker see the adapter. In unlimited
    # 2A a timer is unexpected, so retain its strict, original event whitelist.
    adapter = Simulator(FLAGS[policy])
    A['run_case'].__globals__['subprocess'] = adapter
    B['main'].__globals__['subprocess'] = adapter
    if A['collect'](binary, folder / '2a', [seed]):
        raise ValueError(f'unstable pair: {policy} seed {seed}')
    events = A['EVENTS']
    events['AckTimeout'] = ('follower', 'ack_timer')
    previous = sys.argv
    try:
        sys.argv = [B['__file__'], str(binary), str(folder / '2b'), '--seeds', str(seed)]
        B['main']()
    finally:
        sys.argv = previous
        del events['AckTimeout']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--workers', type=int, default=4)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error('workers must be positive')
    binary = args.binary.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    sources = [Path(A['__file__']), Path(B['__file__']), Path(__file__)]
    def hashes():
        return {p.parent.name: A['digest'](p) for p in sources}
    initial = hashes()
    digest = A['digest'](binary)
    jobs = [(binary, output, policy, seed) for seed in range(1, 21) for policy in FLAGS]
    with ProcessPoolExecutor(args.workers) as pool:
        list(pool.map(replay, jobs))
    if digest != A['digest'](binary) or hashes() != initial:
        raise ValueError('binary or runner changed during replay')
    A['dump'](output / 'settings.json', dict(binary_sha256=digest, scripts=initial, flags=FLAGS,
              seeds=list(range(1, 21)), limits=B['LIMITS'], workers=args.workers,
              platform=platform.platform(), python=platform.python_version()))


if __name__ == '__main__':
    main()
