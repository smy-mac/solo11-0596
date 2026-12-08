"""Deterministic workload data and standalone JSONL generator."""
import argparse
import json
from pathlib import Path
import random

SEED = 64109
INITIAL = 24
WAVES = 12
SIZE = 1024
INTS = ['key'] + [f'i{i}' for i in range(1, 12)]
TEXTS = [f't{i}' for i in range(4)]
SCHEMA = [{'name': name, 'type': kind, 'nullable': name != 'key'}
          for kind, names in [('int', INTS), ('text', TEXTS)] for name in names]
NARROW = ['key', 't0']
WIDE = INTS[:9] + TEXTS[:3]


def batch(group, seed=SEED):
    randomizer = random.Random(seed + group)
    for i in range(SIZE):
        row = {'key': group * SIZE + i}
        for j, name in enumerate(INTS[1:], 1):
            value = (i + j) % 16 if j % 2 else randomizer.randrange(-(1 << 55), 1 << 55)
            row[name] = None if (i + j) % 13 == 0 else value
        for j, name in enumerate(TEXTS):
            value = f'类别-{i % 8}' if j % 2 == 0 else f'记录-{group}-{i}-{randomizer.getrandbits(40):010x}'
            row[name] = None if (i + j) % 13 == 0 else value
        yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--groups', type=int, default=INITIAL + WAVES, choices=range(1, 257), metavar='1..256')
    parser.add_argument('--seed', type=int, default=SEED)
    args = parser.parse_args()
    args.directory.mkdir(exist_ok=True)
    (args.directory / 'schema.json').write_text(json.dumps(SCHEMA), encoding='utf-8')
    for group in range(args.groups):
        with (args.directory / f'batch-{group:03}.jsonl').open('w', encoding='utf-8') as file:
            for row in batch(group, args.seed):
                file.write(json.dumps(row, ensure_ascii=False, separators=(',', ':')) + '\n')


if __name__ == '__main__':
    main()
