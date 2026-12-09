import argparse
import sys

from . import Store, canonical, read_batch, read_json


def main():
    parser = argparse.ArgumentParser(description='Append-only columnar store')
    parser.add_argument('--dir', required=True)
    commands = parser.add_subparsers(dest='command', required=True)
    for name, argument in [('init', 'schema'), ('append', 'input'), ('scan', 'query')]:
        commands.add_parser(name).add_argument(f'--{argument}', required=True)
    commands.add_parser('recover')
    bounded = commands.add_parser('bounded')
    bounded.add_argument('--query', required=True)
    bounded.add_argument('--budget', required=True, type=int)
    bounded.add_argument('--cursor')
    args = parser.parse_args()
    store = Store(args.dir)
    try:
        if args.command == 'init':
            records = [store.init(read_json(args.schema))]
        elif args.command == 'append':
            records = [store.append(read_batch(args.input))]
        elif args.command == 'scan':
            records = store.scan(read_json(args.query))
        elif args.command == 'bounded':
            cursor = None
            if args.cursor:
                with open(args.cursor, 'r', encoding='utf-8') as handle:
                    cursor = handle.read().strip()
            records = [store.bounded_scan(read_json(args.query), args.budget, cursor=cursor)]
        else:
            records = [store.recover()]
        for record in records:
            sys.stdout.buffer.write(canonical(record) + b'\n')
        sys.stdout.buffer.flush()
    except (OSError, ValueError, RecursionError) as exc:
        print(f'{args.command}: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
