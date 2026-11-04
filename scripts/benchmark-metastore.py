#!/usr/bin/env python3
"""Compare independent Pebble APIs with the current bbolt + RAM Namespace.

Runs in owned test workspaces only, without global cache drops or FUSE mounts.
Each query subprocess starts with fresh application/block caches, while the
host page cache stays warm. Repeated rounds replay the same random requests.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--directory', type=Path)
    parser.add_argument('--reuse', action='store_true')
    parser.add_argument('--files', type=int, default=1000000)
    parser.add_argument('--tree-dirs', type=int, default=1000)
    parser.add_argument('--operations', type=int, default=200000)
    parser.add_argument('--engines', nargs='+', choices=('pebble', 'namespace'), default=['pebble', 'namespace'])
    parser.add_argument('--cache-bytes', type=int, default=64 << 20)
    args = parser.parse_args()
    args.binary = args.binary.resolve()
    marker_text = 'compactfs independent metastore benchmark v1\n'
    if args.directory:
        directory = args.directory.resolve()
        if args.reuse:
            if (directory / '.benchmark-owner').read_text() != marker_text:
                raise RuntimeError('workspace ownership mismatch')
        else:
            directory.mkdir(exist_ok=False)
    elif args.reuse:
        parser.error('--reuse requires --directory')
    else:
        directory = Path(tempfile.mkdtemp(prefix='compactfs-metastore-', dir='/data1'))
    (directory / '.benchmark-owner').write_text(marker_text)
    result = {'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
              'directory': str(directory), 'cache_bytes': args.cache_bytes, 'seeds': [], 'cases': [],
              'notes': 'Independent metadata APIs, not FUSE. No L1. Fresh process/block cache per case; host page cache not dropped.'}
    report = directory / f'results-{args.cache_bytes}.json'

    def save():
        report.write_text(json.dumps(result, indent=2) + '\n')

    def run(command):
        with (directory / 'stderr.log').open('a') as log:
            return json.loads(subprocess.check_output([str(args.binary)] + command, text=True, stderr=log))

    for engine in args.engines:
        for label, dirs in [('flat', 1), ('tree', args.tree_dirs)]:
            workspace = directory / f'{engine}-{label}'
            common = ['-engine', engine, '-directory', str(workspace), '-cache-bytes', str(args.cache_bytes)]
            if not args.reuse:
                seed = run(common + ['-action', 'seed', '-files', str(args.files), '-directories', str(dirs), '-no-sync'])
                result['seeds'].append(seed)
                save()
                print(engine, label, 'seed synced', round(seed['synced_seconds'], 3), flush=True)
            for window in sorted({min(100000, args.files), args.files}):
                for operation in ('attr', 'lookup'):
                    for concurrency in (1, 32, 64, 128):
                        value = run(common + ['-operation', operation, '-window', str(window),
                                             '-concurrency', str(concurrency), '-operations', str(args.operations)])
                        value['label'] = label
                        result['cases'].append(value)
                        save()
                        print(engine, label, window, operation, concurrency,
                              [round(r['ops_per_second']) for r in value['rounds']], flush=True)
            value = run(common + ['-operation', 'readdir'])
            value['label'] = label
            result['cases'].append(value)
            save()
            print(engine, label, 'readdir', [round(r['ops_per_second']) for r in value['rounds']], flush=True)
    print(report, flush=True)


if __name__ == '__main__':
    main()
