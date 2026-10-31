#!/usr/bin/env python3
"""Compare bounded raw refill using closed fio/CRC fixtures and fresh SSD caches."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--parent', type=Path, default=Path('/data1'))
    parser.add_argument('--file', default='data-50.bin')
    parser.add_argument('--size-mib', type=int, default=10240)
    parser.add_argument('--passes', type=int, default=3)
    parser.add_argument('--random-seconds', type=int, default=5)
    parser.add_argument('--refill', choices=['true', 'false'], required=True)
    args = parser.parse_args()
    if args.size_mib < 1 or args.passes < 1 or Path(args.file).name != args.file:
        parser.error('positive size/passes and a file basename are required')
    spec = importlib.util.spec_from_file_location('benchmark_sdk', Path(__file__).with_name('benchmark-sdk.py'))
    bench = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bench)
    binary, source = args.binary.resolve(), args.source.resolve()
    root = Path(tempfile.mkdtemp(prefix='compactfs-raw-refill-', dir=args.parent.resolve()))
    (root / 'backend').symlink_to(source / 'backend', target_is_directory=True)
    shutil.copy2(source / 'metadata.log', root / 'metadata.log')
    report = dict(directory=str(root), binary=str(binary), binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                  source=str(source), refill=args.refill, cache_state='fresh compactfs caches, OS page cache retained', results=[])
    mount = bench.Mount(binary, root, 'gzip', 'deflate', 'local', ['--read-raw-refill=' + args.refill])
    try:
        for index in range(args.passes):
            result = bench.fio_phase(mount, mount.mountpoint / args.file, root / ('pass-' + str(index + 1)) / 'read.json',
                                     'read', args.size_mib, 50, 0)
            start = time.monotonic()
            while True:
                stats = mount.stats()
                if not stats.get('raw_refill', {}).get('pending', 0):
                    break
                if time.monotonic() - start > 60:
                    raise TimeoutError('raw refill drain')
                time.sleep(.05)
            result['refill_wait_seconds'] = time.monotonic() - start
            result['refill'] = stats.get('raw_refill')
            result['writeback'] = stats['writeback']
            assert stats['writeback']['dirty_bytes'] == 0, stats
            assert stats.get('raw_refill', {}).get('errors', 0) == 0, stats
            assert stats.get('raw_refill', {}).get('pending_bytes', 0) == 0, stats
            report['results'].append(result)
            bench.save(root / 'summary.json', report)
        if args.random_seconds:
            report['randread'] = bench.fio_phase(mount, mount.mountpoint / args.file, root / 'random' / 'read.json',
                                                 'randread', args.size_mib, 50, args.random_seconds)
    finally:
        mount.close()
    report['pass'] = True
    bench.save(root / 'summary.json', report)
    print('PASS', root / 'summary.json', flush=True)


if __name__ == '__main__':
    main()
