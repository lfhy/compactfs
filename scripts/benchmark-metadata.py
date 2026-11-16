#!/usr/bin/env python3
"""Isolated XFS/FUSE metadata baseline; never drops global Linux caches."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from importlib.util import module_from_spec, spec_from_file_location


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--bench', type=Path, required=True, help='compiled benchmark-metadata.go')
    parser.add_argument('--directory', type=Path, help='new workspace; defaults to mkdtemp under /data1')
    parser.add_argument('--reuse', action='store_true', help='reuse this tool\'s previously seeded volume')
    parser.add_argument('--skip-native', action='store_true')
    parser.add_argument('--relative-paths', action='store_true',
                        help='run non-seed Go helper actions with cwd=fixture and -root .; seed and ls-ln keep absolute paths')
    parser.add_argument('--label', default='compactfs')
    parser.add_argument('--small', type=int, default=100000)
    parser.add_argument('--large', type=int, default=1000000)
    parser.add_argument('--tree-dirs', type=int, default=1000)
    parser.add_argument('--operations', type=int, default=200000)
    args = parser.parse_args()
    args.binary, args.bench = args.binary.resolve(), args.bench.resolve()
    if args.directory:
        directory = args.directory.resolve()
        if args.reuse:
            if (directory / '.metadata-benchmark-owner').read_text() != 'compactfs metadata benchmark\n':
                raise RuntimeError('workspace ownership marker mismatch')
        else:
            directory.mkdir(parents=True, exist_ok=False)
    elif args.reuse:
        parser.error('--reuse requires --directory')
    else:
        directory = Path(tempfile.mkdtemp(prefix='compactfs-metadata-', dir='/data1'))
    (directory / '.metadata-benchmark-owner').write_text('compactfs metadata benchmark\n')
    spec = spec_from_file_location('benchmark_sdk', Path(__file__).with_name('benchmark-sdk.py'))
    sdk = module_from_spec(spec)
    spec.loader.exec_module(sdk)
    results = {'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
               'directory': str(directory), 'cases': [],
               'path_mode': 'relative' if args.relative_paths else 'absolute',
               'cache_notes': 'No global cache drops. Remount resets FUSE process and mount cache; host page cache remains warm.'}
    report = directory / (args.label + '.json')
    def save():
        report.write_text(json.dumps(results, indent=2) + '\n')
    datasets = [('flat-100k', args.small, 1), ('flat-1m', args.large, 1),
                ('tree-1m', args.large, args.tree_dirs)]
    def case(system, label, root, files, dirs, action, concurrency=1, mount=None):
        fixture_directory = str(root.absolute())
        relative_paths = args.relative_paths and action != 'seed'
        metadata_before = mount.stats().get('fuse_metadata', {}) if mount else None
        command = [str(args.bench), '-root', '.' if relative_paths else fixture_directory,
                   '-files', str(files), '-directories', str(dirs),
                   '-action', action, '-concurrency', str(concurrency), '-operations', str(args.operations)]
        value = json.loads(subprocess.check_output(
            command, text=True, cwd=fixture_directory if relative_paths else None))
        value.update(system=system, label=label, fixture_directory=fixture_directory,
                     path_mode='relative' if relative_paths else 'absolute')
        if mount:
            value['fuse_metadata_before'] = metadata_before
            value['fuse_metadata_after'] = mount.stats().get('fuse_metadata', {})
        results['cases'].append(value)
        save()
        expected = files if action in ('seed', 'readdir', 'readdir-stat') else args.operations
        if value['errors'] or value['operations'] != expected:
            raise RuntimeError(f"{action}: expected {expected} items, got {value['operations']}, errors {value['errors']}")
        print(system, label, action, concurrency, round(value['ops_per_second'], 2), flush=True)
    def measure(system, root, mount=None):
        for label, files, dirs in datasets:
            for action in ('stat', 'lookup'):
                for concurrency in (1, 32, 64, 128):
                    case(system, label, root / label, files, dirs, action, concurrency, mount)
            for action in ('readdir', 'readdir-stat'):
                case(system, label, root / label, files, dirs, action, mount=mount)
            if dirs == 1:
                metadata_before = mount.stats().get('fuse_metadata', {}) if mount else None
                started = time.monotonic()
                subprocess.run(['ls', '-ln', '--color=never', str(root / label / 'd000000')],
                               stdout=subprocess.DEVNULL, check=True)
                results['cases'].append(dict(system=system, label=label, action='ls-ln',
                                            seconds=time.monotonic() - started,
                                            fixture_directory=str((root / label).absolute()),
                                            path_mode='absolute',
                                            fuse_metadata_before=metadata_before,
                                            fuse_metadata_after=mount.stats().get('fuse_metadata', {}) if mount else None))
            if mount:
                results.setdefault('process', {})[label] = mount.usage()
                results.setdefault('memory', {})[label] = mount.stats().get('memory', {})
            save()
    native = directory / 'native'
    if not args.skip_native:
        if not args.reuse:
            native.mkdir()
            for label, files, dirs in datasets:
                case('native', label, native / label, files, dirs, 'seed', 32)
        measure('native', native)
    volume = directory / 'baseline-volume'
    if not args.reuse:
        volume.mkdir()
    mount = None
    try:
        started = time.monotonic()
        mount = sdk.Mount(args.binary, volume, 'raw', 'none',
                          mount_args=['--metadata-backup=false', '--worker-mode', 'local'])
        results['mount_seconds'] = time.monotonic() - started
        results['mount_usage'] = mount.usage()
        save()
        if not args.reuse:
            for label, files, dirs in datasets:
                case(args.label, label, mount.mountpoint / label, files, dirs, 'seed', 32)
            subprocess.run([str(args.binary), 'sync', '--json', str(mount.mountpoint)],
                           check=True, stdout=subprocess.DEVNULL)
            results['after_seed_usage'] = mount.usage()
            mount.close()
            mount = None
            started = time.monotonic()
            mount = sdk.Mount(args.binary, volume, 'raw', 'none',
                              mount_args=['--metadata-backup=false', '--worker-mode', 'local'])
            results['populated_mount_seconds'] = time.monotonic() - started
            results['remount_usage'] = mount.usage()
            save()
        measure(args.label, mount.mountpoint, mount)
        results['final_stat'] = mount.stats()
        save()
    finally:
        if mount:
            mount.close()
    print(report, flush=True)


if __name__ == '__main__':
    main()
