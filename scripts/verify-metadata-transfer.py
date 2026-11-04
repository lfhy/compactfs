#!/usr/bin/env python3
"""Verify offline metadata transfer using owned FUSE mounts and an isolated volume.

Uses Local backend, gzip/FastCDC and a new NVMe raw cache per native DB path.
Checks content hashes, inode numbers, permissions, directory entries and format.
This is a correctness check, not a cold-cache or throughput benchmark.
"""
import argparse
import hashlib
import json
import os
import pathlib
import signal
import subprocess
import tempfile
import time
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--binary', default='bin/compactfs')
parser.add_argument('--root', default='/data1')
parser.add_argument('--files', type=int, default=2000)
args = parser.parse_args()
if args.files < 1:
    parser.error('--files must be positive')
binary = pathlib.Path(args.binary).resolve(strict=True)
parent = pathlib.Path(args.root).resolve()
parent.mkdir(parents=True, exist_ok=True)
base = pathlib.Path(tempfile.mkdtemp(prefix='compactfs-engine-verification-', dir=parent))
print('workspace:', base, flush=True)
repository = pathlib.Path(__file__).resolve().parents[1]
config = base / 'volume.toml'
mount = base / 'mnt'
mount.mkdir()
commands = []
report = {'base': str(base), 'base_commit': subprocess.check_output(['git', '-C', str(repository), 'rev-parse', 'HEAD'], text=True).strip(), 'codec': 'gzip', 'chunk_size': 65536, 'chunking': 'fastcdc', 'work_directory': str(base), 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'phases': []}
expected = {}

def run(args):
    start = time.monotonic()
    result = subprocess.run([str(binary), *map(str, args)], capture_output=True, text=True, timeout=120)
    commands.append({'args': list(map(str, args)), 'seconds': time.monotonic() - start, 'returncode': result.returncode})
    if result.returncode:
        raise RuntimeError(f'{args}: {result.stderr}\n{result.stdout}')
    return result.stdout

def configure(metadata, kind, tag):
    config.write_text(f'''[storage]
metadata = "{metadata}"
metadata_engine = "{kind}"
metadata_cache_bytes = "32MiB"
backend = "{base/'backend'}"
cache = "{base/('cache-'+tag)}"
cache_bytes = "256MiB"
[storage.backup]
enabled = false
[compression]
codec = "gzip"
chunk_size = "64KiB"
chunking = "fastcdc"
chunk_min = "4KiB"
chunk_avg = "8KiB"
chunk_max = "32KiB"
[read]
cache_bytes = "0"
ahead = 0
raw_refill = false
[writeback]
workers = 4
write_queue = 32
sync_mode = "local"
[worker]
mode = "local"
''')

def put(name, data):
    path = mount / name
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('wb') as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.chmod(path, 0o640)
    info = path.stat()
    expected[name] = {'sha256': hashlib.sha256(data).hexdigest(), 'size': len(data), 'inode': info.st_ino, 'mode': info.st_mode & 0o777}

def verify():
    found = {str(path.relative_to(mount)) for path in mount.rglob('*') if path.is_file()}
    assert found == set(expected), (len(found), len(expected))
    for name, wanted in expected.items():
        path = mount / name
        info = path.stat()
        assert (info.st_size, info.st_ino, info.st_mode & 0o777) == (wanted['size'], wanted['inode'], wanted['mode']), name
        assert hashlib.sha256(path.read_bytes()).hexdigest() == wanted['sha256'], name

def mounted(metadata, kind, tag, action=None):
    configure(metadata, kind, tag)
    log = (base / (tag + '.log')).open('w')
    process = subprocess.Popen([str(binary), 'mount', '--foreground', '--config', str(config), str(mount)], stdout=log, stderr=log)
    try:
        for _ in range(400):
            if process.poll() is not None:
                raise RuntimeError('mount failed: ' + (base / (tag + '.log')).read_text())
            if os.path.ismount(mount):
                try:
                    stats = json.loads(run(['stat', '--json', mount]))
                    break
                except RuntimeError:
                    pass
            time.sleep(0.025)
        else:
            raise RuntimeError('mount timeout')
        assert stats['metadata_engine'] == kind
        if action:
            action()
        verify()
        run(['sync', mount])
        stats = json.loads(run(['stat', '--json', mount]))
        assert stats['queue_pending_jobs'] == 0 and stats['raw_errors'] == 0 and (stats['queue_errors'] == 0), stats
        report['phases'].append({'phase': tag, 'engine': kind, 'verified_files': len(expected), 'verified_bytes': sum((x['size'] for x in expected.values())), 'fuse_metadata': stats['fuse_metadata'], 'metadata_backup': stats.get('metadata_backup'), 'read_cache': stats.get('read_cache'), 'pending_jobs': stats['queue_pending_jobs'], 'queue_errors': stats['queue_errors'], 'backend_get_operations': stats['backend_get_operations'], 'backend_range_operations': stats['backend_range_operations']})
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            subprocess.run(['fusermount3', '-u', str(mount)], capture_output=True, timeout=10)
            process.kill()
            process.wait(timeout=10)
        log.close()
        if os.path.ismount(mount):
            raise RuntimeError('owned mount still active')
    assert process.returncode == 0, (tag, process.returncode)
    print(tag, 'verified', len(expected), 'files', flush=True)

def initial():
    for i in range(args.files):
        put(f'tree/d{i // 100:03d}/sub/f{i:05d}', f'file-{i}:'.encode() + b'compressed metadata transfer\n' * 20)
    put('large', b'large compressible payload\n' * (16 * 1024 * 1024 // 27))
    put('incompressible', os.urandom(128 * 1024))

def modify():
    old = 'tree/d000/sub/f00000'
    new = 'tree/d001/sub/moved'
    (mount / new).parent.mkdir(parents=True, exist_ok=True)
    os.rename(mount / old, mount / new)
    expected[new] = expected.pop(old)
    if args.files > 1:
        removed = 'tree/d000/sub/f00001'
        os.unlink(mount / removed)
        expected.pop(removed)
    put('added-after-migration', b'new data on Pebble\n' * 5000)
try:
    bb1 = base / 'original.db'
    pb = base / 'pebble'
    bb2 = base / 'returned.db'
    imported = base / 'imported-pebble'
    rebuilt = base / 'rebuilt.db'
    image = base / 'image.db'
    mounted(bb1, 'bbolt', 'initial', initial)
    run(['metadata', 'migrate', '--config', config, '--metadata', bb1, '--to', pb, '--to-engine', 'pebble', '--json'])
    mounted(pb, 'pebble', 'migrated', modify)
    backup = json.loads(run(['backup', 'create', '--config', config, '--json']))
    report['backup'] = backup
    exported = json.loads(run(['metadata', 'export', '--config', config, '--output', image, '--json']))
    report['export'] = exported
    assert hashlib.sha256(image.read_bytes()).hexdigest() == exported['sha256']
    run(['metadata', 'migrate', '--config', config, '--metadata', pb, '--to', bb2, '--to-engine', 'bbolt', '--json'])
    run(['metadata', 'import', '--config', config, '--input', image, '--metadata', imported, '--metadata-engine', 'pebble', '--json'])
    run(['rebuild', '--config', config, '--metadata', rebuilt, '--metadata-engine', 'bbolt', '--volume-id', backup['volume_id'], '--json'])
    for path, kind, tag in [(bb2, 'bbolt', 'returned'), (imported, 'pebble', 'imported'), (rebuilt, 'bbolt', 'rebuilt')]:
        mounted(path, kind, tag)
        fmt = json.loads(run(['format', '--config', config, '--json']))
        assert fmt['volume_id'] == backup['volume_id'] and fmt['metadata_engine'] == kind and (fmt['chunking'] == 'fastcdc')
    report['passed'] = True
finally:
    report['commands'] = commands
    (base / 'result.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
