#!/usr/bin/env python3
"""Real isolated processes and FUSE mounts; never touches existing volumes."""
import argparse
import faulthandler
import errno
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import random
import re
import signal
import socket
import subprocess
import tempfile
import time
import urllib.request


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def main():
    faulthandler.register(signal.SIGUSR1, all_threads=True)
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', default='bin/compactfs')
    parser.add_argument('--work-root', default='/data1')
    parser.add_argument('--mib', type=int, default=32)
    parser.add_argument('--report')
    parser.add_argument('--data-route', choices=['direct', 'proxy'], default='direct')
    parser.add_argument('--write-block-kib', type=int, default=128)
    args = parser.parse_args()
    if args.mib < 4:
        parser.error('--mib must be at least 4')
    if args.write_block_kib < 1:
        parser.error('--write-block-kib must be positive')
    binary = str(Path(args.binary).resolve())
    root = Path(tempfile.mkdtemp(prefix='compactfs-cluster-regression-', dir=args.work_root))
    (root / 'owner').write_text('verify-cluster.py\n')
    processes = []
    mounts = []
    logs = []
    report = {'root': str(root), 'binary': binary, 'binary_blake2b': hashlib.blake2b(Path(binary).read_bytes()).hexdigest(),
              'topology': 'one host, loopback TCP, 1 Meta + 3 Data + 1 Gateway + 2 FUSE clients',
              'codec': 'raw', 'data_route': args.data_route, 'write_block_kib': args.write_block_kib, 'chunk_bytes': 1048576, 'staging': False,
              'sync_boundary': 'backend RF3 plus local Meta/index fsync; no Meta standby', 'checks': [], 'measurements': {}}

    def step(message):
        print(time.strftime("%H:%M:%S"), message, flush=True)

    def run(argv):
        subprocess.run([binary] + [str(x) for x in argv], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def start(name, argv):
        log = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(log)
        proc = subprocess.Popen([binary] + [str(x) for x in argv], stdout=log, stderr=log)
        processes.append(proc)
        return proc

    def stop(proc, sig=signal.SIGTERM):
        if proc.poll() is None:
            proc.send_signal(sig)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)

    def ready(url, proc):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError('process exited before ready; logs: ' + str(root))
            try:
                with urllib.request.urlopen(url + '/healthz', timeout=1) as response:
                    if response.status == 200:
                        return
            except Exception:
                time.sleep(0.05)
        raise RuntimeError('health timeout: ' + url)

    def mounted(point):
        target = str(point.resolve())
        for line in Path('/proc/self/mountinfo').read_text().splitlines():
            value = re.sub(r'\\([0-7]{3})', lambda m: chr(int(m.group(1), 8)), line.split()[4])
            if value == target:
                return True
        return False

    def mount(name, url):
        point = root / name
        point.mkdir(exist_ok=True)
        proc = start(name, ['mount', '--foreground', '-c', root / 'empty.toml', '--server', url,
                            '--cluster-credentials', root / 'credentials/client.json', '--data-route', args.data_route, point])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError('mount exited; see ' + str(root / (name + '.log')))
            if mounted(point):
                mounts.append((point, proc))
                return point
            time.sleep(0.05)
        raise RuntimeError('FUSE mount timeout')

    def unmount_all():
        errors = []
        for point, proc in reversed(mounts):
            step('unmount ' + str(point))
            try:
                if mounted(point):
                    subprocess.run(['fusermount3', '-u', str(point)], check=True, capture_output=True, timeout=15)
                proc.wait(timeout=30)
            except Exception as error:
                errors.append(error)
                stop(proc)
        mounts.clear()
        if errors:
            raise RuntimeError('cleanup failure: ' + repr(errors))

    try:
        (root / 'empty.toml').write_text('')
        meta_url = 'http://127.0.0.1:' + str(port())
        gateway_url = 'http://127.0.0.1:' + str(port())
        run(['server', 'init', '--directory', root / 'credentials', '--meta-server', meta_url, '--data-nodes', 3])
        meta_args = ['server', 'meta', '-c', root / 'empty.toml', '--cluster-config', root / 'credentials/meta.json',
                     '--listen', meta_url.removeprefix('http://'), '--metadata', root / 'meta/metadata.db',
                     '--cluster-index', root / 'meta/objects.db', '--cache', '', '--writeback=false',
                     '--metadata-backup=false', '--codec', 'raw', '--worker-mode', 'local', '--chunk-size', '1MiB',
                     '--read-cache-bytes', '0', '--read-ahead', '0', '--sync-mode', 'backend']
        meta_proc = start('meta', meta_args)
        data_procs = []
        for i in range(1, 4):
            endpoint = 'http://127.0.0.1:' + str(port())
            argv = ['server', 'data', '--cluster-config', root / ('credentials/data-' + str(i) + '.json'),
                    '--listen', endpoint.removeprefix('http://'), '--advertise', endpoint,
                    '--directory', root / ('data-' + str(i)), '--heartbeat', '200ms']
            proc = start('data-' + str(i), argv)
            data_procs.append((proc, argv, endpoint))
        step('Meta ready')
        ready(meta_url, meta_proc)
        gateway = start('gateway', ['server', 'gateway', '--listen', gateway_url.removeprefix('http://'), '--upstream', meta_url])
        ready(gateway_url, gateway)
        step('mount two clients')
        a, b = mount('mount-a', meta_url), mount('mount-b', gateway_url)
        payload = random.Random(22061108).randbytes(args.mib * 1048576)
        step('sequential write')
        start_time = time.monotonic()
        with open(a / 'shared', 'wb', buffering=0) as file:
            block = args.write_block_kib * 1024
            for off in range(0, len(payload), block):
                assert file.write(payload[off:off+block]) == len(payload[off:off+block])
            write_seconds = time.monotonic() - start_time
            read_start = time.monotonic()
            assert (b / 'shared').read_bytes() == payload
            visibility_read_seconds = time.monotonic() - read_start
            sync_start = time.monotonic()
            os.fsync(file.fileno())
            sync_seconds = time.monotonic() - sync_start
            write_to_backend_seconds = time.monotonic() - start_time
        report['measurements']['write_return_seconds'] = write_seconds
        report['measurements']['backend_fsync_after_write_seconds'] = sync_seconds
        report['measurements']['visibility_read_seconds'] = visibility_read_seconds
        report['measurements']['write_validate_backend_seconds'] = write_to_backend_seconds
        report['measurements']['write_validate_backend_mib_s'] = args.mib / write_to_backend_seconds
        report['checks'].append('cross-client read before fsync and backend fsync exact readback')
        step('cross-client mutations')
        expected = bytearray(payload)
        patches = [(0, b'A' * 65536), (2097152, b'B' * 65536)]
        def patch(index):
            off, data = patches[index]
            fd = os.open((a if index == 0 else b) / 'shared', os.O_RDWR)
            try:
                assert os.pwrite(fd, data, off) == len(data)
                os.fsync(fd)
            finally:
                os.close(fd)
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            list(pool.map(patch, range(2)))
        for off, data in patches:
            expected[off:off+len(data)] = data
        assert (a / 'shared').read_bytes() == expected
        assert (b / 'shared').read_bytes() == expected
        os.rename(a / 'shared', a / 'renamed')
        assert not (b / 'shared').exists()
        assert (b / 'renamed').read_bytes() == expected
        with open(a / 'sparse', 'wb', buffering=0) as file:
            file.seek(3 * 1048576 + 17)
            file.write(b'tail')
            os.fsync(file.fileno())
        assert (b / 'sparse').read_bytes() == bytes(3 * 1048576 + 17) + b'tail'
        with open(b / 'sparse', 'r+b', buffering=0) as file:
            file.truncate(7)
            os.fsync(file.fileno())
        assert (a / 'sparse').read_bytes() == bytes(7)
        report['checks'].append('concurrent disjoint writes, rename visibility, sparse and truncate')
        # No core/raw/decoded cache: this read must fetch an RF3 replica.
        step('kill one Data and read')
        stop(data_procs[0][0], signal.SIGKILL)
        assert (b / 'renamed').read_bytes() == expected
        report['checks'].append('SIGKILL one Data, complete checksum verified read through another replica')
        proc = start('data-1-restart', data_procs[0][1])
        ready(data_procs[0][2], proc)
        time.sleep(0.5)
        # Refuse a new RF3 publication when only two leased nodes remain.
        stop(proc, signal.SIGKILL)
        # Existing lease may still route to a dead socket; either placement
        # rejection or failed durable receipt must prevent successful fsync.
        step('reject degraded write')
        failed = False
        failure_start = time.monotonic()
        try:
            with open(a / 'must-fail', 'wb', buffering=0) as file:
                step('degraded file open')
                file.write(b'cannot publish with two nodes' * 1024)
                step('degraded write returned; fsync next')
                os.fsync(file.fileno())
                step('degraded fsync returned')
        except OSError as error:
            step("degraded operation error: " + repr(error))
            assert error.errno != errno.EINTR, "internal replica failure escaped as EINTR"
            failed = True
        assert failed, 'RF3 write incorrectly confirmed with one Data down'
        report['measurements']['degraded_fsync_error_seconds'] = time.monotonic() - failure_start
        assert time.monotonic() - failure_start < 10, 'degraded fsync must fail promptly'
        report['checks'].append('one Data absent: new backend fsync rejects instead of durability downgrade')
        step('restart Data after rejected write')
        proc = start('data-1-final', data_procs[0][1])
        ready(data_procs[0][2], proc)
        time.sleep(0.5)
        step('unmount and restart Meta')
        unmount_all()
        stop(meta_proc, signal.SIGKILL)
        meta_proc = start('meta-restart', meta_args)
        ready(meta_url, meta_proc)
        c = mount('mount-c', gateway_url)
        assert (c / 'renamed').read_bytes() == expected
        assert (c / 'sparse').read_bytes() == bytes(7)
        report['checks'].append('SIGKILL Meta after confirmed sync, restart with same index, fresh client readback')
        report['expected_blake2b'] = hashlib.blake2b(expected).hexdigest()
        report['dataset_bytes'] = len(payload)
        report['data_object_counts'] = [sum(p.is_file() for p in (root / ('data-' + str(i)) / 'objects/clusterdata/v1/objects').glob('*')) for i in range(1, 4)]
        step('all checks passed')
        report['success'] = True
    except Exception as error:
        step('failure: ' + repr(error))
        report['success'] = False
        report['error'] = repr(error)
        raise
    finally:
        try:
            unmount_all()
        finally:
            for proc in reversed(processes):
                stop(proc)
            for log in logs:
                log.close()
            target = Path(args.report) if args.report else root / 'report.json'
            target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
            print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
