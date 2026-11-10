#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Real CSP1/recovery regression; only formats newly created regular AIO files.

Run from the repository root after building compactfs-spdk. No kernel devices,
PCI settings, hugepages or system configuration are inspected or changed.
"""
import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import tempfile
import time
import uuid

HEADER = struct.Struct('!4sHHIIQQ')
POLY = 0x82F63B78
TABLE = []
for value in range(256):
    for _ in range(8):
        value = (value >> 1) ^ (POLY if value & 1 else 0)
    TABLE.append(value)


def crc32c(data):
    value = 0xFFFFFFFF
    for byte in data:
        value = TABLE[(value ^ byte) & 255] ^ (value >> 8)
    return value ^ 0xFFFFFFFF


def exact(conn, count):
    data = bytearray()
    while len(data) < count:
        part = conn.recv(count - len(data))
        if not part:
            raise EOFError('truncated CSP1 response')
        data.extend(part)
    return bytes(data)


def request(conn, op, key='', size=0):
    key = key.encode()
    conn.sendall(HEADER.pack(b'CSP1', op, 0, len(key), 0, size, 0) + key)


def response(conn, op):
    magic, actual, status, keylen, reserved, size, crc = HEADER.unpack(exact(conn, 32))
    assert (magic, actual, keylen, reserved) == (b'CSP1', op, 0, 0)
    assert crc >> 32 == 0
    if status:
        assert size <= 4096
        return status, exact(conn, size), crc
    return status, size, crc


def put(conn, key, data, bad_crc=False):
    request(conn, 2, key, len(data))
    conn.sendall(struct.pack('!I', len(data)) + data if data else b'')
    conn.sendall(struct.pack('!IQQ', 0, len(data), crc32c(data) ^ int(bad_crc)))
    return response(conn, 2)


def get(conn, key):
    request(conn, 4, key)
    status, size, crc = response(conn, 4)
    if status:
        return status, size
    body = exact(conn, size)
    assert crc32c(body) == crc
    return status, body


class Store:
    def __init__(self, directory, binary, entries=32, image_size=64 * 1024 * 1024):
        self.directory = directory
        directory.mkdir(mode=0o700)
        self.binary = binary
        self.process = None
        self.serial = 0
        self.images = []
        config = []
        for number in range(2):
            image = directory / f'disk{number}.img'
            with image.open('xb') as output:
                output.truncate(image_size)
            image.chmod(0o600)
            self.images.append(image)
            config.append({'method': 'bdev_aio_create', 'params': {
                'name': f'Test{number}', 'filename': str(image),
                'block_size': 4096, 'uuid': str(uuid.uuid4())}})
        self.config = directory / 'bdev.json'
        self.config.write_text(json.dumps({'subsystems': [{'subsystem': 'bdev', 'config': config}]}))
        self.config.chmod(0o600)
        self.socket = str(directory / 's.sock')
        core = min(os.sched_getaffinity(0))
        self.base = [binary, '-c', str(self.config), '-m', hex(1 << core),
                     '--no-pci', '--no-huge', '-s', '1024',
                     '-r', str(directory / 'r.sock'), '--members', 'Test0,Test1',
                     '--socket', self.socket, '--max-clients', '16',
                     '--max-entries', str(entries)]
        self.command('--format', expected=0)

    def log(self, name):
        self.serial += 1
        return (self.directory / f'{self.serial:02}-{name}.log').open('xb')

    def command(self, *arguments, expected):
        with self.log('command') as log:
            result = subprocess.run(self.base + list(arguments), stdout=log,
                                    stderr=subprocess.STDOUT, timeout=60)
        assert (result.returncode == 0) == (expected == 0), (result.returncode, expected)

    def start(self):
        assert self.process is None
        with self.log('serve') as log:
            self.process = subprocess.Popen(self.base, stdout=log, stderr=subprocess.STDOUT)
        for _ in range(600):
            assert self.process.poll() is None, ('early exit', self.process.returncode)
            if Path(self.socket).is_socket():
                return
            time.sleep(0.05)
        raise TimeoutError('AIO daemon startup')

    def connect(self):
        conn = socket.socket(socket.AF_UNIX)
        conn.settimeout(15)
        conn.connect(self.socket)
        return conn

    def stop(self, crash=False):
        if self.process is None:
            return
        process, self.process = self.process, None
        if process.poll() is None:
            process.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        result = process.wait(timeout=30)
        assert result == (-signal.SIGKILL if crash else 0), result
        if crash:
            # The test owns the crashed process and this exact socket pathname.
            Path(self.socket).unlink(missing_ok=True)
            (self.directory / 'r.sock').unlink(missing_ok=True)
        else:
            assert not Path(self.socket).exists()

    def close(self):
        if self.process is not None:
            self.stop()


def run(binary, output):
    output.mkdir(mode=0o700)
    (output / 'owner.json').write_text(json.dumps({'kind': 'compactfs-spdk-aio-regression-v1'}))
    report = {'binary': binary, 'binary_sha256': hashlib.sha256(Path(binary).read_bytes()).hexdigest(),
              'directory': str(output), 'checks': [], 'result': 'running'}
    stores = []
    def check(name, action):
        start = time.monotonic()
        action()
        report['checks'].append({'name': name, 'passed': True, 'seconds': time.monotonic() - start})
        print('PASS', name, flush=True)
    try:
        store = Store(output / 'main', binary)
        stores.append(store)
        store.start()
        with store.connect() as conn:
            request(conn, 1)
            status, length, _ = response(conn, 1)
            assert status == 0
            identity = exact(conn, length).decode()
            assert identity.startswith('spdk-v1:')
            assert put(conn, 'ack', b'durable ack')[:2] == (0, 0)
            def invalid_upload():
                assert put(conn, 'ack', b'invalid replacement', bad_crc=True)[0] == 3
                assert get(conn, 'ack') == (0, b'durable ack')
            check('bad-upload-crc-does-not-replace-or-desync', invalid_upload)
            def idle():
                time.sleep(31)
                assert get(conn, 'ack') == (0, b'durable ack')
            check('idle-connection-survives-31-seconds', idle)
        partial = store.connect()
        request(partial, 2, 'partial', (1 << 64) - 1)
        partial.sendall(struct.pack('!I', 65536) + b'p' * 65536)
        time.sleep(.1)
        store.stop(crash=True)
        partial.close()
        store.start()
        def crash_recovery():
            with store.connect() as conn:
                assert get(conn, 'ack') == (0, b'durable ack')
                assert get(conn, 'partial')[0] == 1
                assert put(conn, 'after-crash', b'new commit')[:2] == (0, 0)
        check('kill-mid-upload-recovers-ack-prefix-and-allows-new-write', crash_recovery)
        store.stop()
        before = [hashlib.sha256(image.read_bytes()).hexdigest() for image in store.images]
        def wrong_order():
            original = store.base[:]
            at = store.base.index('--members') + 1
            store.base[at] = 'Test1,Test0'
            try:
                store.command(expected=1)
            finally:
                store.base = original
            assert before == [hashlib.sha256(image.read_bytes()).hexdigest() for image in store.images]
        check('wrong-member-order-rejected-without-disk-modification', wrong_order)
        check('ordinary-format-refuses-recognized-identity', lambda: store.command('--format', expected=1))
        store.start()
        with store.connect() as conn:
            request(conn, 1)
            status, length, _ = response(conn, 1)
            assert status == 0 and exact(conn, length).decode() == identity
        store.stop()
        limited = Store(output / 'limit', binary, entries=1)
        stores.append(limited)
        limited.start()
        keys = [next(f'key-{x}' for x in range(100) if crc32c(f'key-{x}'.encode()) % 2 == member) for member in range(2)]
        def attempt(key):
            with limited.connect() as conn:
                return key, put(conn, key, b'content')[0]
        def capacity():
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(attempt, keys))
            assert sorted(status for _, status in results) == [0, 4], results
            winner = next(key for key, status in results if status == 0)
            limited.stop()
            limited.start()
            with limited.connect() as conn:
                assert get(conn, winner) == (0, b'content')
                assert get(conn, next(key for key in keys if key != winner))[0] == 1
        check('cross-member-index-capacity-reserved-before-durable-commit', capacity)
        limited.stop()
        # A bounded image checks the log's physical capacity, not just the index.
        full = Store(output / 'full', binary, image_size=64 * 1024)
        stores.append(full)
        full.start()
        def log_capacity():
            with full.connect() as conn:
                assert put(conn, 'too-large', b'x' * 65536)[0] == 4
                assert put(conn, 'fits', b'small')[:2] == (0, 0)
            full.stop()
            full.start()
            with full.connect() as conn:
                assert get(conn, 'too-large')[0] == 1
                assert get(conn, 'fits') == (0, b'small')
        check('physical-enospc-aborts-without-poisoning-next-small-commit', log_capacity)
        full.stop()
        report['result'] = 'passed'
    except BaseException as error:
        report['result'] = 'failed'
        report['error'] = repr(error)
        raise
    finally:
        for store in stores:
            store.close()
        path = output / 'report.json'
        path.write_text(json.dumps(report, indent=2))
        path.chmod(0o600)
        print('report=' + str(path), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='bin/compactfs-spdk')
    parser.add_argument('--output', help='new owned output directory; must not already exist')
    args = parser.parse_args()
    destination = Path(args.output).absolute() if args.output else Path(tempfile.mkdtemp(prefix='cpfs-aio-parent-')) / 'test'
    if len(str(destination / 'main' / 's.sock')) >= 108:
        parser.error('--output path is too long for Unix sockets')
    assert crc32c(b'123456789') == 0xE3069283
    run(str(Path(args.binary).absolute()), destination)
