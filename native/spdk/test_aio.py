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
PAGE = 4096
CHUNK = 1024 * 1024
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
    for offset in range(0, len(data), CHUNK):
        frame = data[offset:offset + CHUNK]
        conn.sendall(struct.pack('!I', len(frame)) + frame)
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


def seal(block):
    struct.pack_into('<I', block, len(block) - 4, crc32c(block[:-4]))


def write_image(image, offset, data):
    # These paths are newly created regular images owned by this test's Store.
    assert image.is_file() and not image.is_symlink()
    with image.open('r+b', buffering=0) as output:
        output.seek(offset)
        assert output.write(data) == len(data)
        os.fsync(output.fileno())


def reframe_first_object(store, key, payload, lengths):
    """Build another valid v1 representation with legal uneven DATA frames."""
    assert store.process is None and sum(lengths) == len(payload)
    assert all(0 < length <= CHUNK for length in lengths)
    image = store.images[crc32c(key.encode()) % len(store.images)]
    with image.open('rb') as source:
        source.seek(PAGE)
        anchors = [bytearray(source.read(PAGE)), bytearray(source.read(PAGE))]
        anchor_index = max(range(2), key=lambda i: struct.unpack_from('<Q', anchors[i], 16)[0])
        anchor = anchors[anchor_index]
        sequence, old_end = struct.unpack_from('<QQ', anchor, 16)
        assert sequence == 1, 'fixture must contain exactly one object on this member'
        source.seek(3 * PAGE)
        begin = source.read(2 * PAGE)
        assert begin[:8] == b'CPFSBG01'
        assert begin[64:64 + len(key)] == key.encode()
        source.seek(old_end - PAGE)
        commit = bytearray(source.read(PAGE))
        assert commit[:8] == b'CPFSCM01'
    generation = begin[40:56]
    data_start = 5 * PAGE
    cursor, offset = data_start, 0
    records = bytearray()
    for frame, length in enumerate(lengths):
        content = payload[offset:offset + length]
        header = bytearray(PAGE)
        header[:8] = b'CPFSDT01'
        struct.pack_into('<IIQQ', header, 8, length, crc32c(content), sequence, frame)
        header[32:48] = generation
        seal(header)
        records.extend(header)
        records.extend(content)
        records.extend(bytes((-length) % PAGE))
        cursor += PAGE + (length + PAGE - 1) // PAGE * PAGE
        offset += length
    struct.pack_into('<Q', commit, 24, cursor + PAGE)
    struct.pack_into('<Q', commit, 48, len(lengths))
    seal(commit)
    records.extend(commit)
    write_image(image, data_start, records)
    struct.pack_into('<Q', anchor, 24, cursor + PAGE)
    seal(anchor)
    write_image(image, PAGE * (anchor_index + 1), anchor)
    return image, data_start, cursor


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
        coalesced = Store(output / 'read-window', binary)
        stores.append(coalesced)
        key = 'uneven-frames'
        payload = bytes(range(251)) * ((2 * CHUNK + 137) // 251) + bytes(range((2 * CHUNK + 137) % 251))
        coalesced.start()
        with coalesced.connect() as conn:
            assert put(conn, key, payload)[:2] == (0, 0)
            assert get(conn, key) == (0, payload)
        coalesced.stop()
        image, data_start, commit_at = reframe_first_object(coalesced, key, payload, [1, 65537, CHUNK, len(payload) - 1 - 65537 - CHUNK])
        coalesced.start()
        def read_windows():
            with coalesced.connect() as conn:
                assert get(conn, key) == (0, payload)
                for size in [0, 1, 42, PAGE - 1, PAGE, PAGE + 1, CHUNK, CHUNK + 1, 4 * CHUNK + 17]:
                    content = b'w' * size
                    name = f'window-{size}'
                    assert put(conn, name, content)[:2] == (0, 0)
                    assert get(conn, name) == (0, content)
        check('bounded-coalesced-get-handles-uneven-page-and-chunk-boundaries', read_windows)
        coalesced.stop()
        coalesced.start()
        def mixed_workspace():
            # Start with a small committed read, grow on a large read, then
            # reuse the connection for small writes and a rejected upload.
            with coalesced.connect() as conn:
                assert get(conn, 'window-42') == (0, b'w' * 42)
                assert get(conn, f'window-{4 * CHUNK + 17}') == (0, b'w' * (4 * CHUNK + 17))
                assert put(conn, 'workspace-reused', b'short payload')[:2] == (0, 0)
                assert put(conn, 'workspace-reused', b'rejected', bad_crc=True)[0] == 3
                assert get(conn, 'workspace-reused') == (0, b'short payload')
                assert get(conn, 'window-0') == (0, b'')
            with coalesced.connect() as conn:
                assert get(conn, 'workspace-reused') == (0, b'short payload')
        check('mixed-size-requests-and-reconnect-preserve-stream-and-content', mixed_workspace)
        with image.open('rb') as source:
            source.seek(data_start)
            original_header = source.read(PAGE)
            original_byte = source.read(1)
        def corrupt_get_header():
            for field in ['magic', 'header-crc', 'generation', 'sequence', 'frame', 'zero-length', 'oversized-length', 'data-crc']:
                header = bytearray(original_header)
                if field == 'magic': header[0] ^= 1
                elif field == 'generation': header[32] ^= 1
                elif field == 'sequence': struct.pack_into('<Q', header, 16, 2)
                elif field == 'frame': struct.pack_into('<Q', header, 24, 1)
                elif field == 'zero-length': struct.pack_into('<I', header, 8, 0)
                elif field == 'oversized-length': struct.pack_into('<I', header, 8, CHUNK + 1)
                elif field == 'data-crc': header[12] ^= 1
                seal(header)
                if field == 'header-crc': header[-1] ^= 1
                # Patch only an owned regular image after recovery to exercise
                # GET's checks, rather than recovery rejecting this header first.
                write_image(image, data_start, header)
                try:
                    with coalesced.connect() as conn:
                        try:
                            get(conn, key)
                        except EOFError:
                            pass
                        else:
                            raise AssertionError('GET accepted corrupt ' + field)
                finally:
                    write_image(image, data_start, original_header)
            write_image(image, data_start + PAGE, bytes([original_byte[0] ^ 1]))
            try:
                with coalesced.connect() as conn:
                    try:
                        get(conn, key)
                    except EOFError:
                        pass
                    else:
                        raise AssertionError('GET accepted corrupt payload')
            finally:
                write_image(image, data_start + PAGE, original_byte)
            with coalesced.connect() as conn:
                assert get(conn, key) == (0, payload)
        check('coalesced-get-retains-all-frame-header-and-data-crc-checks', corrupt_get_header)
        coalesced.stop()
        with image.open('rb') as source:
            source.seek(commit_at)
            original_commit = source.read(PAGE)
        def whole_crc():
            commit = bytearray(original_commit)
            commit[40] ^= 1
            seal(commit)
            write_image(image, commit_at, commit)
            coalesced.start()
            try:
                with coalesced.connect() as conn:
                    request(conn, 4, key)
                    status, size, crc = response(conn, 4)
                    assert status == 0 and size == len(payload)
                    assert exact(conn, size) == payload
                    assert crc == crc32c(payload) ^ 1
                    assert conn.recv(1) == b'', 'whole-object CRC failure must close the stream'
            finally:
                coalesced.stop()
                write_image(image, commit_at, original_commit)
            coalesced.start()
            with coalesced.connect() as conn:
                assert get(conn, key) == (0, payload)
            coalesced.stop()
        check('coalesced-get-retains-whole-object-crc', whole_crc)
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
