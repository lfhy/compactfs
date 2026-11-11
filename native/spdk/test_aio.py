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
import select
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


def upload_body(conn, data, bad_crc=False, frame_lengths=None):
    if frame_lengths is None:
        frame_lengths = [min(CHUNK, len(data) - offset) for offset in range(0, len(data), CHUNK)]
    assert sum(frame_lengths) == len(data)
    assert all(0 < length <= CHUNK for length in frame_lengths)
    offset = 0
    for length in frame_lengths:
        frame = data[offset:offset + length]
        conn.sendall(struct.pack('!I', len(frame)) + frame)
        offset += length
    conn.sendall(struct.pack('!IQQ', 0, len(data), crc32c(data) ^ int(bad_crc)))


def put(conn, key, data, bad_crc=False):
    request(conn, 2, key, len(data))
    upload_body(conn, data, bad_crc)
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
    def __init__(self, directory, binary, entries=32, image_size=64 * 1024 * 1024,
                 error_wrapper=False):
        self.directory = directory
        directory.mkdir(mode=0o700)
        self.binary = binary
        self.process = None
        self.serial = 0
        self.images = []
        self.members = []
        self.error_wrapper = error_wrapper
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
            name = f'Test{number}'
            if error_wrapper:
                config.append({'method': 'bdev_error_create', 'params': {
                    'base_name': name, 'uuid': str(uuid.uuid4())}})
                name = 'EE_' + name
            self.members.append(name)
        self.config = directory / 'bdev.json'
        self.config.write_text(json.dumps({'subsystems': [{'subsystem': 'bdev', 'config': config}]}))
        self.config.chmod(0o600)
        self.socket = str(directory / 's.sock')
        self.rpc_socket = str(directory / 'r.sock')
        core = min(os.sched_getaffinity(0))
        self.base = [binary, '-c', str(self.config), '-m', hex(1 << core),
                     '--no-pci', '--no-huge', '-s', '1024',
                     '-r', self.rpc_socket, '--members', ','.join(self.members),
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
                if self.error_wrapper:
                    for name in self.members:
                        self.rpc('bdev_set_qd_sampling_period', {'name': name, 'period': 1000})
                    for member in range(len(self.members)):
                        self.wait_stat(member, lambda stat: stat.get('queue_depth') == 0)
                return
            time.sleep(0.05)
        raise TimeoutError('AIO daemon startup')

    def connect(self):
        conn = socket.socket(socket.AF_UNIX)
        conn.settimeout(15)
        conn.connect(self.socket)
        return conn

    def rpc(self, method, params=None):
        # Only this Store's independently launched AIO service is reachable here.
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(5)
            conn.connect(self.rpc_socket)
            message = {'jsonrpc': '2.0', 'id': 1, 'method': method}
            if params is not None:
                message['params'] = params
            conn.sendall(json.dumps(message).encode() + b'\n')
            with conn.makefile('rb') as source:
                reply = json.loads(source.readline(1024 * 1024))
            assert reply.get('id') == 1 and 'error' not in reply, reply
            return reply['result']

    def stat(self, member):
        name = self.members[member]
        return next(item for item in self.rpc('bdev_get_iostat')['bdevs'] if item['name'] == name)

    def wait_stat(self, member, predicate):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            stat = self.stat(member)
            if predicate(stat):
                return stat
            assert self.process.poll() is None, self.process.returncode
            time.sleep(.01)
        raise TimeoutError(('AIO I/O state', self.members[member], stat))

    def inject(self, member, error_type, number=1, io_type='write'):
        return self.rpc('bdev_error_inject_error', {
            'name': self.members[member], 'io_type': io_type,
            'error_type': error_type, 'num': number, 'queue_depth': 0})

    def resume(self, member):
        return self.rpc('bdev_error_resume_pending', {'name': self.members[member]})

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


def member_key(prefix, member=0):
    return next(f'{prefix}-{number}' for number in range(100)
                if crc32c(f'{prefix}-{number}'.encode()) % 2 == member)


def uneven_upload():
    lengths = [17, CHUNK - 9, 73, CHUNK, CHUNK, 137]
    size = 3 * CHUNK + 218
    assert sum(lengths) == size
    content = (bytes(range(251)) * (size // 251 + 1))[:size]
    return content, lengths


def begin_injected_upload(store, conn, key, size, member=0):
    before = store.stat(member)['num_write_ops']
    request(conn, 2, key, size)
    # BEGIN is synchronous. Do not arm the wrapper until it has completed, and
    # do not send payload until the injection RPC has returned. Thus only DATA
    # can consume the fault, without an offset filter or timing-only sleep.
    store.wait_stat(member, lambda stat: stat['num_write_ops'] > before and stat['queue_depth'] == 0)


def pipeline_pending(store, mode):
    member = 0
    key = member_key('pending-' + mode)
    next_key = member_key('after-pending-' + mode)
    old = b'previous acknowledged value'
    replacement = b'new value after all abandoned DATA writes have completed'
    with store.connect() as conn:
        assert put(conn, key, old)[:2] == (0, 0)
    with store.connect() as original, store.connect() as following:
        # Two full DATA slots for bad CRC; one pending slot and a partial second
        # slot for EOF. Distinct bytes expose buffer reuse and cross-write leaks.
        frames = 2 if mode == 'bad-crc' else 1
        begin_injected_upload(store, original, key, (1 << 64) - 1)
        store.inject(member, 'pending', number=frames)
        try:
            for number in range(frames):
                original.sendall(struct.pack('!I', CHUNK) + bytes([65 + number]) * CHUNK)
            # Queue depth samples the outer bdev's outstanding requests, which
            # includes error-wrapper pending I/O that has not reached the file.
            store.wait_stat(member, lambda stat: stat['queue_depth'] == frames)
            if mode == 'bad-crc':
                original.sendall(struct.pack('!IQQ', 0, frames * CHUNK, 1 << 32))
            else:
                original.sendall(struct.pack('!I', 73) + b'partial second slot'.ljust(73, b'x'))
                original.shutdown(socket.SHUT_WR)
            request(following, 2, next_key, len(replacement))
            upload_body(following, replacement)
            # A failed upload must retain the member writer until every DATA
            # completion has joined. No error response/EOF or next commit yet.
            assert not select.select([original, following], [], [], .2)[0], 'upload escaped pending I/O drain'
            assert store.stat(member)['queue_depth'] == frames
        finally:
            # Resume submits the original writes to AIO now, rather than merely
            # delaying callbacks after the data was already copied to disk.
            store.resume(member)
        if mode == 'bad-crc':
            assert response(original, 2)[0] == 3
            assert get(original, key) == (0, old), 'bad CRC replaced the acknowledged value'
        else:
            assert original.recv(1) == b'', 'disconnected upload must close after draining'
        assert response(following, 2)[:2] == (0, 0)
        assert get(following, key) == (0, old)
        assert get(following, next_key) == (0, replacement)
    store.stop()
    store.start()
    with store.connect() as conn:
        assert get(conn, key) == (0, old)
        assert get(conn, next_key) == (0, replacement)


def pipeline_io_failure(store, io_type='write'):
    key = member_key('io-failure-' + io_type)
    old = b'acknowledged before injected I/O failure'
    if io_type == 'write':
        # The first DATA write fails. Reusing slot zero in the third native
        # frame then discovers the error mid-wire-frame, before receiving the
        # remaining bytes, which must drain through scratch and stay aligned.
        content, lengths = uneven_upload()
    else:
        content, lengths = b'f' * (CHUNK + 17), None
    with store.connect() as conn:
        assert put(conn, key, old)[:2] == (0, 0)
        begin_injected_upload(store, conn, key, len(content))
        store.inject(0, 'failure', io_type=io_type)
        upload_body(conn, content, bad_crc=io_type == 'write', frame_lengths=lengths)
        assert response(conn, 2)[0] == 4, 'I/O failure must take priority over a bad upload CRC'
        assert get(conn, key) == (0, old)
        assert put(conn, member_key('poisoned-' + io_type), b'must not commit')[0] == 4
    store.stop()
    store.start()
    with store.connect() as conn:
        assert get(conn, key) == (0, old)
        assert get(conn, member_key('poisoned-' + io_type))[0] == 1
        assert put(conn, member_key('recovered-' + io_type), b'new commit after restart')[:2] == (0, 0)


def uneven_wire_uploads(store):
    content, lengths = uneven_upload()
    keys = [member_key('uneven-wire-known'), member_key('uneven-wire-unknown')]
    short = bytes(range(97))
    short_keys = [member_key('single-data-known'), member_key('single-data-unknown')]
    with store.connect() as conn:
        for key, hint in zip(keys, [len(content), (1 << 64) - 1]):
            request(conn, 2, key, hint)
            upload_body(conn, content, frame_lengths=lengths)
            assert response(conn, 2)[:2] == (0, 0)
            assert get(conn, key) == (0, content)
        # One native DATA frame may comprise several wire frames. Its CRC must
        # cover exactly that prefix for both known and unknown object lengths.
        for key, hint in zip(short_keys, [len(short), (1 << 64) - 1]):
            request(conn, 2, key, hint)
            upload_body(conn, short, frame_lengths=[1, 17, 79])
            assert response(conn, 2)[:2] == (0, 0)
            assert get(conn, key) == (0, short)
            request(conn, 2, key, hint)
            upload_body(conn, b'x' * len(short), bad_crc=True, frame_lengths=[17, 79, 1])
            assert response(conn, 2)[0] == 3
            assert get(conn, key) == (0, short), 'single-frame CRC rejection replaced the acknowledged object'
    store.stop()
    store.start()
    with store.connect() as conn:
        for key in keys:
            assert get(conn, key) == (0, content)
        for key in short_keys:
            assert get(conn, key) == (0, short)


def immutable_upload_drain(store):
    key = member_key('immutable-drain')
    next_key = member_key('after-immutable-drain')
    old, following = b'immutable acknowledged content', b'next request stays aligned'
    content, lengths = uneven_upload()
    with store.connect() as conn:
        assert put(conn, key, old)[:2] == (0, 0)
        request(conn, 3, key, (1 << 64) - 1)
        upload_body(conn, content, frame_lengths=lengths)
        # Pipeline the next request before reading EXISTS. Every refused byte,
        # including the trailer, must be drained before parsing its header.
        request(conn, 2, next_key, len(following))
        upload_body(conn, following)
        assert response(conn, 3)[0] == 2
        assert response(conn, 2)[:2] == (0, 0)
        assert get(conn, key) == (0, old)
        assert get(conn, next_key) == (0, following)
    store.stop()
    store.start()
    with store.connect() as conn:
        assert get(conn, key) == (0, old)
        assert get(conn, next_key) == (0, following)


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
        pipeline = Store(output / 'write-pipeline', binary, error_wrapper=True)
        stores.append(pipeline)
        pipeline.start()
        def pipeline_normal():
            key = member_key('pipeline-five-chunks')
            content = b''.join(bytes([number]) * CHUNK for number in range(5)) + b'distinct tail' * 13
            with pipeline.connect() as conn:
                assert put(conn, key, content)[:2] == (0, 0)
                assert get(conn, key) == (0, content)
                assert put(conn, key, b'short replacement')[:2] == (0, 0)
                assert get(conn, key) == (0, b'short replacement')
            pipeline.stop()
            pipeline.start()
            with pipeline.connect() as conn:
                assert get(conn, key) == (0, b'short replacement')
        check('two-slot-write-pipeline-reuses-slots-for-five-chunks-and-recovers', pipeline_normal)
        check('uneven-wire-frames-cross-native-slots-with-known-and-unknown-size',
              lambda: uneven_wire_uploads(pipeline))
        check('immutable-existing-drains-uneven-upload-before-pipelined-next-request',
              lambda: immutable_upload_drain(pipeline))
        check('two-pending-data-writes-drain-before-bad-crc-and-next-member-write',
              lambda: pipeline_pending(pipeline, 'bad-crc'))
        check('pending-data-and-partial-second-slot-drain-before-disconnect-and-retry',
              lambda: pipeline_pending(pipeline, 'disconnect'))
        check('data-io-failure-takes-priority-over-bad-crc-and-poisons-until-restart',
              lambda: pipeline_io_failure(pipeline))
        check('flush-io-failure-does-not-publish-or-allow-another-commit-before-restart',
              lambda: pipeline_io_failure(pipeline, 'flush'))
        pipeline.stop()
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
