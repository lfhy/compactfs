#!/usr/bin/env python3
"""Owned processes: peer gateways, independent Auth, RF3 and real FUSE.

The optional SSH Data host exercises real cross-host HTTP transfers. Workload
timings describe a functional regression, not sustained physical link capacity.
Only freshly created directories, Popen-owned processes and mounts are changed.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import re
import signal
import shlex
import socket
import subprocess
import tempfile
import time
import tomllib
import urllib.request


def make_payload(mib, compressible):
    if mib < 1:
        raise ValueError('mib must be positive')
    total = mib * 1048576
    if not compressible:
        return random.Random(20261109).randbytes(total)
    chunks = []
    for index in range((total + 1048575) // 1048576):
        size = min(1048576, total - index * 1048576)
        prefix = (f'compactfs compressible chunk {index:08d}\n'.encode() * 1024)[:65536]
        seed = random.Random(20261123 + index).randbytes(4096)
        chunks.append((prefix + seed + b'A' * size)[:size])
    return b''.join(chunks)


def strict_mount_args(url, config, credentials, data_route, point):
    """Return the exact client policy used by every owned FUSE mount."""
    return ['-gw', url, 'mount', '-c', str(config), '--foreground',
            '--cluster-credentials', str(credentials),
            '--consistency', 'strict', '--client-metadata-cache-ttl', '0',
            '--kernel-metadata-cache=false', '--data-route', data_route,
            str(point)]


def strict_mount_record(name, url, config, credentials, data_route, point):
    return {'name': name, 'point': str(point), 'gateway': url,
            'data_route': data_route, 'credentials': Path(credentials).name,
            'consistency': 'strict', 'client_metadata_cache_ttl': 0,
            'kernel_metadata_cache': False,
            'argv': strict_mount_args(url, config, credentials, data_route, point)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', default='bin/compactfs')
    parser.add_argument('--work-root', default='/data1')
    parser.add_argument('--mib', type=int, default=4)
    parser.add_argument('--codec', choices=('raw', 'gzip', 'zstd'), default='raw',
                        help='Meta CPU codec for the FUSE regression (default raw)')
    parser.add_argument('--compressible', action='store_true',
                        help='use deterministic, compressible payload data instead of incompressible random bytes')
    parser.add_argument('--report')
    parser.add_argument('--namespaces', action='store_true',
                        help='also verify two namespaces, multiple AKs and reader isolation')
    parser.add_argument('--accounts', action='store_true', help='exercise online namespace creation, quota, rotation and revocation')
    parser.add_argument('--append-client', type=Path, help='compiled verify-append-client.go; adds real multi-process append and Meta restart checks')
    parser.add_argument('--fuse-append', action='store_true', help='verify append via two real FUSE mounts and different open flags')
    parser.add_argument('--window-client', type=Path, help='compiled verify-append-client.go; requires concurrent same-file writers to reach Data before either uploads')
    parser.add_argument('--remote-host', help='SSH host on which Data-3 runs on a fresh persistent directory')
    parser.add_argument('--local-address', default='127.0.0.1', help='local address reachable from remote Data')
    args = parser.parse_args()
    if args.mib < 1:
        parser.error('--mib must be positive')
    if args.remote_host and args.local_address == '127.0.0.1':
        parser.error('--remote-host requires --local-address reachable from that host')
    binary = str(Path(args.binary).resolve())
    remote_root = None
    def ssh(argv, **kwargs):
        return subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', args.remote_host,
                               shlex.join([str(value) for value in argv])], check=True, **kwargs)
    if args.remote_host:
        remote_root = ssh(['mktemp', '-d', '/root/compactfs-crosshost-XXXXXXXX'], capture_output=True, text=True).stdout.strip()
        if not remote_root.startswith('/root/compactfs-crosshost-'):
            raise RuntimeError('remote ownership directory validation failed')
        ssh(['mkdir', '-p', remote_root + '/home/.compactfs'])
        subprocess.run(['scp', '-q', binary, args.remote_host + ':' + remote_root + '/compactfs'], check=True)
        ssh(['chmod', '700', remote_root + '/compactfs'])
    root = Path(tempfile.mkdtemp(prefix='compactfs-gateway-regression-', dir=args.work_root))
    (root / 'owner').write_text('verify-gateway-cluster.py\n')
    home = root / 'home'
    config_root = home / '.compactfs'
    config_root.mkdir(parents=True)
    # Default lookups stay inside this invocation's home. Port-specific peer
    # files are created by the product, never edited by this runner.
    for name in ('config.toml', 'gateway.toml', 'auth.toml'):
        (config_root / name).write_text('')
    empty = root / 'empty.toml'
    empty.write_text('')
    env = os.environ.copy()
    env['HOME'] = str(home)
    processes, mounts, logs = [], [], []
    used_ports = set()
    report = {
        'root': str(root), 'binary': binary,
        'binary_blake2b': hashlib.blake2b(Path(binary).read_bytes()).hexdigest(),
        'topology': 'one host, loopback TCP, 3 peer gateways + independent Auth + single Meta + RF3 Data + real FUSE',
        'codec': args.codec, 'payload_mode': 'compressible' if args.compressible else 'incompressible-random',
        'chunk_bytes': 1048576,
        'sync_boundary': 'RF3 objects/descriptors plus local Meta namespace/placement fsync; no Meta standby',
        'checks': [], 'commands': [],
        'namespaces': args.namespaces,
        'remote_host': args.remote_host, 'remote_root': remote_root, 'workload_seconds': [],
    }

    def step(message):
        print(time.strftime('%H:%M:%S'), message, flush=True)

    def port():
        while True:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
                value = sock.getsockname()[1]
            if value not in used_ports:
                used_ports.add(value)
                return value

    def command(argv):
        result = [binary] + [str(value) for value in argv]
        report['commands'].append(result)
        return result

    def run(argv):
        result = subprocess.run(command(argv), capture_output=True, text=True, env=env, timeout=30)
        if result.returncode:
            raise RuntimeError('command failed: ' + repr(argv) + ': ' + result.stderr[-2000:])
        return result

    def start_remote(name, argv):
        # The remote supervisor terminates only its own child on stdin EOF;
        # losing the SSH process cannot leave an unowned storage daemon.
        code = ('import os,sys,subprocess,threading; '
                'p=subprocess.Popen(sys.argv[1:],stdin=subprocess.DEVNULL); '
                'threading.Thread(target=lambda:(sys.stdin.buffer.read(),p.terminate() if p.poll() is None else None),daemon=True).start(); '
                'sys.exit(p.wait())')
        remote_command = ['env', 'HOME=' + remote_root + '/home', 'python3', '-c', code, remote_root + '/compactfs'] + [str(v) for v in argv]
        log = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(log)
        process = subprocess.Popen(['ssh', '-T', '-o', 'BatchMode=yes', args.remote_host,
                                    shlex.join(remote_command)], stdin=subprocess.PIPE, stdout=log, stderr=log)
        processes.append(process)
        return process

    def start(name, argv):
        log = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(log)
        process = subprocess.Popen(command(argv), stdout=log, stderr=log, env=env)
        processes.append(process)
        return process

    def stop(process, sig=signal.SIGTERM):
        if process.poll() is None:
            process.send_signal(sig)
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)

    def discover(url):
        with urllib.request.urlopen(url + '/v1/gateway/discover', timeout=1) as response:
            return json.load(response)

    def wait(check, message, watched=(), seconds=30):
        deadline = time.monotonic() + seconds
        last_error = None
        while time.monotonic() < deadline:
            for process in watched:
                if process.poll() is not None:
                    raise RuntimeError(message + ': owned process exited; logs at ' + str(root))
            try:
                if check():
                    return
            except (OSError, ValueError) as error:
                last_error = repr(error)
            time.sleep(0.05)
        raise RuntimeError(message + ': timeout; last=' + str(last_error))

    def ready(url, process):
        def healthy():
            with urllib.request.urlopen(url + '/healthz', timeout=1) as response:
                return response.status == 200
        wait(healthy, 'service ready ' + url, (process,))

    def tcp_ready(value, process):
        def connected():
            with socket.create_connection((args.local_address, value), timeout=1):
                return True
        wait(connected, 'listener ready ' + str(value), (process,))

    def authority_ready(url, kind, service_id, generation, process):
        ready(url, process)
        with urllib.request.urlopen(url + '/replicaz', timeout=1) as response:
            status = json.load(response)
        assert status['active'] and status['role'] == 'leader' and status['term'] > 0, 'authority is not active'
        term = status['term']
        def visible():
            return all(any(item['kind'] == kind and item['id'] == service_id and
                           item.get('role') == 'leader' and item.get('epoch') == generation and item.get('term') == term
                           for item in discover(gateway)['services']) for gateway in gateways)
        wait(visible, kind + ' current leader routes at every gateway', (process,))
        report.setdefault('authority_readiness', []).append({'kind': kind, 'id': service_id,
                                                           'generation': generation, 'term': term,
                                                           'gateways': [discover(gateway) for gateway in gateways]})

    def mounted(point):
        target = str(point.resolve())
        for line in Path('/proc/self/mountinfo').read_text().splitlines():
            actual = re.sub(r'\\([0-7]{3})', lambda match: chr(int(match.group(1), 8)), line.split()[4])
            if actual == target:
                return True
        return False

    def mount(name, url, expect_failure=False, data_route='direct', credentials='client.json'):
        point = root / name
        point.mkdir()
        credential_path = root / 'credentials' / credentials
        process = start(name, strict_mount_args(url, empty, credential_path, data_route, point))
        mounts.append((point, process))
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if process.poll() is not None:
                if expect_failure and process.returncode:
                    return None, process.returncode
                raise RuntimeError('mount exited: ' + name + '; see owned log')
            if mounted(point):
                if expect_failure:
                    raise AssertionError('fresh FUSE client unexpectedly mounted: ' + name)
                report.setdefault('mount_commands', []).append(
                    strict_mount_record(name, url, empty, credential_path, data_route, point))
                return point, process
            time.sleep(0.05)
        stop(process)
        raise RuntimeError('FUSE mount timeout: ' + name)

    def unmount_all():
        nonlocal namespace_mounts
        failures = []
        for point, process in reversed(mounts):
            try:
                if mounted(point):
                    subprocess.run(['fusermount3', '-u', str(point)], check=True, capture_output=True, timeout=15)
                if process.poll() is None:
                    process.wait(timeout=20)
            except Exception as error:
                stop(process)
                # A closed FUSE connection can still leave an owned mountpoint.
                # Retry a normal unmount; no force/lazy mode or foreign mount.
                if mounted(point):
                    retry = subprocess.run(['fusermount3', '-u', str(point)], capture_output=True, timeout=15)
                    if retry.returncode:
                        failures.append(repr(error))
        mounts.clear()
        namespace_mounts = None
        if failures:
            raise RuntimeError('owned mount cleanup failed: ' + repr(failures))

    def workload(code, *values):
        started = time.monotonic()
        result = subprocess.run(['python3', '-c', code] + [str(value) for value in values],
                                capture_output=True, text=True, env=env, timeout=30)
        if result.returncode:
            raise RuntimeError('FUSE workload failed: ' + result.stderr[-2000:])
        report['workload_seconds'].append(time.monotonic() - started)
        return result.stdout.strip()

    def data_payload_usage():
        usage = []
        for i, node_id in enumerate(data_ids, 1):
            if remote_root and i == 3:
                code = ('import json,sys;from pathlib import Path; '
                        'files=[p for p in Path(sys.argv[1]).glob("*") if p.is_file()]; '
                        'print(json.dumps({"objects":len(files),"bytes":sum(p.stat().st_size for p in files)}))')
                values = json.loads(ssh(['python3', '-c', code, remote_root + '/data-3/objects/clusterdata/v1/objects'],
                                       capture_output=True, text=True).stdout)
            else:
                directory = root / ('data-' + str(i)) / 'objects/clusterdata/v1/objects'
                files = [path for path in directory.glob('*') if path.is_file()]
                values = {'objects': len(files), 'bytes': sum(path.stat().st_size for path in files)}
            usage.append({'node_id': node_id, **values})
        return usage

    namespace_mounts = None

    def append_checks(point):
        name = point / 'append.log'
        seed = b'!' * ((1 << 20) - 17)
        name.write_bytes(seed)
        barrier = root / 'append-barrier'
        barrier.mkdir()
        binary = args.append_client.resolve()
        jobs = []
        for worker, adapter, route, gateway in ((0, 'native', 'direct', gateways[2]),
                                                 (1, 'afero', 'proxy', gateways[1])):
            argv = [str(binary), '-server', gateway, '-credentials', str(root / 'credentials/client.json'),
                    '-route', route, '-adapter', adapter, '-barrier', str(barrier), '-worker', str(worker)]
            report['commands'].append(argv)
            proc = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            jobs.append(proc)
            processes.append(proc)
        wait(lambda: all((barrier / ('ready-' + str(i))).exists() for i in range(2)),
             'separate writers open the same inode', jobs)
        (barrier / 'start').touch()
        receipts = []
        for proc in jobs:
            stdout, stderr = proc.communicate(timeout=70)
            if proc.returncode:
                raise RuntimeError('append writer failed: ' + stderr[-2000:])
            receipts.extend(json.loads(stdout))
        expected = bytearray(seed)
        seen = set()
        for item in sorted(receipts, key=lambda item: item['offset']):
            worker, record, offset, size = (item[key] for key in ('worker', 'record', 'offset', 'bytes'))
            assert offset == len(expected) and size == 256 << 10, 'overlapping or missing append offset'
            assert (worker, record) not in seen, 'duplicate append record'
            seen.add((worker, record))
            marker = ('[%d:%d]' % (worker, record)).encode()
            expected.extend(marker + bytes([ord('A') + worker]) * (size - len(marker)))
        assert seen == {(worker, record) for worker in range(2) for record in range(6)}
        assert name.read_bytes() == expected, 'FUSE readback disagrees with append receipts'
        report['append'] = {'client_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                            'receipts': receipts, 'bytes': len(expected),
                            'sha256': hashlib.sha256(expected).hexdigest()}
        report['checks'].append('two independent Native direct and Afero proxy writers append to one inode; all cross-window records and authoritative offsets match complete FUSE readback')
        return expected

    def fuse_append_checks(first, second):
        name = first / 'fuse-append.log'
        seed = b'!' * ((1 << 20) - 17)
        name.write_bytes(seed)
        barrier = root / 'fuse-append-barrier'
        barrier.mkdir()
        code = '''import fcntl,os,sys,time
point,barrier,writer=sys.argv[1:]
writer=int(writer)
flags=os.O_WRONLY | (os.O_APPEND if writer == 0 else 0)
fd=os.open(point+"/fuse-append.log",flags)
if writer == 0:
    fcntl.fcntl(fd,fcntl.F_SETFL,flags & ~os.O_APPEND)
    assert os.pwrite(fd,b"!",0)==1
    assert os.fstat(fd).st_size==(1<<20)-17, "clearing O_APPEND must restore positional writes"
fcntl.fcntl(fd,fcntl.F_SETFL,flags | os.O_APPEND)
for n in range(24):
    open(f"{barrier}/{writer}-{n}","x").close()
    deadline=time.monotonic()+30
    while not os.path.exists(f"{barrier}/{1-writer}-{n}"):
        if time.monotonic()>deadline:
            raise TimeoutError("paired writer did not reach round")
        time.sleep(.001)
    record=(f"[{writer}:{n}]".encode()+bytes([65+writer])*4096)[:4096]
    assert os.write(fd,record)==len(record)
os.fsync(fd)
os.close(fd)
'''
        jobs = []
        for writer, point in enumerate((first, second)):
            argv = ['python3', '-c', code, str(point), str(barrier), str(writer)]
            report['commands'].append(argv)
            proc = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            jobs.append(proc)
            processes.append(proc)
        for proc in jobs:
            _, stderr = proc.communicate(timeout=60)
            if proc.returncode:
                raise RuntimeError('FUSE append writer failed: ' + stderr[-2000:])
        actual = name.read_bytes()
        report['fuse_append'] = {'records': 48, 'record_bytes': 4096, 'bytes': len(actual),
                                 'sha256': hashlib.sha256(actual).hexdigest()}
        assert actual[:len(seed)] == seed, 'FUSE append damaged existing data'
        assert len(actual) == len(seed) + 48 * 4096, 'FUSE append lost records'
        observed = [actual[off:off + 4096] for off in range(len(seed), len(actual), 4096)]
        expected = [('[%d:%d]' % (writer, record)).encode().ljust(4096, bytes([65 + writer]))
                    for writer in range(2) for record in range(24)]
        assert set(observed) == set(expected), 'FUSE append split or corrupted a record'
        for point in (first, second):
            assert (point / 'fuse-append.log').read_bytes() == actual, 'disagreement between mounts'
        report['checks'].append('two real FUSE mounts concurrently append 48 whole records; toggling O_APPEND with F_SETFL is honored by WRITE and clearing permits positional writes')
        return actual

    def window_checks(first, second):
        name = first / 'windows.bin'
        window = 1 << 20
        with name.open('wb') as fp:
            fp.truncate(2 * window)
            os.fsync(fp.fileno())
        barrier = root / 'window-barrier'
        barrier.mkdir()
        jobs = []
        for worker, route, gateway in ((0, 'direct', gateways[2]), (1, 'proxy', gateways[1])):
            argv = [str(args.window_client.resolve()), '-server', gateway,
                    '-credentials', str(root / 'credentials/client.json'), '-route', route,
                    '-adapter', 'window', '-records', '1', '-size', str(window),
                    '-barrier', str(barrier), '-worker', str(worker)]
            report['commands'].append(argv)
            proc = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            jobs.append(proc)
            processes.append(proc)
        wait(lambda: all((barrier / f'ready-{i}').exists() for i in range(2)), 'both windows opened', jobs)
        (barrier / 'start').touch()
        try:
            wait(lambda: all((barrier / f'put-{i}').exists() for i in range(2)), 'both held Data PUTs', jobs, seconds=6)
        finally:
            report['window_writers_at_put'] = sum((barrier / f'put-{i}').exists() for i in range(2))
        # Up to this point no payload from either write has reached Data.
        assert (second / name.name).read_bytes() == bytes(2 * window)
        (barrier / 'upload').touch()
        for worker, proc in enumerate(jobs):
            stdout, stderr = proc.communicate(timeout=65)
            if proc.returncode:
                raise RuntimeError('window writer failed: ' + stderr[-2000:])
            assert json.loads(stdout) == [dict(worker=worker, record=0, offset=worker*window, bytes=window)]
        want = b''.join((f'[{i}:0]'.encode()).ljust(window, bytes([65+i])) for i in range(2))
        assert (second / name.name).read_bytes() == want, 'disjoint writes lost or mixed bytes'
        report['window_sha256'] = hashlib.sha256(want).hexdigest()
        report['checks'].append('two processes hold same-inode disjoint window leases at real RF3 upload, then both writes commit; cross-mount contents match')
        return want

    def volume_ids():
        # Query authenticated volume metadata without implementing WebSocket or
        # HMAC again in Python. The small SDK probe lives in this owned workdir.
        probe = root / 'volume-probe'
        if not probe.exists():
            source = root / 'volume-probe.go'
            source.write_text('''package main
import (
 "context"
 "encoding/json"
 "fmt"
 "os"
 "path/filepath"
 "time"
 "github.com/lfhy/compactfs/fs/cluster"
 clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)
func main() {
 ctx,cancel:=context.WithTimeout(context.Background(),30*time.Second)
 defer cancel()
 result:=map[string]map[string]string{}
 for _,name:=range os.Args[3:] {
  cfg,err:=cluster.LoadConfig(filepath.Join(os.Args[2],name))
  if err!=nil { fmt.Fprintln(os.Stderr,err);os.Exit(1) }
  client,err:=clusterfs.Dial(ctx,clusterfs.ClientConfig{Server:os.Args[1],ClusterID:cfg.ClusterID,NodeID:cfg.MetaNodeID,NamespaceID:cfg.NamespaceID,AccessKeyID:cfg.AccessKeyID,SecretAccessKey:cfg.SecretAccessKey})
  if err!=nil { fmt.Fprintln(os.Stderr,err);os.Exit(1) }
  result[name]=map[string]string{"namespace_id":cfg.NamespaceID,"volume_id":client.VolumeID()}
  if err:=client.Close();err!=nil { fmt.Fprintln(os.Stderr,err);os.Exit(1) }
 }
 if err:=json.NewEncoder(os.Stdout).Encode(result);err!=nil { fmt.Fprintln(os.Stderr,err);os.Exit(1) }
}
''')
            build_env = os.environ.copy()
            build_env.update({'CGO_ENABLED': '0', 'GOWORK': 'off'})
            result = subprocess.run(['go', 'build', '-trimpath', '-o', str(probe), str(source)],
                                    cwd=Path(__file__).resolve().parent.parent,
                                    env=build_env, capture_output=True, text=True, timeout=120)
            if result.returncode:
                raise RuntimeError('volume SDK probe build failed: ' + result.stderr[-2000:])
        names = ['client.json', 'client-team-a-1.json', 'client-team-a-2.json',
                 'reader-team-a-1.json', 'client-team-b-1.json', 'client-team-b-2.json']
        result = subprocess.run([str(probe), gateways[1], str(root / 'credentials')] + names,
                                capture_output=True, text=True, env=env, timeout=35)
        if result.returncode:
            raise RuntimeError('volume SDK probe failed: ' + result.stderr[-2000:])
        values = json.loads(result.stdout)
        first = values['client-team-a-1.json']['volume_id']
        assert values['client-team-a-2.json']['volume_id'] == first
        assert values['reader-team-a-1.json']['volume_id'] == first
        second = values['client-team-b-1.json']['volume_id']
        assert values['client-team-b-2.json']['volume_id'] == second
        assert len({values['client.json']['volume_id'], first, second}) == 3
        return values

    def namespace_checks(stage):
        nonlocal namespace_mounts
        if namespace_mounts is None:
            step('mount team-a with two AKs, team-b and scoped reader')
            namespace_mounts = (
                mount('namespace-a-first-' + stage, gateways[0], credentials='client-team-a-1.json')[0],
                mount('namespace-a-second-' + stage, gateways[1], data_route='proxy', credentials='client-team-a-2.json')[0],
                mount('namespace-b-' + stage, gateways[2], credentials='client-team-b-1.json')[0],
                mount('namespace-reader-' + stage, gateways[2], data_route='proxy', credentials='reader-team-a-1.json')[0],
            )
        first, second, other, reader = namespace_mounts
        if stage == 'initial':
            result = workload('''import errno,json,os,sys
a,a2,b,reader=sys.argv[1:]
payload_a=b"namespace-A"*8192
payload_b=b"namespace-B"*8192
def write(root,name,payload):
 with open(root+"/"+name,"wb",buffering=0) as f:
  assert f.write(payload)==len(payload)
  os.fsync(f.fileno())
write(a,"same-path",payload_a)
write(b,"same-path",payload_b)
inode_a=os.stat(a+"/same-path").st_ino
inode_b=os.stat(b+"/same-path").st_ino
assert inode_a==inode_b,"isolation test requires equal inode IDs in two runtimes"
assert open(a2+"/same-path","rb").read()==payload_a
assert open(b+"/same-path","rb").read()==payload_b
assert open(reader+"/same-path","rb").read()==payload_a
write(a2,"second-key",b"shared namespace, distinct AK")
assert open(a+"/second-key","rb").read()==b"shared namespace, distinct AK"
assert not os.path.exists(b+"/second-key")
for action in (
 lambda: os.open(reader+"/same-path",os.O_WRONLY|os.O_TRUNC),
 lambda: os.open(reader+"/reader-must-not-create",os.O_WRONLY|os.O_CREAT,0o600),
 lambda: os.rename(reader+"/same-path",reader+"/reader-renamed"),
):
 try:
  value=action()
  if isinstance(value,int): os.close(value)
 except OSError as error:
  assert error.errno in (errno.EACCES,errno.EPERM,errno.EROFS),error
 else:
  raise AssertionError("reader mutated its namespace")
os.rename(a2+"/same-path",a2+"/renamed-A")
assert not os.path.exists(a+"/same-path")
assert open(a+"/renamed-A","rb").read()==payload_a
assert open(b+"/same-path","rb").read()==payload_b
assert not os.path.exists(b+"/renamed-A")
print(json.dumps({"inode_a":inode_a,"inode_b":inode_b,"payload_bytes_each":len(payload_a)}))
''', first, second, other, reader)
            report['namespace_measurements'] = json.loads(result)
            report['checks'].append('real FUSE: two AKs in team-a share writes; equal inode IDs and same paths in team-a/team-b remain isolated; scoped reader reads and rejects truncate/create/rename')

            original = json.loads((root / 'credentials/client-team-a-1.json').read_text())
            invalid = dict(original)
            invalid['secret_access_key'] = 'incorrect-secret-for-owned-regression-only' * 2
            bad_path = root / 'credentials/invalid-sk.json'
            bad_path.write_text(json.dumps(invalid))
            bad_path.chmod(0o600)
            _, code = mount('namespace-invalid-sk', gateways[1], expect_failure=True, credentials=bad_path.name)
            report['namespace_wrong_sk_returncode'] = code
            invalid = dict(original)
            invalid['namespace_id'] = original['namespaces']['team-b']
            bad_path = root / 'credentials/invalid-namespace.json'
            bad_path.write_text(json.dumps(invalid))
            bad_path.chmod(0o600)
            _, code = mount('namespace-invalid-claim', gateways[0], expect_failure=True, credentials=bad_path.name)
            report['namespace_wrong_claim_returncode'] = code
            report['checks'].append('wrong SK and a correct AK/SK carrying the other namespace expectation both fail before FUSE publication')
            report['namespace_volumes'] = volume_ids()
        else:
            workload('''import errno,os,sys
a,a2,b,reader=sys.argv[1:]
assert open(a+"/renamed-A","rb").read()==b"namespace-A"*8192
assert open(b+"/same-path","rb").read()==b"namespace-B"*8192
assert not os.path.exists(b+"/renamed-A")
assert not os.path.exists(a+"/same-path")
with open(a2+"/after-auth","wb",buffering=0) as f:
 assert f.write(b"A-after-auth") == 12
 os.fsync(f.fileno())
with open(b+"/after-auth","wb",buffering=0) as f:
 assert f.write(b"B-after-auth") == 12
 os.fsync(f.fileno())
assert open(a+"/after-auth","rb").read()==b"A-after-auth"
assert open(reader+"/after-auth","rb").read()==b"A-after-auth"
assert open(b+"/after-auth","rb").read()==b"B-after-auth"
try:
 with open(reader+"/after-auth","r+b",buffering=0) as f: f.write(b"forbidden")
except OSError as error: assert error.errno in (errno.EACCES,errno.EPERM,errno.EROFS)
else: raise AssertionError("reader gained write access after Auth restart")
assert open(a+"/after-auth","rb").read()==b"A-after-auth"
''', first, second, other, reader)
            fresh_a, _ = mount('namespace-' + stage + '-a', gateways[2], credentials='client-team-a-2.json')
            fresh_b, _ = mount('namespace-' + stage + '-b', gateways[0], data_route='proxy', credentials='client-team-b-2.json')
            workload('''import sys
assert open(sys.argv[1]+"/after-auth","rb").read()==b"A-after-auth"
assert open(sys.argv[2]+"/after-auth","rb").read()==b"B-after-auth"
assert not __import__("os").path.exists(sys.argv[2]+"/renamed-A")
''', fresh_a, fresh_b)
            assert volume_ids() == report['namespace_volumes'], 'namespace or VolumeID changed after ' + stage
            report['checks'].append(stage + ': scoped STS, fresh second-AK FUSE sessions, reader restrictions and persisted namespace/VolumeIDs remain unchanged')

    try:
        gateway_ports = [port() for _ in range(3)]
        gateways = ['http://' + args.local_address + ':' + str(value) for value in gateway_ports]
        gateway_args, gateway_processes = [], []
        for i, value in enumerate(gateway_ports):
            argv = ['gw', '-port', value, '--host', args.local_address, '--advertise', gateways[i]]
            gateway_args.append(argv)
            process = start('gateway-' + str(i), argv)
            gateway_processes.append(process)
            ready(gateways[i], process)
        step('join three peer gateways')
        run(['-gw', gateways[0], 'gw', 'join', gateways[1]])
        run(['gw', 'join', '-gw', gateways[2], gateways[1]])

        def all_members():
            for i, url in enumerate(gateways):
                state = discover(url)
                expected = set(gateways) - {url}
                if set(state['peers']) != expected:
                    return False
                path = config_root / ('gateway-' + str(gateway_ports[i]) + '.toml')
                if not path.exists():
                    return False
                parsed = tomllib.loads(path.read_text())
                if set(parsed.get('gateway', {}).get('peers', [])) != expected:
                    return False
            return True

        wait(all_members, 'peer mesh and instance TOML persistence', gateway_processes)
        report['checks'].append('join A/B then C/B creates symmetric three-peer membership; each port-specific TOML persists both peers')

        init_args = ['server', 'init', '--directory', root / 'credentials', '--data-nodes', '3',
                     '--compute-nodes', '0', '--meta-server', gateways[0]]
        if args.namespaces:
            init_args += ['--namespaces', 'team-a,team-b', '--namespace-keys', '2']
        run(init_args)
        meta_config = json.loads((root / 'credentials/meta.json').read_text())
        auth_config = json.loads((root / 'credentials/auth.json').read_text())
        meta_id, auth_id = meta_config['replica_id'], auth_config['replica_id']
        for config in (meta_config, auth_config):
            members = config['consensus']['members']
            assert len(members) == 1 and members[0]['id'] == config['replica_id'], 'single-member Raft configuration required'
        data_ids = [json.loads((root / ('credentials/data-' + str(i) + '.json')).read_text())['node_id'] for i in range(1, 4)]
        # Before Meta can expose its active file service, Data must reach its
        # bootstrap RPC. The owner gateway's physical route also reaches that
        # initialization endpoint instead of waiting for the default leader.
        meta_registration = gateways[0] + '/v1/services/meta/' + meta_id
        report['service_ids'] = {'meta': meta_id, 'auth': auth_id, 'data': data_ids}
        report['meta_registration_route'] = meta_registration
        if args.namespaces:
            report['namespace_catalog'] = auth_config['namespaces']
        auth_port, meta_port = port(), port()
        auth_args = ['-gw', gateways[1], 'auth', '-port', auth_port, '--host', args.local_address,
                     '--cluster-config', root / 'credentials/auth.json', '--state', root / 'auth/state.db']
        auth = start('auth', auth_args)
        tcp_ready(auth_port, auth)
        authority_ready('http://' + args.local_address + ':' + str(auth_port), 'auth', auth_id,
                        auth_config['consensus']['generation'], auth)
        meta_url = 'http://' + args.local_address + ':' + str(meta_port)
        meta_args = ['-gw', gateways[0], 'server', 'meta', '-c', empty,
                     '--cluster-config', root / 'credentials/meta.json', '--external-auth',
                     '--listen', args.local_address + ':' + str(meta_port), '--metadata', root / 'meta/namespace.db',
                     '--cluster-index', root / 'meta/placement.db', '--cache', '', '--writeback=false',
                     '--metadata-backup=false', '--codec', args.codec, '--worker-mode', 'local',
                     '--chunk-size', '1MiB', '--read-cache-bytes', '0', '--read-ahead', '0', '--sync-mode', 'backend']
        meta = start('meta', meta_args)
        for i in range(1, 4):
            credential = root / ('credentials/data-' + str(i) + '.json')
            if remote_root and i == 3:
                remote_port = int(ssh(['python3', '-c', 'import socket;s=socket.socket();s.bind(("0.0.0.0",0));print(s.getsockname()[1])'], capture_output=True, text=True).stdout.strip())
                # Resolve separately from SSH syntax so the advertised endpoint is a plain address.
                remote_ip = args.remote_host.rsplit('@', 1)[-1]
                endpoint = 'http://' + remote_ip + ':' + str(remote_port)
                subprocess.run(['scp', '-q', str(credential), args.remote_host + ':' + remote_root + '/data-3.json'], check=True)
                ssh(['chmod', '600', remote_root + '/data-3.json'])
                start_remote('data-3', ['server', 'data', '-gw', gateways[2], '--meta-server', meta_registration,
                             '--cluster-config', remote_root + '/data-3.json',
                             '--listen', '0.0.0.0:' + str(remote_port), '--advertise', endpoint,
                             '--directory', remote_root + '/data-3', '--heartbeat', '200ms'])
                report['topology'] = 'two physical hosts: local 3 gateways + Auth + Meta + 2 Data + real FUSE; remote SSH-owned Data-3, direct HTTP bulk'
            else:
                endpoint = 'http://' + args.local_address + ':' + str(port())
                start('data-' + str(i), ['server', 'data', '-gw', gateways[2], '--meta-server', meta_registration,
                      '--cluster-config', credential,
                      '--listen', endpoint.removeprefix('http://'), '--advertise', endpoint,
                      '--directory', root / ('data-' + str(i)), '--heartbeat', '200ms'])
        step('wait independent Auth, Meta and all Data through any gateway')
        def all_services():
            expected = {('auth', auth_id), ('meta', meta_id)} | {('data', node_id) for node_id in data_ids}
            return all({(item['kind'], item['id']) for item in discover(url)['services']} == expected for url in gateways)
        wait(all_services, 'service discovery convergence', (auth, meta))
        authority_ready(meta_url, 'meta', meta_id, meta_config['consensus']['generation'], meta)
        report['checks'].append('single-member Raft Auth at B and Meta at A use generated physical replica IDs at every gateway; three Data owned by C bootstrap through the owner gateway physical Meta route')

        payload_path = root / 'payload'
        payload = make_payload(args.mib, args.compressible)
        payload_path.write_bytes(payload)
        step('mount two real FUSE clients using only global -gw')
        a, _ = mount('mount-c-direct', gateways[2])
        b, _ = mount('mount-b-proxy', gateways[1], data_route='proxy')
        workload('import os,sys; data=open(sys.argv[2],"rb").read(); f=open(sys.argv[1]+"/confirmed","wb",buffering=0); assert f.write(data)==len(data); os.fsync(f.fileno()); f.close()', a, payload_path)
        workload('import sys; assert open(sys.argv[1]+"/confirmed","rb").read()==open(sys.argv[2],"rb").read()', b, payload_path)
        report['checks'].append('two FUSE clients use global -gw without --server; direct write through C and proxy read through B to Data owned by C match after RF3/backend fsync')
        step('write an identical file through the second FUSE and verify physical RF3 deduplication')
        before_duplicate = data_payload_usage()
        assert all(value['objects'] > 0 and value['bytes'] > 0 for value in before_duplicate), 'initial RF3 payloads are empty'
        assert len({(value['objects'], value['bytes']) for value in before_duplicate}) == 1, 'initial RF3 payload accounting differs across nodes'
        report['dedup'] = {'payload_bytes': len(payload), 'payload_blake2b': hashlib.blake2b(payload).hexdigest(),
                           'before_duplicate': before_duplicate}
        if args.codec == 'raw':
            assert all(value['bytes'] >= len(payload) for value in before_duplicate), \
                'raw codec unexpectedly stored less than the logical payload'
            report['checks'].append('raw codec stored complete RF3 payload data without reported logical-byte shrinking')
        else:
            assert all(value['bytes'] < len(payload) for value in before_duplicate), \
                f'{args.codec} codec did not reduce the physical Data payload below the logical dataset'
            report['checks'].append(
                f'{args.codec} codec preserved a complete FUSE readback while each RF3 Data payload total stayed below the logical dataset')
        workload('import os,sys; data=open(sys.argv[2],"rb").read(); f=open(sys.argv[1]+"/dedup-copy","wb",buffering=0); assert f.write(data)==len(data); os.fsync(f.fileno()); f.close()', b, payload_path)
        after_duplicate = data_payload_usage()
        report['dedup']['after_duplicate'] = after_duplicate
        assert after_duplicate == before_duplicate, 'duplicate FUSE write increased physical Data payloads'
        workload('import os,sys; os.unlink(sys.argv[1]+"/confirmed"); assert open(sys.argv[1]+"/dedup-copy","rb").read()==open(sys.argv[2],"rb").read()', a, payload_path)
        after_unlink = data_payload_usage()
        report['dedup']['after_unlink'] = after_unlink
        assert after_unlink == before_duplicate, 'unlink changed shared RF3 payloads'
        # Retain the survivor under the name consumed by the restart checks.
        workload('import os,sys; os.rename(sys.argv[1]+"/dedup-copy",sys.argv[1]+"/confirmed")', b)
        report['dedup']['survivor'] = 'confirmed'
        report['checks'].append('two FUSE clients write identical payloads to different files; all three physical Data payload counts and bytes stay unchanged on the second write; after unlinking the first, the second reads completely from the other mount')
        if args.append_client:
            step('run two independent atomic append writers and compare all bytes via FUSE')
            appended = append_checks(b)
        if args.fuse_append:
            step('append concurrently using two real FUSE mounts and live O_APPEND flags')
            fuse_appended = fuse_append_checks(a, b)
        if args.window_client:
            step('require two same-file writers to reach Data upload before letting either finish')
            windows = window_checks(a, b)
        if args.namespaces:
            namespace_checks('initial')

        step('stop Auth and require both new identity lookup and STS issue to fail')
        stop(auth, signal.SIGKILL)
        _, code = mount('mount-auth-down', gateways[2], expect_failure=True)
        report['auth_down_fresh_mount_returncode'] = code
        failure = workload('import errno,os,sys; failed=False\ntry:\n f=open(sys.argv[1]+"/auth-must-fail","wb",buffering=0); f.write(b"new STS must require Auth"*1024); os.fsync(f.fileno()); f.close()\nexcept OSError as e:\n assert e.errno!=errno.EINTR; failed=True\nassert failed,"Meta issued new STS while independent Auth was down"\nprint("rejected")', a)
        assert failure == 'rejected'
        report['checks'].append('SIGKILL independent Auth rejects a fresh client connection and rejects a new STS from an existing authenticated FUSE session')

        step('restart Auth with its persistent generation state')
        auth = start('auth-restarted', auth_args)
        tcp_ready(auth_port, auth)
        authority_ready('http://' + args.local_address + ':' + str(auth_port), 'auth', auth_id,
                        auth_config['consensus']['generation'], auth)
        workload('import os,sys; f=open(sys.argv[1]+"/after-auth","wb",buffering=0); assert f.write(b"Auth restarted") == 14; os.fsync(f.fileno()); f.close()', a)
        workload('import sys; assert open(sys.argv[1]+"/after-auth","rb").read()==b"Auth restarted"', b)
        report['checks'].append('same Auth state reopens and authorizes new STS; RF3 write/read succeeds after Auth restart')
        if args.namespaces:
            namespace_checks('after-auth-restart')
        unmount_all()

        step('restart gateway C and reconnect from persisted instance peers')
        stop(gateway_processes[2], signal.SIGKILL)
        gateway_processes[2] = start('gateway-2-restarted', gateway_args[2])
        ready(gateways[2], gateway_processes[2])
        wait(all_members, 'persisted peers auto-reconnect after gateway restart', gateway_processes)
        wait(all_services, 'service renewals converge after gateway restart', (auth, meta))
        c, _ = mount('mount-after-gateway-restart', gateways[2])
        workload('import sys; assert open(sys.argv[1]+"/confirmed","rb").read()==open(sys.argv[2],"rb").read(); assert open(sys.argv[1]+"/after-auth","rb").read()==b"Auth restarted"', c, payload_path)
        report['checks'].append('SIGKILL gateway C, restart without join/peers flags, recover peers from gateway-PORT.toml, renew services and read from a fresh FUSE client')
        if args.accounts:
            step('online namespace/key creation, live quota, rotation and durable revocation')
            def manage(group, action, *values):
                return run(['-gw', gateways[0], 'auth', group, action, '--cluster-config', root / 'credentials/admin.json'] + list(values))
            manage('namespace', 'create', '--name', 'online', '--quota-bytes', '2097152', '--workers', '2', '--max-inflight', '4')
            for name in ('online-1.json', 'online-2.json'):
                manage('key', 'create', '--namespace', 'online', '--out', root / 'credentials' / name)
            online_a, _ = mount('online-a', gateways[0], credentials='online-1.json')
            online_b, _ = mount('online-b', gateways[1], credentials='online-2.json')
            workload('import os,sys; p=sys.argv[1]+"/shared"; f=open(p,"wb",buffering=0); f.write(b"x"*1048576); os.fsync(f.fileno()); f.close()', online_a)
            workload('import sys; assert open(sys.argv[1]+"/shared","rb").read()==b"x"*1048576', online_b)
            workload('''import os,sys
try: os.truncate(sys.argv[1]+"/shared", 3145728)
except OSError: pass
else: raise AssertionError("namespace quota was bypassed")
assert os.stat(sys.argv[1]+"/shared").st_size==1048576
''', online_b)
            old_key = json.loads((root / 'credentials/online-1.json').read_text())['access_key_id']
            manage('key', 'rotate', '--ak', old_key, '--out', root / 'credentials/online-rotated.json', '--wait')
            workload('''import os,sys
try: open(sys.argv[1]+"/revoked-create","wb").close()
except OSError: pass
else: raise AssertionError("revoked existing session admitted a new write")
''', online_a)
            online_c, _ = mount('online-rotated', gateways[2], credentials='online-rotated.json')
            workload('import sys; assert open(sys.argv[1]+"/shared","rb").read()==b"x"*1048576', online_c)
            manage('namespace', 'disable', '--namespace', 'online', '--wait')
            workload('''import sys
try: open(sys.argv[1]+"/disabled-create","wb").close()
except OSError: pass
else: raise AssertionError("disabled namespace admitted a write")
''', online_b)
            manage('namespace', 'update', '--namespace', 'online', '--disabled=false', '--quota-bytes', '4194304', '--wait')
            online_d, _ = mount('online-reenabled', gateways[0], credentials='online-2.json')
            workload('import os,sys; p=sys.argv[1]+"/shared"; os.truncate(p,3145728); assert os.stat(p).st_size==3145728', online_d)
            manage('namespace', 'update', '--namespace', 'online', '--name', 'online-renamed', '--wait')
            online_e, _ = mount('online-renamed', gateways[1], credentials='online-2.json')
            workload('import sys; d=open(sys.argv[1]+"/shared","rb").read(); assert d==b"x"*1048576+b"\\0"*2097152', online_e)
            report['checks'].append('online namespace creation without Meta restart; two AKs share data; quota rejects growth; rotation and namespace disable revoke existing sessions after all Data durable ACK; reenable requires fresh authentication and applies larger quota')
            admin_key = json.loads((root / 'credentials/admin.json').read_text())['access_key_id']
            manage('key', 'rotate', '--ak', admin_key, '--out', root / 'credentials/admin-rotated.json', '--wait')
            retired_admin = subprocess.run(command(['-gw', gateways[0], 'auth', 'namespace', 'list', '--cluster-config', root / 'credentials/admin.json']), capture_output=True, text=True, env=env, timeout=30)
            assert retired_admin.returncode, 'old administrator authenticated after confirmed self rotation'
            run(['-gw', gateways[0], 'auth', 'namespace', 'list', '--cluster-config', root / 'credentials/admin-rotated.json'])
            report['checks'].append('administrator self rotation saves a new 0600 configuration, confirms revocation using the new identity, rejects old admin authentication and retains management access')
        if args.namespaces or args.append_client or args.fuse_append or args.window_client:
            step('restart Meta from its original namespace/placement state and remount')
            unmount_all()
            stop(meta, signal.SIGKILL)
            meta = start('meta-restarted', meta_args)
            wait(all_services, 'Meta registration renews after restart', (auth, meta))
            authority_ready(meta_url, 'meta', meta_id, meta_config['consensus']['generation'], meta)
            if args.namespaces:
                namespace_checks('after-meta-restart')
            if args.append_client or args.fuse_append or args.window_client:
                fresh, _ = mount('append-after-meta-restart', gateways[1], data_route='proxy')
                if args.append_client:
                    assert (fresh / 'append.log').read_bytes() == appended, 'confirmed append lost after Meta restart'
                if args.fuse_append:
                    assert (fresh / 'fuse-append.log').read_bytes() == fuse_appended, 'confirmed FUSE append lost after Meta restart'
                if args.window_client:
                    assert (fresh / 'windows.bin').read_bytes() == windows, 'disjoint writes lost after Meta restart'
                report['checks'].append('SIGKILL and reopen the same Meta namespace, placement and Raft state; fresh FUSE reads every confirmed byte')
            if args.accounts:
                online_f, _ = mount('online-renamed-after-restart', gateways[2], credentials='online-2.json')
                workload('import sys; assert open(sys.argv[1]+"/shared","rb").read()==b"x"*1048576+b"\\0"*2097152', online_f)
                report['checks'].append('online namespace display-name rename preserves its stable storage identity, bytes and existing client config across Meta SIGKILL and restart')
        report['dataset_bytes'] = len(payload)
        report['dataset_blake2b'] = hashlib.blake2b(payload).hexdigest()
        report['gateway_ports'] = gateway_ports
        final_usage = data_payload_usage()
        report['data_object_counts'] = [value['objects'] for value in final_usage]
        report['data_payload_bytes'] = [value['bytes'] for value in final_usage]
        assert all(value > 0 for value in report['data_object_counts']), 'RF3 Data object sets are unexpectedly empty'
        report['success'] = True
        step('all gateway/Auth process checks passed')
    except Exception as error:
        report['success'] = False
        report['error'] = repr(error)
        step('failed: ' + repr(error))
        raise
    finally:
        try:
            unmount_all()
        except Exception as error:
            report['success'] = False
            report['cleanup_error'] = repr(error)
            raise
        finally:
            for process in reversed(processes):
                stop(process)
            for log in logs:
                log.close()
            target = Path(args.report) if args.report else root / 'report.json'
            target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
