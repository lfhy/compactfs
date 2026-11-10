#!/usr/bin/env python3
"""RF4 repair/evacuation and measured RF3 writes on owned local/SSH processes.

Never opens an existing volume or kills a process found by name. Large data and
logs remain in a new /data1 directory and a new persistent remote /root directory.
"""
import argparse
import concurrent.futures
import hashlib
import json
import mmap
import os
from pathlib import Path
import random
import re
import shlex
import signal
import socket
import subprocess
import tempfile
import time
import urllib.request


PROBE = r'''package main
import (
 "context"
 "encoding/json"
 "fmt"
 "os"
 "time"
 "github.com/lfhy/compactfs/fs/cluster"
 clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)
func main() {
 ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second); defer cancel()
 var result any
 var err error
 switch os.Args[1] {
 case "placements":
  records:=[]clusterstore.Record{}
  err=clusterstore.WalkSnapshotRecords(ctx,os.Args[2],clusterstore.SnapshotLimits{},func(_ string,r clusterstore.Record)error{records=append(records,r);return nil})
  result=records
 case "nodes":
  var cfg cluster.Config;cfg,err=cluster.LoadConfig(os.Args[2])
  if err!=nil { break }
  var client *cluster.RPCClient;client,err=cluster.DialRPC(ctx,os.Args[3]+"/v1/control",cfg.RPCConfig())
  if err!=nil { break };defer client.Close()
  var nodes []cluster.NodeRegistration;err=client.Call(ctx,"node.list",nil,&nodes);result=nodes
 default: err=fmt.Errorf("unknown probe")
 }
 if err!=nil {fmt.Fprintln(os.Stderr,err);os.Exit(1)}
 if err=json.NewEncoder(os.Stdout).Encode(result);err!=nil {fmt.Fprintln(os.Stderr,err);os.Exit(1)}
}
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='bin/compactfs')
    parser.add_argument('--work-root', default='/data1')
    parser.add_argument('--remote-host', default='root@192.168.41.100')
    parser.add_argument('--local-address', default='192.168.68.254')
    parser.add_argument('--local-only', action='store_true', help='functional smoke; no cross-host performance claim')
    parser.add_argument('--mib', type=int, default=2, help='MiB per writer, generated before timing')
    parser.add_argument('--concurrency', default='1,4,16')
    parser.add_argument('--aligned', action='store_true', help='write from page-aligned mmap buffers to avoid FUSE max-pages splitting')
    parser.add_argument('--report', help='JSON output; default owned workdir/report.json')
    args = parser.parse_args()
    levels = [int(value) for value in args.concurrency.split(',')]
    if args.mib < 1 or not levels or len(set(levels)) != len(levels) or any(value < 1 or value > 64 for value in levels):
        parser.error('positive --mib and concurrency in 1..64 are required')
    if not args.local_only and args.local_address in ('127.0.0.1', 'localhost'):
        parser.error('remote Data requires a routable --local-address')
    binary = Path(args.binary).resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix='compactfs-maintenance-', dir=args.work_root))
    (root / 'owner').write_text('verify-crosshost-maintenance.py\n')
    home = root / 'home'
    (home / '.compactfs').mkdir(parents=True)
    for name in ('config.toml', 'gateway.toml', 'auth.toml'):
        (home / '.compactfs' / name).write_text('')
    empty = root / 'empty.toml'
    empty.write_text('')
    env = dict(os.environ, HOME=str(home))
    report = {
        'success': False, 'root': str(root), 'binary': str(binary),
        'binary_blake2b': hashlib.blake2b(binary.read_bytes()).hexdigest(),
        'physical_hosts': 1 if args.local_only else 2,
        'remote_host': None if args.local_only else args.remote_host,
        'local_address': args.local_address, 'remote_root': None,
        'topology': 'one Gateway, independent Auth, single Meta, four Data; RF3; real FUSE',
        'dataset': 'seeded incompressible unique bytes, generated before timing',
        'codec': 'raw', 'chunk_bytes': 1048576, 'application_write_bytes': 1048576,
        'application_buffer': 'page-aligned anonymous mmap view' if args.aligned else 'ordinary Python bytes slices',
        'cache': 'new FUSE mount; application read cache/read-ahead/staging disabled; host OS page cache retained',
        'sync_boundary': 'each Write confirms RF3 immutable objects and local Meta namespace/placement; fsync backend measured separately; no Meta standby',
        'connection_policy': 'persistent product WebSocket and shared HTTP keep-alive transports; same mount reused across concurrency rounds',
        'background_maintenance_interval': '0', 'checks': [], 'measurements': [],
        'maintenance': [], 'commands': [], 'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
    }
    processes, logs, mounts = [], [], []
    remote_root = None
    used_ports = set()
    node4 = None

    def step(value):
        print(time.strftime('%H:%M:%S'), value, flush=True)

    def ssh(argv, **kwargs):
        return subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', args.remote_host,
                               shlex.join([str(value) for value in argv])], check=True, timeout=30, **kwargs)

    def port():
        while True:
            with socket.socket() as sock:
                sock.bind((args.local_address, 0))
                value = sock.getsockname()[1]
            if value not in used_ports:
                used_ports.add(value)
                return value

    def command(argv):
        result = [str(binary)] + [str(value) for value in argv]
        report['commands'].append(result)
        return result

    def run(argv, timeout=150):
        result = subprocess.run(command(argv), env=env, capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError('owned command failed: ' + repr(argv) + ': ' + result.stderr[-3000:])
        return result.stdout

    def start(name, argv):
        log = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(log)
        proc = subprocess.Popen(command(argv), env=env, stdout=log, stderr=log)
        item = {'process': proc, 'remote': False, 'name': name}
        processes.append(item)
        return item

    def start_remote(name, argv):
        # EOF kills only the direct child. Keep the SSH stdin pipe open until
        # teardown; the PID file permits an intentional owned Data SIGKILL.
        pidfile = remote_root + '/' + name + '.pid'
        code = '''import os,sys,signal,subprocess,threading
p=subprocess.Popen(sys.argv[2:],stdin=subprocess.DEVNULL)
open(sys.argv[1],"w").write(str(p.pid))
def terminate(*unused):
 if p.poll() is None: p.terminate()
for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT): signal.signal(sig,terminate)
threading.Thread(target=lambda:(sys.stdin.buffer.read(),terminate()),daemon=True).start()
try: sys.exit(p.wait())
finally: terminate()
'''
        remote_command = ['env', 'HOME=' + remote_root + '/home', 'python3', '-c', code, pidfile,
                          remote_root + '/compactfs'] + [str(value) for value in argv]
        report['commands'].append(['ssh-owned-supervisor', args.remote_host] + remote_command)
        log = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(log)
        proc = subprocess.Popen(['ssh', '-T', '-o', 'BatchMode=yes', args.remote_host, shlex.join(remote_command)],
                                stdin=subprocess.PIPE, stdout=log, stderr=log)
        item = {'process': proc, 'remote': True, 'pidfile': pidfile, 'name': name}
        processes.append(item)
        return item

    def stop(item, sig=signal.SIGTERM):
        proc = item['process']
        if proc.poll() is not None:
            return
        if item['remote']:
            code = ('import os,sys,signal;from pathlib import Path; '
                    'pid=int(Path(sys.argv[1]).read_text()); '
                    'cmd=Path("/proc/"+str(pid)+"/cmdline").read_bytes().split(b"\\0"); '
                    'assert cmd[0].decode()==sys.argv[2] and sys.argv[3].encode() in cmd,"owned PID mismatch"; '
                    'os.kill(pid,int(sys.argv[4]))')
            ssh(['python3', '-c', code, item['pidfile'], remote_root + '/compactfs', remote_root + '/data-4', str(sig)], capture_output=True)
        else:
            proc.send_signal(sig)
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            if item['remote']:
                if proc.stdin:
                    proc.stdin.close()
                proc.wait(timeout=10)
            else:
                proc.kill()
                proc.wait(timeout=10)

    def wait(check, message, watched=(), timeout=40):
        deadline, last = time.monotonic() + timeout, None
        while time.monotonic() < deadline:
            if any(item['process'].poll() is not None for item in watched):
                raise RuntimeError(message + ': owned process exited; inspect ' + str(root))
            try:
                if check():
                    return
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                last = repr(error)
            time.sleep(.1)
        raise RuntimeError(message + ': timeout: ' + str(last))

    def ready(url, item):
        def healthy():
            with urllib.request.urlopen(url + '/healthz', timeout=1) as response:
                return response.status == 200
        wait(healthy, 'ready ' + url, [item])

    def mounted(point):
        target = str(point.resolve())
        for line in Path('/proc/self/mountinfo').read_text().splitlines():
            actual = re.sub(r'\\([0-7]{3})', lambda match: chr(int(match[1], 8)), line.split()[4])
            if actual == target:
                return True
        return False

    def mount(name):
        point = root / name
        point.mkdir()
        item = start(name, ['-gw', gateway, 'mount', '-c', empty, '--foreground',
                            '--cluster-credentials', credentials / 'client.json', '--data-route', 'direct',
                            '--read-cache-bytes', '0', '--read-ahead', '0', point])
        mounts.append((point, item))
        wait(lambda: mounted(point), 'FUSE mounted ' + name, [item])
        return point

    def unmount_all():
        for point, item in reversed(mounts):
            if mounted(point):
                subprocess.run(['fusermount3', '-u', str(point)], check=True, capture_output=True, timeout=20)
            item['process'].wait(timeout=20)
        mounts.clear()

    def probe(mode, path=None):
        argv = [str(root / 'probe'), mode]
        argv += [str(path)] if mode == 'placements' else [str(credentials / 'data-1.json'), gateway]
        result = subprocess.run(argv, capture_output=True, text=True, timeout=15)
        if result.returncode:
            raise RuntimeError('probe failed: ' + result.stderr[-2000:])
        return json.loads(result.stdout)

    def nodes(count, draining=None):
        result = probe('nodes')
        if len(result) != count:
            return False
        if draining is not None:
            match = next((item for item in result if item['node_id'] == 'data-4'), None)
            return match is not None and match.get('draining', False) == draining
        return True

    def socket_snapshot():
        if args.local_only:
            return {'available': False, 'reason': 'local smoke does not collect remote sockets'}
        code = r'''import json,sys,os
from pathlib import Path
pid=int(Path(sys.argv[1]).read_text())
cmd=Path('/proc/'+str(pid)+'/cmdline').read_bytes().split(b'\0')
assert cmd[0].decode()==sys.argv[2]
inodes=set()
for fd in Path('/proc/'+str(pid)+'/fd').iterdir():
 try:
  v=os.readlink(fd)
  if v.startswith('socket:['): inodes.add(v[8:-1])
 except FileNotFoundError: pass
records=[]
for table in ('tcp','tcp6'):
 for line in Path('/proc/'+str(pid)+'/net/'+table).read_text().splitlines()[1:]:
  v=line.split()
  if v[9] in inodes and v[3]=='01' and int(v[1].split(':')[1],16)==int(sys.argv[3]):
   records.append({'inode':v[9],'family':table,'local':v[1],'remote':v[2]})
print(json.dumps({'available':True,'established':records}))'''
        return json.loads(ssh(['python3', '-c', code, node4['pidfile'], remote_root + '/compactfs', str(data4_port)],
                              capture_output=True, text=True).stdout)

    def process_usage():
        def local_usage(pid):
            stat = Path('/proc/' + str(pid) + '/stat').read_text().rsplit(')', 1)[1].split()
            ticks = os.sysconf('SC_CLK_TCK')
            io = dict(line.split(': ') for line in Path('/proc/' + str(pid) + '/io').read_text().splitlines())
            return {'user_seconds': int(stat[11]) / ticks, 'system_seconds': int(stat[12]) / ticks,
                    'write_bytes': int(io['write_bytes']), 'read_bytes': int(io['read_bytes'])}
        result = {item['name']: local_usage(item['process'].pid) for item in processes
                  if not item['remote'] and item['process'].poll() is None}
        if not args.local_only:
            code = r'''import os,sys,json
from pathlib import Path
pid=int(Path(sys.argv[1]).read_text())
assert Path('/proc/'+str(pid)+'/cmdline').read_bytes().split(b'\0')[0].decode()==sys.argv[2]
v=Path('/proc/'+str(pid)+'/stat').read_text().rsplit(')',1)[1].split()
io=dict(line.split(': ') for line in Path('/proc/'+str(pid)+'/io').read_text().splitlines())
ticks=os.sysconf('SC_CLK_TCK')
print(json.dumps({'user_seconds':int(v[11])/ticks,'system_seconds':int(v[12])/ticks,'write_bytes':int(io['write_bytes']),'read_bytes':int(io['read_bytes'])}))'''
            result['remote-data-4'] = json.loads(ssh(['python3', '-c', code, node4['pidfile'], remote_root + '/compactfs'],
                                                       capture_output=True, text=True).stdout)
        return result

    def object_storage():
        def objects(directory):
            entries = [path.stat().st_size for path in directory.glob('*') if path.is_file()]
            return {'objects': len(entries), 'encoded_bytes': sum(entries)}
        result = {'data-' + str(i): objects(root / ('data-' + str(i)) / 'objects/clusterdata/v1/objects') for i in range(1, 4)}
        if args.local_only:
            result['data-4'] = objects(root / 'data-4/objects/clusterdata/v1/objects')
        else:
            code = 'from pathlib import Path;import sys,json;v=[p.stat().st_size for p in Path(sys.argv[1]).glob("*") if p.is_file()];print(json.dumps({"objects":len(v),"encoded_bytes":sum(v)}))'
            result['data-4'] = json.loads(ssh(['python3', '-c', code, remote_root + '/data-4/objects/clusterdata/v1/objects'],
                                            capture_output=True, text=True).stdout)
        return result

    def maintain(operation):
        cursor, reports = '', []
        for _ in range(100):
            argv = ['-gw', gateway, 'server', 'maintain', '-c', empty, '--cluster-config', credentials / 'admin.json',
                    '--operation', operation, '--timeout', '120s', '--max-objects', '128', '--max-bytes', '64MiB']
            if cursor:
                argv += ['--cursor', cursor]
            before = time.monotonic()
            result = json.loads(run(argv))
            result['wall_seconds'] = time.monotonic() - before
            reports.append(result)
            cursor = result['maintenance'].get('next', '')
            if not cursor:
                report['maintenance'].append({'operation': operation, 'pages': reports})
                return sum(item['maintenance']['copied'] for item in reports)
        raise RuntimeError('maintenance failed to finish bounded scan')

    def inspect(stage, expected_remote):
        unmount_all()
        stop(meta)
        records = probe('placements', root / 'meta/placement.db')
        owners = {}
        for item in records:
            ids = [value['node_id'] for value in item['replicas']]
            assert len(ids) == len(set(ids)) == 3, 'placement lost RF3'
            for value in ids:
                owners[value] = owners.get(value, 0) + 1
            if expected_remote is True:
                assert 'data-4' in ids, 'weighted remote was not selected'
            elif expected_remote is False:
                assert 'data-4' not in ids, 'failed/draining entity remains in placement'
        assert records, 'empty placement index'
        report.setdefault('placement_checks', []).append({'stage': stage, 'records': len(records), 'replicas_by_node': owners})
        return len(records)

    def verify_all(point):
        started = time.monotonic()
        for source in sorted((root / 'source').glob('*')):
            target = point / source.name
            actual = hashlib.blake2b(target.read_bytes()).hexdigest()
            assert actual == datasets[source.name], 'complete read-back mismatch: ' + source.name
        return time.monotonic() - started

    try:
        step('build read-only placement/registry probe in owned directory')
        (root / 'probe.go').write_text(PROBE)
        subprocess.run(['go', 'build', '-trimpath', '-o', str(root / 'probe'), str(root / 'probe.go')],
                       cwd=Path(__file__).resolve().parent.parent, env=dict(os.environ, CGO_ENABLED='0', GOWORK='off'),
                       check=True, timeout=120)
        if not args.local_only:
            remote_root = ssh(['mktemp', '-d', '/root/compactfs-maintenance-XXXXXXXX'], capture_output=True, text=True).stdout.strip()
            if not remote_root.startswith('/root/compactfs-maintenance-'):
                raise RuntimeError('unexpected owned remote directory')
            report['remote_root'] = remote_root
            ssh(['mkdir', '-p', remote_root + '/home/.compactfs'])
            ssh(['python3', '-c', 'from pathlib import Path;import sys;Path(sys.argv[1]).write_text("")', remote_root + '/empty.toml'])
            subprocess.run(['scp', '-q', str(binary), args.remote_host + ':' + remote_root + '/compactfs'], check=True, timeout=60)
            ssh(['chmod', '700', remote_root + '/compactfs'])
            remote_hash = ssh(['python3', '-c', 'import hashlib,sys;print(hashlib.blake2b(open(sys.argv[1],"rb").read()).hexdigest())',
                               remote_root + '/compactfs'], capture_output=True, text=True).stdout.strip()
            assert remote_hash == report['binary_blake2b'], 'remote copied binary mismatch'
            report['remote_binary_blake2b'] = remote_hash
        report['local_kernel'] = ' '.join(os.uname())
        gw_port, auth_port, meta_port = port(), port(), port()
        gateway = 'http://' + args.local_address + ':' + str(gw_port)
        meta_url = 'http://' + args.local_address + ':' + str(meta_port)
        credentials = root / 'credentials'
        gw = start('gateway', ['gw', '-port', gw_port, '--host', args.local_address, '--advertise', gateway])
        ready(gateway, gw)
        run(['server', 'init', '-c', empty, '--directory', credentials, '--data-nodes', '4', '--compute-nodes', '0', '--meta-server', gateway])
        auth = start('auth', ['-gw', gateway, 'auth', '-c', empty, '-port', auth_port, '--host', args.local_address,
                              '--cluster-config', credentials / 'auth.json', '--state', root / 'auth/state.db'])
        meta_args = ['-gw', gateway, 'server', 'meta', '-c', empty, '--cluster-config', credentials / 'meta.json', '--external-auth',
                     '--listen', args.local_address + ':' + str(meta_port), '--metadata', root / 'meta/namespace.db',
                     '--cluster-index', root / 'meta/placement.db', '--cache', '', '--writeback=false', '--metadata-backup=false',
                     '--codec', 'raw', '--worker-mode', 'local', '--chunk-size', '1MiB', '--read-cache-bytes', '0', '--read-ahead', '0',
                     '--sync-mode', 'backend', '--node-lease', '3s', '--maintenance-interval', '0']
        meta = start('meta', meta_args)
        for index in range(1, 4):
            value = port()
            start('data-' + str(index), ['-gw', gateway, 'server', 'data', '--config', empty, '--cluster-config', credentials / ('data-' + str(index) + '.json'),
                                        '--listen', args.local_address + ':' + str(value), '--advertise', 'http://' + args.local_address + ':' + str(value),
                                        '--directory', root / ('data-' + str(index)), '--heartbeat', '200ms', '--weight', '1'])
        if args.local_only:
            data4_port = port()
            data4_args = ['-gw', gateway, 'server', 'data', '--config', empty, '--cluster-config', credentials / 'data-4.json',
                          '--listen', args.local_address + ':' + str(data4_port), '--advertise', 'http://' + args.local_address + ':' + str(data4_port),
                          '--directory', root / 'data-4', '--heartbeat', '200ms', '--weight', '1000']
            launch4 = lambda name, draining=False: start(name, data4_args + (['--draining'] if draining else []))
        else:
            remote_ip = args.remote_host.rsplit('@', 1)[-1]
            data4_port = int(ssh(['python3', '-c', 'import socket;s=socket.socket();s.bind(("0.0.0.0",0));print(s.getsockname()[1])'], capture_output=True, text=True).stdout.strip())
            subprocess.run(['scp', '-q', str(credentials / 'data-4.json'), args.remote_host + ':' + remote_root + '/data-4.json'], check=True, timeout=30)
            ssh(['chmod', '600', remote_root + '/data-4.json'])
            data4_args = ['-gw', gateway, 'server', 'data', '--config', remote_root + '/empty.toml', '--cluster-config', remote_root + '/data-4.json',
                          '--listen', '0.0.0.0:' + str(data4_port), '--advertise', 'http://' + remote_ip + ':' + str(data4_port),
                          '--directory', remote_root + '/data-4', '--heartbeat', '200ms', '--weight', '1000']
            launch4 = lambda name, draining=False: start_remote(name, data4_args + (['--draining'] if draining else []))
        node4 = launch4('data-4')
        ready(meta_url, meta)
        wait(lambda: nodes(4), 'all four Data register with short leases', [meta, auth, node4])
        step('benchmark actual FUSE RF3 writes at concurrency ' + repr(levels))
        source_root = root / 'source'
        source_root.mkdir()
        datasets = {}
        point = mount('mount-write')
        snapshots = []
        for concurrency in levels:
            files = []
            aligned_buffers = []
            for index in range(concurrency):
                name = 'c' + str(concurrency) + '-writer' + str(index)
                payload = random.Random(202611090000 + concurrency * 1000 + index).randbytes(args.mib * 1048576)
                source = source_root / name
                source.write_bytes(payload)
                datasets[name] = hashlib.blake2b(payload).hexdigest()
                if args.aligned:
                    aligned = mmap.mmap(-1, len(payload))
                    aligned[:] = payload
                    aligned_buffers.append(aligned)
                    payload = memoryview(aligned)
                files.append((name, payload))
            def write(item):
                name, data = item
                begin = time.monotonic()
                with open(point / name, 'wb', buffering=0) as output:
                    for offset in range(0, len(data), 1048576):
                        assert output.write(data[offset:offset + 1048576]) == min(1048576, len(data) - offset)
                    wrote = time.monotonic()
                    os.fsync(output.fileno())
                    synced = time.monotonic()
                return {'file': name, 'bytes': len(data), 'write_seconds': wrote - begin, 'fsync_seconds': synced - wrote}
            before_usage, before_storage = process_usage(), object_storage()
            begin = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                workers = list(pool.map(write, files))
            wall = time.monotonic() - begin
            if args.aligned:
                for _, view in files:
                    view.release()
                for aligned in aligned_buffers:
                    aligned.close()
            after_usage, after_storage = process_usage(), object_storage()
            snapshot = socket_snapshot()
            snapshots.append(snapshot)
            measurement = {'concurrency': concurrency, 'bytes': concurrency * args.mib * 1048576, 'wall_seconds': wall,
                           'mib_per_second_backend': concurrency * args.mib / wall, 'workers': workers, 'remote_sockets': snapshot,
                           'process_usage_delta': {name: {key: value - before_usage[name][key] for key, value in usage.items()}
                                                   for name, usage in after_usage.items() if name in before_usage},
                           'object_storage_before': before_storage, 'object_storage_after': after_storage}
            report['measurements'].append(measurement)
            step('concurrency ' + str(concurrency) + ': ' + format(measurement['mib_per_second_backend'], '.2f') + ' MiB/s backend')
        reader = mount('mount-read-initial')
        report['initial_read_verify_seconds'] = verify_all(reader)
        report['datasets_blake2b'] = datasets
        report['checks'].append('independent real FUSE reader matches all unique random files after backend fsync')
        if not args.local_only and len(snapshots) > 1:
            inode_sets = [{v['inode'] for v in snapshot.get('established', [])} for snapshot in snapshots]
            report['remote_connections_persisted_between_rounds'] = sorted(set.intersection(*inode_sets))
        record_count = inspect('initial weighted placement', True)
        meta = start('meta-after-initial-inspection', meta_args)
        ready(meta_url, meta)
        wait(lambda: nodes(4), 'Data renew after Meta restart', [meta, node4])
        step('kill only owned remote Data; wait for its three-second lease to expire')
        stop(node4, signal.SIGKILL)
        wait(lambda: nodes(3), 'failed Data lease expires', [meta])
        copied = maintain('repair')
        assert copied >= record_count, 'repair did not rebuild failed physical replicas'
        inspect('remote lost, repaired to three local nodes', False)
        report['checks'].append('owned remote Data SIGKILL plus lease expiry rebuilds every RF3 placement on remaining three nodes')
        node4 = launch4('data-4-returned')
        meta = start('meta-after-repair-inspection', meta_args)
        ready(meta_url, meta)
        wait(lambda: nodes(4, False), 'returned physical Data and unchanged persistent incarnation', [meta, node4])
        step('rebalance toward returned high-weight remote node')
        assert maintain('rebalance') >= record_count, 'weighted migration did not copy remote replicas'
        inspect('weighted migration returns remote replicas', True)
        stop(node4)
        node4 = launch4('data-4-draining', True)
        meta = start('meta-before-drain', meta_args)
        ready(meta_url, meta)
        wait(lambda: nodes(4, True), 'draining Data remains registered/readable', [meta, node4])
        step('evacuate draining Data without deleting its old entities')
        assert maintain('rebalance') >= record_count, 'draining evacuation did not replace replicas'
        inspect('draining remote evacuated to three local nodes', False)
        meta = start('meta-final', meta_args)
        ready(meta_url, meta)
        wait(lambda: nodes(4, True), 'all nodes renew after final restart', [meta, node4])
        reader = mount('mount-final-fresh')
        report['final_fresh_read_verify_seconds'] = verify_all(reader)
        report['checks'].append('returned remote receives signed durable replicas; draining evacuation removes it from all placements; fresh remount after Meta restarts matches every byte')
        if not args.local_only:
            code = 'from pathlib import Path;import sys,json;p=Path(sys.argv[1]);print(json.dumps({"objects":sum(x.is_file() for x in p.glob("*"))}))'
            report['retained_remote_entities'] = json.loads(ssh(['python3', '-c', code, remote_root + '/data-4/objects/clusterdata/v1/objects'], capture_output=True, text=True).stdout)
            assert report['retained_remote_entities']['objects'] > 0, 'migration eagerly deleted remote entities'
        report['success'] = True
        step('all maintenance and complete read-back checks passed')
    except BaseException as error:
        report['error'] = repr(error)
        step('failed: ' + repr(error))
        raise
    finally:
        cleanup = []
        try:
            unmount_all()
        except BaseException as error:
            cleanup.append('unmount: ' + repr(error))
        for item in reversed(processes):
            try:
                stop(item)
            except BaseException as error:
                cleanup.append(item['name'] + ': ' + repr(error))
        for log in logs:
            log.close()
        if cleanup:
            report['success'] = False
            report['cleanup_errors'] = cleanup
        report['finished_utc'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        target = Path(args.report) if args.report else root / 'report.json'
        target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
        print('report:', target, 'owned logs:', root, flush=True)
        if cleanup:
            raise RuntimeError('owned cleanup failed: ' + repr(cleanup))


if __name__ == '__main__':
    main()
