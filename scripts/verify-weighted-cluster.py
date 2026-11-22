#!/usr/bin/env python3
"""Real two-host weighted Meta consensus and gateway-only stream regression.

Creates owned local /data1 and remote /root directories. SSH only deploys and
controls owned processes; RPC replication and bulk bytes use the gateway NICs.
No existing process, mount, network rule or storage directory is modified.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import secrets
import select
import shlex
import signal
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

PROBE = r'''package main
import (
 "bytes"
 "context"
 "encoding/json"
 "errors"
 "fmt"
 "io"
 "os"
 "strconv"
 "time"
 "github.com/lfhy/compactfs/fs/cluster"
 clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
 clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
 "github.com/lfhy/compactfs/fs/meta"
)
func main() {
 timeout:=90*time.Second
 if os.Getenv("CPFS_TEST_NO_QUORUM")=="1" {timeout=4*time.Second}
 ctx,cancel:=context.WithTimeout(context.Background(),timeout);defer cancel()
 var result any
 var err error
 if os.Args[1]=="placements" {
  records:=[]clusterstore.Record{}
  err=clusterstore.WalkSnapshotRecords(ctx,os.Args[2],clusterstore.SnapshotLimits{},func(_ string,r clusterstore.Record)error{records=append(records,r);return nil})
  result=records
 } else {
  var cfg cluster.Config;cfg,err=cluster.LoadConfig(os.Args[2]);if err!=nil{fail(err)}
  var c *clusterfs.Client
  c,err=clusterfs.Dial(ctx,clusterfs.ClientConfig{Server:os.Args[3],ClusterID:cfg.ClusterID,NodeID:cfg.MetaNodeID,AccessKeyID:cfg.AccessKeyID,SecretAccessKey:cfg.SecretAccessKey,NamespaceID:cfg.NamespaceID,DataRoute:"proxy"})
  if err!=nil{fail(err)};defer c.Close()
  payload,e:=os.ReadFile(os.Args[5]);if e!=nil{fail(e)}
  offset:=int64(0)
  if len(os.Args)>6 {offset,e=strconv.ParseInt(os.Args[6],10,64);if e!=nil{fail(e)}}
  var n int
  switch os.Args[1] {
  case "write":
   f,e:=c.CreateData(ctx,1,os.Args[4],0);if e!=nil{fail(e)}
   n,err=f.WriteAt(ctx,payload,0);if err==nil&&n!=len(payload){err=io.ErrShortWrite};if err==nil{err=f.Sync(ctx,true)}
   if closeErr:=f.Close(ctx);err==nil{err=closeErr}
  case "read":
   entry,e:=c.Lookup(ctx,1,os.Args[4]);if e!=nil{fail(e)}
   f,e:=c.OpenData(ctx,entry.Inode);if e!=nil{fail(e)}
   got:=make([]byte,len(payload));n,err=f.ReadAt(ctx,got,0)
   if err==io.EOF{err=nil};if err==nil&&(n!=len(payload)||!bytes.Equal(got,payload)){err=fmt.Errorf("complete read-back differs: %d",n)}
   if closeErr:=f.Close(ctx);err==nil{err=closeErr}
  case "write-range":
   entry,e:=c.Lookup(ctx,1,os.Args[4]);if e!=nil{fail(e)}
   f,e:=c.OpenData(ctx,entry.Inode);if e!=nil{fail(e)}
   n,err=f.WriteAt(ctx,payload,offset);if err==nil&&n!=len(payload){err=io.ErrShortWrite};if err==nil{err=f.Sync(ctx,true)}
   if closeErr:=f.Close(ctx);err==nil{err=closeErr}
  case "read-range":
   entry,e:=c.Lookup(ctx,1,os.Args[4]);if e!=nil{fail(e)}
   f,e:=c.OpenData(ctx,entry.Inode);if e!=nil{fail(e)}
   got:=make([]byte,len(payload));n,err=f.ReadAt(ctx,got,offset)
   if err==io.EOF{err=nil};if err==nil&&(n!=len(payload)||!bytes.Equal(got,payload)){err=fmt.Errorf("range read-back differs: offset=%d bytes=%d",offset,n)}
   if closeErr:=f.Close(ctx);err==nil{err=closeErr}
  case "absent":
   if _,e:=c.Lookup(ctx,1,os.Args[4]); !errors.Is(e,meta.ErrNotFound){err=fmt.Errorf("expected absent path: %v",e)}
  default:err=fmt.Errorf("unknown SDK operation")
  }
  result=map[string]any{"operation":os.Args[1],"path":os.Args[4],"offset":offset,"bytes":n,"volume_id":c.VolumeID(),"verified":err==nil}
 }
 if err!=nil{fail(err)}
 if err=json.NewEncoder(os.Stdout).Encode(result);err!=nil{fail(err)}
}
func fail(err error){fmt.Fprintln(os.Stderr,err);os.Exit(1)}
'''


class Link:
    """One owned TCP relay for a directed Raft peer connection."""
    def __init__(self, target):
        self.lock = threading.Lock()
        self.flows = set()
        self.blocked = False
        link = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                incoming = self.request
                with link.lock:
                    if link.blocked:
                        return
                    try:
                        outgoing = socket.create_connection(target, timeout=1)
                    except OSError:
                        return
                    outgoing.settimeout(None)
                    flow = (incoming, outgoing)
                    link.flows.add(flow)
                try:
                    while True:
                        readable, _, _ = select.select(flow, [], [])
                        for src in readable:
                            data = src.recv(65536)
                            if not data:
                                return
                            (outgoing if src is incoming else incoming).sendall(data)
                except OSError:
                    pass
                finally:
                    outgoing.close()
                    with link.lock:
                        link.flows.discard(flow)

        self.server = socketserver.ThreadingTCPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': .05}, daemon=True)
        self.thread.start()

    def block(self, blocked):
        with self.lock:
            self.blocked = blocked
            if blocked:
                # Reset existing WebSockets as well as rejecting new connects.
                for flow in self.flows:
                    for sock in flow:
                        try:
                            sock.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass

    def connected(self):
        with self.lock:
            return bool(self.flows)

    def close(self):
        self.block(True)
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='bin/compactfs')
    parser.add_argument('--work-root', default='/data1')
    parser.add_argument('--remote-host', default='root@192.168.41.100')
    parser.add_argument('--local-address', help='local Gateway listen address; default loopback in --local-only')
    parser.add_argument('--local-only', action='store_true', help='run every service locally and partition its directed Raft connections over TCP')
    parser.add_argument('--mib', type=int, default=4)
    parser.add_argument('--report')
    args = parser.parse_args()
    args.local_address = args.local_address or ('127.0.0.1' if args.local_only else '192.168.68.254')
    if args.mib < 1 or args.mib > 32 or (not args.local_only and args.local_address in ('127.0.0.1', 'localhost')):
        parser.error('use 1..32 MiB and a routable local NIC address for two-host mode')
    if args.local_only and args.local_address != '127.0.0.1':
        parser.error('--local-only uses loopback')
    binary = Path(args.binary).resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix='cpfs-weighted-local-' if args.local_only else 'cpfs-weighted-crosshost-', dir=args.work_root))
    (root / 'owner').write_text('verify-weighted-cluster.py\n')
    home = root / 'home'
    (home / '.compactfs').mkdir(parents=True)
    empty = root / 'empty.toml'
    empty.write_text('')
    env = dict(os.environ, HOME=str(home), NO_PROXY='*', no_proxy='*')
    mesh_key = secrets.token_hex(32)
    remote_ip = '127.0.0.1' if args.local_only else args.remote_host.rsplit('@', 1)[-1]
    processes, logs, used_ports = [], [], set()
    links = {}
    remote_root = None
    report = {
        'success': False, 'root': str(root), 'remote_host': args.remote_host,
        'binary': str(binary), 'binary_blake2b': hashlib.blake2b(binary.read_bytes()).hexdigest(),
        'runner_blake2b': hashlib.blake2b(Path(__file__).read_bytes()).hexdigest(),
        'physical_hosts': 2, 'local_address': args.local_address,
        'topology': 'two local Meta + one remote Meta, independent single-member Raft Auth, two gateways, RF3 from two local Data + one remote Data and a local spare',
        'network': 'only gateways listen on NIC addresses; every Meta member endpoint is an owner gateway physical-service URL; Meta/Auth/Data private listeners are loopback',
        'dataset': 'seeded unique incompressible bytes generated before functional timing',
        'codec': 'raw', 'chunk_bytes': 1048576,
        'cache': 'new client session per operation; decoded read cache/read-ahead/staging disabled; host page cache retained',
        'sync_boundary': 'RF3 durable objects and majority-weight Meta namespace/placement commit; backend fsync before success',
        'performance_scope': 'functional regression timings, not a physical link throughput benchmark',
        'checks': [], 'operations': [], 'commands': [], 'status_history': [],
        'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
    }
    if args.local_only:
        report.update(physical_hosts=1, remote_host=None,
                      topology='3 independent Meta voters, Auth, 2 gateways, RF3 Data plus spare, separate state directories',
                      network='loopback; each directed Raft link has its own TCP relay; Gateway routes still carry all service traffic')

    def step(message):
        print(time.strftime('%H:%M:%S'), message, flush=True)

    def recorded(argv):
        values = [str(value) for value in argv]
        report['commands'].append(['<mesh-key>' if value == mesh_key else value for value in values])
        return values

    def ssh(argv, timeout=40, **kwargs):
        return subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', args.remote_host,
                               shlex.join([str(value) for value in argv])], check=True, timeout=timeout, **kwargs)

    def port(remote=False):
        while True:
            if remote and not args.local_only:
                value = int(ssh(['python3', '-c', 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'], capture_output=True, text=True).stdout.strip())
            else:
                with socket.socket() as sock:
                    sock.bind(('127.0.0.1', 0))
                    value = sock.getsockname()[1]
            if value not in used_ports:
                used_ports.add(value)
                return value

    def run(argv, timeout=120):
        result = subprocess.run(recorded([binary] + list(argv)), env=env, capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError('owned command failed: ' + repr(argv) + ': ' + result.stderr[-3000:])
        return result.stdout

    def start(name, argv, remote=False):
        logfile = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(logfile)
        if remote:
            pidfile = remote_root + '/' + name + '.pid'
            code = '''import os,sys,signal,subprocess,threading
p=subprocess.Popen(sys.argv[2:],stdin=subprocess.DEVNULL)
open(sys.argv[1],"w").write(str(p.pid))
def terminate(*unused):
 if p.poll() is None:p.terminate()
for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):signal.signal(sig,terminate)
def input_end():
 while os.read(0,65536):pass
 terminate()
threading.Thread(target=input_end,daemon=True).start()
try:sys.exit(p.wait())
finally:terminate()
'''
            remote_argv = ['env', 'HOME=' + remote_root + '/home', 'python3', '-c', code, pidfile, remote_root + '/compactfs'] + [str(v) for v in argv]
            recorded(['ssh-owned-supervisor', args.remote_host] + remote_argv)
            process = subprocess.Popen(['ssh', '-T', '-o', 'BatchMode=yes', args.remote_host, shlex.join(remote_argv)], stdin=subprocess.PIPE, stdout=logfile, stderr=logfile)
            item = {'process': process, 'remote': True, 'name': name, 'pidfile': pidfile}
        else:
            process = subprocess.Popen(recorded([binary] + list(argv)), env=env, stdout=logfile, stderr=logfile)
            item = {'process': process, 'remote': False, 'name': name}
        processes.append(item)
        return item

    def stop(item, sig=signal.SIGTERM):
        process = item['process']
        if item.get('paused') and process.poll() is None:
            process.send_signal(signal.SIGCONT)
            item['paused'] = False
        if process.poll() is not None:
            return
        def remote_signal(value):
            code = r'''import os,sys,signal
from pathlib import Path
pid=int(Path(sys.argv[1]).read_text())
cmd=Path('/proc/'+str(pid)+'/cmdline').read_bytes().split(b'\0')
assert cmd[0].decode()==sys.argv[2], 'foreign PID'
assert any(sys.argv[3].encode() in value for value in cmd), 'foreign directory'
os.kill(pid,int(sys.argv[4]))'''
            ssh(['python3', '-c', code, item['pidfile'], remote_root + '/compactfs', remote_root, int(value)], capture_output=True)
        if item['remote']:
            remote_signal(sig)
        else:
            # Popen owns this PID; never locate a process by executable name.
            process.send_signal(sig)
        try:
            process.wait(timeout=25)
        except subprocess.TimeoutExpired:
            if item['remote']:
                remote_signal(signal.SIGKILL)
                process.wait(timeout=15)
            else:
                process.kill()
                process.wait(timeout=15)

    def get_json(url):
        request = urllib.request.Request(url, headers={'X-Cpfs-Mesh-Key': mesh_key})
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=3) as response:
            return json.load(response)

    def gateway_connections():
        code = r'''import json,os,socket,sys
from pathlib import Path
pid=int(Path(sys.argv[1]).read_text()) if sys.argv[2]=='remote' else int(sys.argv[1])
cmd=Path('/proc/'+str(pid)+'/cmdline').read_bytes().split(b'\0')
assert cmd[0].decode()==sys.argv[3], 'foreign gateway PID'
inodes=set()
for fd in Path('/proc/'+str(pid)+'/fd').iterdir():
 try:
  target=os.readlink(fd)
  if target.startswith('socket:['):inodes.add(target[8:-1])
 except FileNotFoundError:pass
values=[]
for line in Path('/proc/'+str(pid)+'/net/tcp').read_text().splitlines()[1:]:
 fields=line.split()
 if fields[9] not in inodes or fields[3]!='01':continue
 def endpoint(raw):
  address,port=raw.split(':');return socket.inet_ntop(socket.AF_INET,bytes.fromhex(address)[::-1])+':'+str(int(port,16))
 values.append({'local':endpoint(fields[1]),'remote':endpoint(fields[2])})
print(json.dumps(values))'''
        local = subprocess.run(['python3', '-c', code, str(local_gateway['process'].pid), 'local', str(binary)], capture_output=True, text=True, check=True, timeout=10)
        if args.local_only:
            remote = subprocess.run(['python3', '-c', code, str(remote_gateway['process'].pid), 'local', str(binary)], capture_output=True, text=True, check=True, timeout=10)
        else:
            remote = ssh(['python3', '-c', code, remote_gateway['pidfile'], 'remote', remote_root+'/compactfs'], capture_output=True, text=True)
        found = {'local_gateway': json.loads(local.stdout), 'remote_gateway': json.loads(remote.stdout)}
        assert any(value['remote'] == remote_ip+':'+str(remote_gw_port) for value in found['local_gateway']), 'missing real local-to-remote gateway TCP connection'
        assert any(value['local'] == remote_ip+':'+str(remote_gw_port) and value['remote'].startswith(args.local_address+':') for value in found['remote_gateway']), 'missing remote NIC gateway TCP peer'
        return found

    def wait(check, message, watched=(), seconds=90):
        deadline, last = time.monotonic() + seconds, None
        while time.monotonic() < deadline:
            for item in watched:
                if item['process'].poll() is not None:
                    raise RuntimeError(message + ': owned process exited; inspect ' + str(root / (item['name']+'.log')))
            try:
                value = check()
                if value:
                    return value
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                last = repr(error)
            time.sleep(.2)
        raise RuntimeError(message + ': timeout; last=' + str(last))

    def discover(url):
        return get_json(url + '/v1/gateway/discover')

    def sdk(operation, name, endpoint=None, must_fail=False, payload_file=None, offset=None):
        started = time.monotonic()
        probe_env = dict(env, CPFS_TEST_NO_QUORUM='1' if must_fail else '0')
        argv = [root/'probe', operation, credentials/'client.json', endpoint or local_gw, name, payload_file or root/'payload']
        if offset is not None:
            argv.append(offset)
        result = subprocess.run(recorded(argv),
                                capture_output=True, text=True, env=probe_env, timeout=20 if must_fail else 100)
        if must_fail:
            assert result.returncode > 0, 'minority accepted ' + operation + ' on ' + name
            report['operations'].append({'operation': operation, 'path': name, 'expected_rejection': True,
                                         'stderr': result.stderr[-2000:], 'seconds': time.monotonic() - started})
            return
        if result.returncode:
            raise RuntimeError('SDK operation failed: ' + operation + ': ' + result.stderr[-3000:])
        item = json.loads(result.stdout)
        item['seconds'] = time.monotonic() - started
        report['operations'].append(item)
        return item

    def start_helper(name, helper, argv):
        logfile = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(logfile)
        process = subprocess.Popen(recorded([helper] + [str(value) for value in argv]), env=env, stdout=logfile, stderr=logfile)
        item = {'process': process, 'remote': False, 'name': name}
        processes.append(item)
        return item

    def admin(action, endpoint, request=None):
        argv = [root/'writerlease-admin', '-action', action, '-cluster-config', credentials/'admin.json', '-endpoint', endpoint]
        if request is not None:
            request_path = root / ('writerlease-' + action + '.json')
            request_path.write_text(json.dumps(request))
            argv += ['-request', request_path]
        result = subprocess.run(recorded(argv), env=env, capture_output=True, text=True, timeout=30)
        if result.returncode:
            raise RuntimeError('writerlease ' + action + ' failed: ' + result.stderr[-3000:])
        return json.loads(result.stdout)

    def paused_writer(name, file_name, payload, offset, barrier, expect):
        directory = root / barrier
        directory.mkdir()
        payload_path = root / (barrier + '.payload')
        payload_path.write_bytes(payload)
        item = start_helper(name, root/'delayed-writer', [
            '-server', local_gw, '-credentials', credentials/'client.json', '-route', 'proxy',
            '-barrier', directory, '-path', file_name, '-payload', payload_path, '-offset', str(offset),
            '-marker', 'writer-put', '-resume', 'writer-resume', '-result', directory/'result.json',
            '-expect', expect])
        wait(lambda: (directory/'writer-put').exists(), name + ' reaches the first Data PUT', [item])
        plan = json.loads((directory/'writer-plan.json').read_text())
        assert plan['inode'] > 0 and plan['offset'] == offset and plan['bytes'] == len(payload), plan
        item['process'].send_signal(signal.SIGSTOP)
        item['paused'] = True
        return item, directory, plan

    def matching_lease(endpoint, plan):
        def found():
            result = admin('list', endpoint)
            matches = [record for record in (result.get('leases') or [])
                       if record['file_id'] == plan['inode'] and record['start'] == plan['offset']
                       and record['end'] == plan['offset'] + plan['bytes'] and record['writer_id'] == 'client']
            return (result, matches[0]) if len(matches) == 1 else None
        return wait(found, 'the paused writer has exactly one durable lease')

    def resume_writer(item, directory):
        (directory/'writer-resume').write_text('')
        item['process'].send_signal(signal.SIGCONT)
        item['paused'] = False
        wait(lambda: item['process'].poll() is not None, item['name'] + ' exits after its delayed RPC', seconds=60)
        result_path = directory/'result.json'
        if not result_path.exists():
            raise RuntimeError(item['name'] + ' produced no result; log=' + str(root/(item['name']+'.log')))
        result = json.loads(result_path.read_text())
        if item['process'].returncode:
            raise RuntimeError(item['name'] + ' rejected an expected outcome: ' + repr(result))
        return result

    def statuses():
        values = {}
        for i, endpoint in enumerate(meta_bases):
            try:
                values[i] = get_json(endpoint + '/replicaz')
            except (OSError, ValueError):
                pass
        return values

    def leader(exclude=()):
        def found():
            values = statuses()
            candidates = [i for i, value in values.items() if i not in exclude and value.get('active') and value.get('role') == 'leader']
            if len(candidates) > 1:
                raise RuntimeError('multiple active leaders: ' + repr(values))
            if not candidates:
                return None
            index = candidates[0]
            with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(meta_bases[index]+'/healthz', timeout=3) as response:
                if response.status != 200:
                    return None
            observed = discover(local_gw)
            term = values[index].get('term', 0)
            if not any(service['kind'] == 'meta' and service['id'] == 'meta-'+str(index+1)
                       and service.get('role') == 'leader' and service.get('term') == term
                       for service in observed['services']):
                return None
            return index, values
        index, values = wait(found, 'active Meta quorum leader')
        report['status_history'].append(values)
        return index

    def wait_data(index):
        # The old leader may have returned a lease just before losing quorum.
        # Only count health checks after that lease (configured as 2s) expires.
        count_after = time.monotonic() + 2.1
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        urls = [meta_bases[index]+'/healthz'] + [f'http://127.0.0.1:{p}/healthz' for p in data_ports[:3]]
        def registered():
            if time.monotonic() < count_after:
                return False
            for url in urls:
                with opener.open(url, timeout=2) as response:
                    if response.status != 200:
                        return False
            return True
        wait(registered, 'all three Data leases reach the elected Meta', seconds=45)

    def start_meta(i):
        is_remote = i == 2
        base = remote_root if is_remote else str(root)
        cfg = base + '/credentials/meta-' + str(i+1) + '.json'
        directory = base + '/meta-' + str(i+1)
        gw = remote_gw if is_remote else local_gw
        argv = ['-gw', gw, 'server', 'meta', '-c', base+'/empty.toml', '--cluster-config', cfg,
                '--listen', '127.0.0.1:'+str(meta_ports[i]), '--advertise', 'http://127.0.0.1:'+str(meta_ports[i]),
                '--metadata', directory+'/namespace.db', '--cluster-index', directory+'/placement.db', '--authority-directory', directory+'/authority',
                '--external-auth', '--auth-server', gw, '--mesh-key', mesh_key, '--node-lease', '2s',
                '--maintenance-interval', '300ms', '--cache', '', '--writeback=false', '--metadata-backup=false',
                '--codec', 'raw', '--worker-mode', 'local', '--chunk-size', '1MiB', '--read-cache-bytes', '0', '--read-ahead', '0', '--sync-mode', 'backend']
        return start('meta-'+str(i+1), argv, remote=is_remote and not args.local_only)

    def start_data(i):
        is_remote = i == 2
        base = remote_root if is_remote else str(root)
        argv = ['-gw', remote_gw if is_remote else local_gw, 'server', 'data', '-c', base+'/empty.toml',
                '--cluster-config', base+'/credentials/data-'+str(i+1)+'.json', '--listen', '127.0.0.1:'+str(data_ports[i]),
                '--advertise', 'http://127.0.0.1:'+str(data_ports[i]), '--directory', base+'/data-'+str(i+1),
                '--heartbeat', '200ms', '--mesh-key', mesh_key]
        return start('data-'+str(i+1), argv, remote=is_remote and not args.local_only)

    try:
        report['go_build_info'] = subprocess.run(['go', 'version', '-m', str(binary)], capture_output=True, text=True, check=True, timeout=20).stdout
        if args.local_only:
            remote_root = str(root)
        else:
            step('create owned remote directory and copy identical binary')
            remote_root = ssh(['mktemp', '-d', '/root/cpfs-weighted-crosshost-XXXXXXXX'], capture_output=True, text=True).stdout.strip()
            if not remote_root.startswith('/root/cpfs-weighted-crosshost-'):
                raise RuntimeError('unexpected remote ownership path')
            report['remote_root'] = remote_root
            ssh(['mkdir', '-p', remote_root+'/home/.compactfs', remote_root+'/credentials'])
            ssh(['python3', '-c', 'from pathlib import Path;import sys;Path(sys.argv[1]).write_text("")', remote_root+'/empty.toml'])
            subprocess.run(['scp', '-q', str(binary), args.remote_host+':'+remote_root+'/compactfs'], check=True, timeout=90)
            ssh(['chmod', '700', remote_root+'/compactfs'])
            copied = ssh(['python3', '-c', 'import hashlib,sys;print(hashlib.blake2b(open(sys.argv[1],"rb").read()).hexdigest())', remote_root+'/compactfs'], capture_output=True, text=True).stdout.strip()
            assert copied == report['binary_blake2b'], 'remote binary differs'
        local_gw_port, remote_gw_port = port(), port(True)
        local_gw = 'http://'+args.local_address+':'+str(local_gw_port)
        remote_gw = 'http://'+remote_ip+':'+str(remote_gw_port)
        gateways = [local_gw, remote_gw]
        meta_ports = [port(), port(), port(True)]
        data_ports = [port(), port(), port(True), port()]
        meta_bases = [(remote_gw if i == 2 else local_gw)+'/v1/services/meta/meta-'+str(i+1) for i in range(3)]
        report['gateway_addresses'], report['meta_routes'] = gateways, meta_bases
        local_gateway = start('gateway-local', ['gw', '-c', empty, '--host', args.local_address, '--port', local_gw_port, '--advertise', local_gw, '--region', 'local', '--mesh-key', mesh_key])
        remote_gateway = start('gateway-remote', ['gw', '-c', remote_root+'/empty.toml', '--host', remote_ip, '--port', remote_gw_port, '--advertise', remote_gw, '--region', 'remote', '--mesh-key', mesh_key], remote=not args.local_only)
        for address, item in zip(gateways, [local_gateway, remote_gateway]):
            wait(lambda address=address: discover(address), 'gateway '+address, [item])
        run(['-gw', local_gw, 'gw', 'join', '--mesh-key', mesh_key, remote_gw])
        wait(lambda: all(len(discover(address)['peers']) == 1 for address in gateways), 'symmetric two-host gateway membership')
        credentials = root/'credentials'
        members = ','.join('meta-'+str(i+1)+'@'+meta_bases[i]+'@1@'+str(120-i*20) for i in range(3))
        report['meta_voting_weights'] = {f'meta-{i+1}': 1 for i in range(3)}
        report['meta_election_priorities'] = {f'meta-{i+1}': 120-i*20 for i in range(3)}
        step('initialize fixed three-member Meta group with gateway-only member URLs')
        run(['server', 'init', '-c', empty, '--directory', credentials, '--data-nodes', '4', '--compute-nodes', '0', '--meta-server', local_gw, '--meta-raft-members', members])
        # Region is a network label. It never changes the voting membership.
        for path in credentials.glob('*.json'):
            config = json.loads(path.read_text())
            name = path.stem
            config['region'] = 'remote' if name in ('meta-3', 'data-3') else 'local'
            for member in (config.get('consensus') or {}).get('members', []):
                member['region'] = 'remote' if member['id'] == 'meta-3' else 'local'
            path.write_text(json.dumps(config))
            path.chmod(0o600)
        if args.local_only:
            # Endpoint locations are outside Raft's voting hash. Only private
            # member transport uses these endpoints; clients and status probes
            # use the real Gateway routes above.
            for src in range(3):
                path = credentials / f'meta-{src+1}.json'
                config = json.loads(path.read_text())
                for dst, member in enumerate(config['consensus']['members']):
                    assert member['id'] == f'meta-{dst+1}'
                    if src != dst:
                        gateway_port = remote_gw_port if dst == 2 else local_gw_port
                        link = Link(('127.0.0.1', gateway_port))
                        links[src, dst] = link
                        member['endpoint'] = f'http://127.0.0.1:{link.port}/v1/services/meta/meta-{dst+1}'
                path.write_text(json.dumps(config))
            report['raft_relay_ports'] = {f'meta-{src+1}->meta-{dst+1}': link.port for (src, dst), link in links.items()}
        else:
            for name in ('meta-3.json', 'data-3.json'):
                subprocess.run(['scp', '-q', str(credentials/name), args.remote_host+':'+remote_root+'/credentials/'+name], check=True, timeout=30)
            remote_meta = json.loads((credentials/'meta-3.json').read_text())
            bootstrap = remote_meta['consensus'].get('bootstrap_file')
            if bootstrap:
                subprocess.run(['scp', '-q', str(credentials/bootstrap), args.remote_host+':'+remote_root+'/credentials/'+bootstrap], check=True, timeout=30)
            ssh(['chmod', '-R', 'go-rwx', remote_root+'/credentials'])
        (root/'probe.go').write_text(PROBE)
        subprocess.run(['go', 'build', '-trimpath', '-o', str(root/'probe'), str(root/'probe.go')], cwd=Path(__file__).resolve().parent.parent,
                       env=dict(os.environ, CGO_ENABLED='0', GOWORK='off'), check=True, timeout=120)
        for name in ('delayed-writer', 'renewed-writer', 'writerlease-admin'):
            subprocess.run(['go', 'build', '-trimpath', '-o', str(root/name), str(Path(__file__).resolve().parent/('verify-'+name+'.go'))],
                           cwd=Path(__file__).resolve().parent.parent,
                           env=dict(os.environ, CGO_ENABLED='0', GOWORK='off'), check=True, timeout=120)
        payload = random.Random(20261109).randbytes(args.mib*1048576)
        (root/'payload').write_bytes(payload)
        report['dataset_blake2b'] = hashlib.blake2b(payload).hexdigest()
        delayed_window = 1 << 20
        delayed_seed = bytes([0x11]) * delayed_window + bytes([0x22]) * delayed_window
        delayed_old = bytes([0xA1]) * delayed_window
        delayed_old_failover = bytes([0xA3]) * delayed_window
        delayed_new = bytes([0xB2]) * delayed_window
        renewed_window = 1 << 20
        renewed_old = bytes([0xC3]) * renewed_window
        renewed_new = random.Random(20261122).randbytes(renewed_window)
        report['renewed_writer_window'] = renewed_window
        report['renewed_writer_old_blake2b'] = hashlib.blake2b(renewed_old).hexdigest()
        report['renewed_writer_new_blake2b'] = hashlib.blake2b(renewed_new).hexdigest()
        report['delayed_writer_window'] = delayed_window
        report['delayed_writer_seed_blake2b'] = hashlib.blake2b(delayed_seed).hexdigest()
        report['delayed_writer_old_blake2b'] = hashlib.blake2b(delayed_old).hexdigest()
        report['delayed_writer_failover_old_blake2b'] = hashlib.blake2b(delayed_old_failover).hexdigest()
        report['delayed_writer_new_blake2b'] = hashlib.blake2b(delayed_new).hexdigest()
        auth_port = port()
        auth = start('auth', ['-gw', local_gw, 'auth', '-c', empty, '--cluster-config', credentials/'auth.json', '--host', '127.0.0.1', '--port', auth_port,
                              '--advertise', 'http://127.0.0.1:'+str(auth_port), '--state', root/'auth/state.db', '--mesh-key', mesh_key])
        meta_nodes = [start_meta(i) for i in range(3)]
        data_nodes = [start_data(i) for i in range(3)]
        first_leader = leader()
        report['initial_leader'] = first_leader+1
        wait(lambda: all(len(discover(address)['services']) >= 7 for address in gateways), 'all private services discoverable at both NIC gateways')
        if args.local_only:
            wait_data(first_leader)
        step('write and read through a fresh SDK session and real gateway data streams')
        sdk('write', 'before-failover')
        sdk('read', 'before-failover')
        report['gateway_tcp_connections'] = gateway_connections()
        if args.local_only:
            report['checks'].append('three independent Meta processes replicate over real TCP and Gateway routes; separate RF3 Data directories return every confirmed byte')
            (root/'renewed-old').write_bytes(renewed_old)
            (root/'renewed-new').write_bytes(renewed_new)
            step('renew a prepared immutable upload, use its new STS for RF3, and keep the mapping unpublished until commit')
            sdk('write', 'renewed-window.bin', payload_file=root/'renewed-old')
            sdk('read', 'renewed-window.bin', payload_file=root/'renewed-old')
            renewed_directory = root/'renewed-upload'
            renewed_directory.mkdir()
            renewed_item = start_helper('renewed-writer', root/'renewed-writer', [
                '-server', local_gw, '-credentials', credentials/'client.json', '-route', 'proxy',
                '-barrier', renewed_directory, '-path', 'renewed-window.bin',
                '-payload', root/'renewed-new', '-result', renewed_directory/'result.json'])
            wait(lambda: (renewed_directory/'prepared.json').exists(),
                 'independent writer prepares the unique immutable object', [renewed_item])
            renewed_prepared = json.loads((renewed_directory/'prepared.json').read_text())
            assert renewed_prepared['grant_format'] == 2 and len(renewed_prepared['grant_nodes']) == 3, renewed_prepared
            assert len(set(renewed_prepared['grant_nodes'])) == 3, renewed_prepared
            initial_snapshot, initial_lease = matching_lease(meta_bases[first_leader], renewed_prepared)
            assert initial_lease['id'] == renewed_prepared['lease_id'] and initial_lease['fence'] == renewed_prepared['lease_fence'], initial_lease
            (renewed_directory/'continue-prepared').write_text('')
            wait(lambda: (renewed_directory/'renewed.json').exists(),
                 'independent writer renews the prepared object before RF3 PUT', [renewed_item])
            renewed_plan = json.loads((renewed_directory/'renewed.json').read_text())
            assert renewed_plan['previous_lease_epoch'] == renewed_prepared['lease_epoch'], renewed_plan
            assert renewed_plan['lease_epoch'] > renewed_prepared['lease_epoch'], renewed_plan
            assert renewed_plan['lease_id'] == renewed_prepared['lease_id'] and renewed_plan['lease_fence'] == renewed_prepared['lease_fence'], renewed_plan
            assert renewed_plan['object_id'] == renewed_prepared['object_id'] and renewed_plan['object_ref'] == renewed_prepared['object_ref'], renewed_plan
            for field in ('grant_nodes', 'grant_incarnations', 'upload_ids', 'attempt_ids'):
                assert renewed_plan[field] == renewed_prepared[field], (field, renewed_prepared, renewed_plan)
            assert renewed_plan['token_sha256'] != renewed_prepared['token_sha256'], renewed_plan
            def renewed_lease_visible():
                result = admin('list', meta_bases[first_leader])
                matches = [record for record in (result.get('leases') or []) if record['id'] == renewed_plan['lease_id']]
                if len(matches) != 1:
                    return None
                record = matches[0]
                if record['epoch'] != renewed_plan['lease_epoch'] or record['fence'] != renewed_plan['lease_fence']:
                    return None
                return result, record
            renewed_snapshot, renewed_lease = wait(renewed_lease_visible, 'renewed writer lease epoch is durable in Meta consensus')
            (renewed_directory/'continue-put').write_text('')
            wait(lambda: (renewed_directory/'published.json').exists(),
                 'renewed grants complete all three immutable PUTs and publish', [renewed_item])
            renewed_published = json.loads((renewed_directory/'published.json').read_text())
            assert len(renewed_published['receipts']) == 3, renewed_published
            assert len({receipt['node_id'] for receipt in renewed_published['receipts']}) == 3, renewed_published
            # Publish is only the immutable-object commit. The inode mapping must
            # still point at the original bytes until the delayed direct.commit.
            sdk('read', 'renewed-window.bin', payload_file=root/'renewed-old')
            (renewed_directory/'continue-commit').write_text('')
            def renewed_complete():
                if (renewed_directory/'result.json').exists():
                    return True
                if renewed_item['process'].poll() is not None:
                    raise RuntimeError('renewed writer exited without a result; log=' + str(root/'renewed-writer.log'))
                return False
            wait(renewed_complete, 'renewed writer commits and reads back its payload', seconds=90)
            renewed_item['process'].wait(timeout=15)
            if renewed_item['process'].returncode:
                raise RuntimeError('renewed writer failed; log=' + str(root/'renewed-writer.log'))
            renewed_result = json.loads((renewed_directory/'result.json').read_text())
            assert renewed_result['success'] and renewed_result['receipts'] == 3 and renewed_result['readback_verified'], renewed_result
            assert renewed_result['renewed_epoch'] > renewed_result['prepared_epoch'], renewed_result
            assert renewed_result['published_hash'] == renewed_prepared['payload_hash'], renewed_result
            sdk('read', 'renewed-window.bin', payload_file=root/'renewed-new')
            report['renewed_writer'] = {
                'prepared': renewed_prepared, 'renewed': renewed_plan,
                'published': renewed_published, 'result': renewed_result,
                'initial_fence': initial_snapshot['fence'], 'renewed_fence': renewed_snapshot['fence'],
                'initial_lease': initial_lease, 'renewed_lease': renewed_lease}
            report['checks'].append('an independent writer renews a prepared immutable upload through a durable Meta epoch, uses only the new STS for all three RF3 PUTs, publishes the object, and leaves the inode mapping unchanged until direct.commit')
            step('pause an independent writer, revoke its durable lease, and require its delayed commit to fail stale')
            (root/'delayed-seed').write_bytes(delayed_seed)
            (root/'delayed-seed-0').write_bytes(delayed_seed[:delayed_window])
            (root/'delayed-seed-1').write_bytes(delayed_seed[delayed_window:])
            (root/'delayed-old').write_bytes(delayed_old)
            (root/'delayed-old-failover').write_bytes(delayed_old_failover)
            (root/'delayed-new').write_bytes(delayed_new)
            sdk('write', 'delayed-window.bin', payload_file=root/'delayed-seed')
            sdk('read', 'delayed-window.bin', payload_file=root/'delayed-seed')
            admin_writer, admin_barrier, admin_plan = paused_writer(
                'admin-delayed-writer', 'delayed-window.bin', delayed_old, delayed_window, 'admin-delay', 'stale')
            admin_snapshot, admin_lease = matching_lease(meta_bases[first_leader], admin_plan)
            report['delayed_writer_fence_before'] = admin_snapshot['fence']
            report['delayed_writer_revoked_lease'] = {'id': admin_lease['id'], 'epoch': admin_lease['epoch'], 'fence': admin_lease['fence']}
            revoked = admin('revoke', meta_bases[first_leader], {
                'id': admin_lease['id'], 'epoch': admin_lease['epoch'], 'fence': admin_lease['fence'],
                'reason': 'weighted delayed writer admission regression'})
            assert revoked['revoked'] == 1 and revoked['fence'] == admin_lease['fence'], revoked
            admin_result = resume_writer(admin_writer, admin_barrier)
            assert admin_result['outcome'] == 'stale' and 'writer lease' in admin_result.get('error', '').lower(), admin_result
            sdk('read', 'delayed-window.bin', payload_file=root/'delayed-seed')
            report['delayed_admin_revoke'] = {'result': admin_result, 'revoked': revoked}
            report['checks'].append('a SIGSTOP-paused independent writer keeps a durable lease; an authenticated admin exact revoke makes its resumed direct.commit fail stale, while its speculative immutable PUT/publish may complete without changing the old mapping')
            step('pause a second writer across a real Meta majority partition and inspect the new leader fence generation')
            sdk('write', 'failover-window.bin', payload_file=root/'delayed-seed')
            sdk('read', 'failover-window.bin', payload_file=root/'delayed-seed')
            failover_writer, failover_barrier, failover_plan = paused_writer(
                'failover-delayed-writer', 'failover-window.bin', delayed_old_failover, delayed_window, 'failover-delay', 'error')
            failover_snapshot, failover_lease = matching_lease(meta_bases[first_leader], failover_plan)
            report['paused_failover_lease'] = {'id': failover_lease['id'], 'epoch': failover_lease['epoch'], 'fence': failover_lease['fence']}
            step('partition the active Meta from both other voters without stopping any service')
            wait(lambda: all(links[first_leader, dst].connected() for dst in range(3) if dst != first_leader),
                 'active leader established both fault-controlled TCP links')
            for (src, dst), link in links.items():
                link.block(first_leader in (src, dst))
            minority = meta_bases[first_leader]
            sdk('read', 'before-failover', minority, must_fail=True)
            sdk('write', 'isolated-write', minority, must_fail=True)
            partition_leader = leader(exclude=(first_leader,))
            report['partition_isolated'], report['partition_leader'] = first_leader+1, partition_leader+1
            wait_data(partition_leader)
            def paused_lease_fenced():
                value = admin('list', meta_bases[partition_leader])
                live = {record['id'] for record in (value.get('leases') or [])}
                if failover_lease['id'] in live or value['fence'] <= failover_snapshot['fence']:
                    return None
                return value
            fenced = wait(paused_lease_fenced, 'new Meta leader durably fences the paused writer generation')
            report['paused_failover_fenced'] = {'fence': fenced['fence'], 'leases': fenced['leases']}
            sdk('write-range', 'failover-window.bin', payload_file=root/'delayed-new', offset=0)
            sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-new', offset=0)
            sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-seed-1', offset=delayed_window)
            failover_result = resume_writer(failover_writer, failover_barrier)
            assert failover_result['outcome'] != 'success', failover_result
            sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-new', offset=0)
            sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-seed-1', offset=delayed_window)
            report['paused_failover_result'] = failover_result
            report['checks'].append('the paused old writer did not establish its window after the isolated old leader and new leader FenceAll; the new writer window remains visible and the old window remains unchanged, without attributing the old writer failure solely to token validation')
            sdk('write', 'after-partition')
            sdk('read', 'after-partition')
            sdk('absent', 'isolated-write')
            assert all(item['process'].poll() is None for item in meta_nodes)
            report['checks'].append('live old leader loses both Raft directions and rejects read/write; surviving majority chooses a different leader and commits')
            step('cut all remaining Raft links and require the entire group to reject reads and writes')
            for link in links.values():
                link.block(True)
            sdk('read', 'before-failover', meta_bases[partition_leader], must_fail=True)
            sdk('write', 'no-quorum-write', meta_bases[partition_leader], must_fail=True)
            for link in links.values():
                link.block(False)
            def converged():
                values = statuses()
                active = [v for v in values.values() if v.get('active') and v.get('role') == 'leader']
                if len(active) > 1 and len({v.get('term') for v in active}) != len(active):
                    raise RuntimeError('multiple leaders reporting the same term')
                return len(values) == 3 and len(active) == 1 and len({v.get('term') for v in values.values()}) == 1
            wait(converged, 'old reports converge after reconnecting live voters')
            first_leader = leader()
            wait_data(first_leader)
            sdk('read', 'before-failover')
            sdk('read', 'after-partition')
            sdk('absent', 'no-quorum-write')
            sdk('absent', 'isolated-write')
            report['checks'].append('with no connected majority no read or write is confirmed; healing preserves the two confirmed files and both rejected names remain absent')
        else:
            report['checks'].append('three physical Meta members replicate over HMAC WebSockets addressed only by public owner gateway routes; RF3 remote Data bytes stream through gateways and match')
        step('kill owned active Meta and wait for automatic quorum failover')
        stop(meta_nodes[first_leader], signal.SIGKILL)
        next_leader = leader(exclude=(first_leader,))
        report['failover_leader'] = next_leader+1
        if args.local_only:
            wait_data(next_leader)
        sdk('read', 'before-failover')
        sdk('write', 'after-failover')
        sdk('read', 'after-failover')
        report['checks'].append('SIGKILL of the active Meta elects a new quorum leader without external fencing commands; fresh authenticated sessions read confirmed data and commit new RF3 data')
        meta_nodes[first_leader] = start_meta(first_leader)
        wait(lambda: len(statuses()) == 3 and all(v.get('ready') for v in statuses().values()), 'old Meta native prefix catches up')
        step('remove stopped Meta runtime from service and rebuild from surviving quorum')
        stop(meta_nodes[2], signal.SIGKILL)
        code = r'''import json,shutil,sys
from pathlib import Path
root=Path(sys.argv[1]);target=root/'meta-3'
assert root.name.startswith('cpfs-weighted-crosshost-') and (root/'credentials/meta-3.json').is_file()
assert target.parent==root
cfg=json.loads((root/'credentials/meta-3.json').read_text())
bootstrap=cfg['consensus'].get('bootstrap_file')
assert not bootstrap or not (root/'credentials'/bootstrap).exists(), 'initial hard state was not consumed'
shutil.rmtree(target)'''
        if args.local_only:
            bootstrap = json.loads((credentials/'meta-3.json').read_text())['consensus'].get('bootstrap_file')
            assert not bootstrap or not (credentials/bootstrap).exists(), 'initial hard state was not consumed'
            (root/'meta-3').rename(root/'retired-meta-3-runtime')
        else:
            ssh(['python3', '-c', code, remote_root], capture_output=True)
        meta_nodes[2] = start_meta(2)
        wait(lambda: (value := statuses().get(2)) and value.get('ready') and value.get('committed', 0) > 0, 'empty remote Meta reconstructs all native domains and voting hard state')
        leader()
        sdk('read', 'before-failover')
        sdk('read', 'after-failover')
        report['checks'].append('Meta starts without its owned native DB/WAL/Raft state after bootstrap consumption, obtains quorum-certified recovery and replays all committed namespace/placement domains')
        step('remove stopped Meta authority from service while preserving both native databases')
        stop(meta_nodes[2], signal.SIGKILL)
        code = r'''import hashlib,json,shutil,sys
from pathlib import Path
root=Path(sys.argv[1]);base=root/'meta-3';target=base/'authority'
assert root.name.startswith('cpfs-weighted-crosshost-') and (root/'credentials/meta-3.json').is_file()
assert base.parent==root and target.is_dir() and not target.is_symlink()
native=[base/'namespace.db',base/'placement.db']
assert all(path.is_file() and not path.is_symlink() for path in native)
before={path.name:hashlib.blake2b(path.read_bytes()).hexdigest() for path in native}
shutil.rmtree(target)
after={path.name:hashlib.blake2b(path.read_bytes()).hexdigest() for path in native}
assert before==after, 'native databases changed during authority-only deletion'
print(json.dumps(before))'''
        if args.local_only:
            native = [root/'meta-3'/name for name in ('namespace.db', 'placement.db')]
            hashes = lambda: {p.name: hashlib.blake2b(p.read_bytes()).hexdigest() for p in native}
            before = hashes()
            (root/'meta-3/authority').rename(root/'retired-meta-3-authority')
            assert hashes() == before
            report['partial_loss_preserved_native_blake2b'] = before
        else:
            report['partial_loss_preserved_native_blake2b'] = json.loads(ssh(['python3', '-c', code, remote_root], capture_output=True).stdout)
        meta_nodes[2] = start_meta(2)
        wait(lambda: (value := statuses().get(2)) and value.get('ready') and value.get('committed', 0) > 0,
             'authority-only loss obtains quorum history before validating retained native watermarks')
        leader()
        sdk('read', 'before-failover')
        sdk('read', 'after-failover')
        report['checks'].append('remote authority-only disk loss preserves both native databases and markers, restores certified consensus history, validates retained watermarks after recovery and serves both confirmed files')
        step('kill local Data, add the owned spare and wait for background RF3 repair')
        stop(data_nodes[0], signal.SIGKILL)
        data_nodes.append(start_data(3))
        time.sleep(4)
        sdk('read', 'after-failover')
        # Stop a current local replica only after all three native states agree;
        # inspect its durable placement read-only without racing a live writer.
        def fully_applied():
            values = statuses()
            if len(values) != 3:
                return False
            committed = {value.get('committed') for value in values.values()}
            return len(committed) == 1 and all(value.get('ready') and value.get('applied') == value.get('committed') for value in values.values())
        wait(fully_applied, 'three Meta native domains apply repaired placement')
        inspect_index = 0 if leader() != 0 else 1
        stop(meta_nodes[inspect_index])
        result = subprocess.run([str(root/'probe'), 'placements', str(root/('meta-'+str(inspect_index+1))/'placement.db')], capture_output=True, text=True, timeout=30)
        if result.returncode:
            raise RuntimeError('read-only placement probe failed: '+result.stderr)
        records = json.loads(result.stdout)
        assert records, 'empty placement index'
        for record in records:
            ids = [replica['node_id'] for replica in record['replicas']]
            assert len(ids) == len(set(ids)) == 3 and 'data-1' not in ids and 'data-4' in ids, 'RF3 background repair did not replace the dead node: '+repr(ids)
        report['placement_records'] = len(records)
        report['checks'].append('a failed Data is replaced by the healthy spare through background durable-copy/CAS repair; stopped applied Meta index has three distinct replicas per object and excludes the dead node')
        sdk('read', 'before-failover')
        sdk('read', 'after-failover')
        sdk('read', 'delayed-window.bin', payload_file=root/'delayed-seed')
        sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-new', offset=0)
        sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-seed-1', offset=delayed_window)
        report['checks'].append('after Meta SIGKILL/reopen, authority-only loss and RF3 repair, the revoked writer window is still absent while the fenced-generation writer window remains committed')
        report['final_status'] = statuses()
        report['remote_services'] = discover(remote_gw)['services']
        report['success'] = True
        step('all consensus, recovery and complete gateway stream checks passed')
    except BaseException as error:
        report['error'] = repr(error)
        step('failed: '+repr(error))
        raise
    finally:
        cleanup = []
        for item in reversed(processes):
            try:
                stop(item)
            except BaseException as error:
                cleanup.append(item['name']+': '+repr(error))
        for link in links.values():
            try:
                link.close()
            except BaseException as error:
                cleanup.append('Raft relay '+str(link.port)+': '+repr(error))
        for logfile in logs:
            logfile.close()
        if cleanup:
            report['success'] = False
            report['cleanup_errors'] = cleanup
        report['finished_utc'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        target = Path(args.report) if args.report else root/'report.json'
        target.write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n')
        print('report:', target, 'owned logs:', root, flush=True)
        if cleanup:
            raise RuntimeError('owned cleanup failed: '+repr(cleanup))


if __name__ == '__main__':
    main()
