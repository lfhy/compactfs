#!/usr/bin/env python3
"""Real two-host weighted Meta consensus and gateway-only stream regression.

Creates owned local /data1 and remote /root directories. SSH only deploys and
controls owned processes; RPC replication and bulk bytes use the gateway NICs.
No existing process, mount, network rule or storage directory is modified.
"""
import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import random
import secrets
import selectors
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

PROC_IDENTITY = r'''import json,os,re,socket,sys
from pathlib import Path
source,expected=sys.argv[1],sys.argv[2]
pid=int(Path(source[6:]).read_text()) if source.startswith("@file:") else int(source)
base=Path("/proc")/str(pid)
cmd=(base/"cmdline").read_bytes().split(b"\0")
assert cmd and cmd[0].decode()==expected, "foreign executable: "+repr(cmd[:1])
stat=(base/"stat").read_text()
end=stat.rfind(")")
assert end>0
fields=stat[end+2:].split()
assert len(fields)>19
starttime=int(fields[19]);pgrp=int(fields[2])
status={}
for line in (base/"status").read_text().splitlines():
 if ":" in line:
  key,value=line.split(":",1);status[key]=value.strip()
exe=os.readlink(base/"exe")
assert exe==expected, "foreign executable link: "+repr(exe)
print(json.dumps({"pid":pid,"starttime":starttime,"pgid":pgrp,"uid":status.get("Uid","").split()[0] if status.get("Uid") else None,"exe":exe,"hostname":socket.gethostname(),"boot_id":Path("/proc/sys/kernel/random/boot_id").read_text().strip(),"ownership_verified":True}))'''

REMOTE_WAIT_FILE = r'''import sys,time
from pathlib import Path
path=Path(sys.argv[1]);deadline=time.monotonic()+float(sys.argv[2])
while time.monotonic()<deadline:
 if path.exists():sys.exit(0)
 time.sleep(.05)
raise SystemExit("timeout waiting for owned file "+str(path))'''

REMOTE_PROC_ALIVE = r'''import json,sys
from pathlib import Path
source,expected,starttime=sys.argv[1],sys.argv[2],int(sys.argv[3])
try:pid=int(Path(source[6:]).read_text()) if source.startswith("@file:") else int(source)
except FileNotFoundError:print("false");raise SystemExit(0)
base=Path("/proc")/str(pid)
try:
 cmd=(base/"cmdline").read_bytes().split(b"\0")
 stat=(base/"stat").read_text();fields=stat[stat.rfind(")")+2:].split()
 current=int(fields[19])
except (FileNotFoundError,ProcessLookupError,IndexError):print("false");raise SystemExit(0)
print("true" if cmd and cmd[0].decode()==expected and current==starttime else "false")'''

REMOTE_SIGNAL_PROCESS = r'''import os,sys
from pathlib import Path
pid=int(Path(sys.argv[1][6:]).read_text()) if sys.argv[1].startswith('@file:') else int(sys.argv[1])
try:
 cmd=Path('/proc/'+str(pid)+'/cmdline').read_bytes().split(b'\0')
except (FileNotFoundError,ProcessLookupError):sys.exit(0)
assert cmd[0].decode()==sys.argv[2], 'foreign PID'
if len(sys.argv)>4 and int(sys.argv[4])>=0:
 try:stat=Path('/proc/'+str(pid)+'/stat').read_text()
 except (FileNotFoundError,ProcessLookupError):sys.exit(0)
 assert int(stat[stat.rfind(')')+2:].split()[19])==int(sys.argv[4]), 'PID reused'
try:os.kill(pid,int(sys.argv[3]))
except ProcessLookupError:pass'''


def sha256_path(path):
    digest = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def parse_proc_stat(value):
    """Return the ownership-relevant fields from /proc/<pid>/stat."""
    end = value.rfind(')')
    if end < 1:
        raise ValueError('invalid proc stat')
    pid = int(value[:value.find('(')].strip())
    fields = value[end + 2:].split()
    if len(fields) <= 19:
        raise ValueError('short proc stat')
    return {'pid': pid, 'pgid': int(fields[2]), 'starttime': int(fields[19])}


def append_record(worker, record, size):
    if not 0 <= worker <= 25 or size < 64:
        raise ValueError('invalid append worker or size')
    body = bytearray([ord('A') + worker]) * size
    marker = f'[{worker}:{record}]'.encode()
    if len(marker) > size:
        raise ValueError('append marker exceeds record')
    body[:len(marker)] = marker
    return bytes(body)


def compose_append(receipts, workers, records, size):
    total = workers * records * size
    image = bytearray(total)
    covered = bytearray(total)
    seen = set()
    for receipt in receipts:
        key = (int(receipt['worker']), int(receipt['record']))
        if key in seen or not (0 <= key[0] < workers and 0 <= key[1] < records):
            raise ValueError(f'duplicate or invalid append identity: {key}')
        seen.add(key)
        offset, count = int(receipt['offset']), int(receipt['bytes'])
        if offset < 0 or count != size or offset + size > total:
            raise ValueError(f'invalid append receipt range: {receipt}')
        if any(covered[offset:offset + size]):
            raise ValueError(f'overlapping append range: {receipt}')
        image[offset:offset + size] = append_record(key[0], key[1], size)
        covered[offset:offset + size] = b'\1' * size
    if len(seen) != workers * records or not all(covered):
        raise ValueError('append receipts do not cover the complete file')
    return bytes(image)


def cap1m_conflicts(process_table, self_pid):
    conflicts = []
    for line in process_table.splitlines():
        line = line.strip()
        if not line:
            continue
        raw_pid, _, command = line.partition(' ')
        try:
            pid = int(raw_pid)
        except ValueError:
            continue
        if pid == self_pid:
            continue
        args = command.split()
        if any('benchmark-multiwriter.py' in arg for arg in args):
            if 'cap1m' in args or any(arg in ('--profile=cap1m', '--profile cap1m') for arg in args):
                conflicts.append({'pid': pid, 'command': command})
    return conflicts


def build_info_fields(value):
    fields = {}
    for line in value.splitlines():
        parts = line.strip().split('\t')
        if len(parts) >= 2 and parts[0] == 'build' and '=' in parts[1]:
            key, field_value = parts[1].split('=', 1)
            fields[key] = field_value
    return fields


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
  case "read-full":
   entry,e:=c.Lookup(ctx,1,os.Args[4]);if e!=nil{fail(e)}
   if entry.Size<0||entry.Size>32<<20{err=fmt.Errorf("unexpected complete file size: %d",entry.Size)} else {
    f,e:=c.OpenData(ctx,entry.Inode);if e!=nil{fail(e)}
    got:=make([]byte,int(entry.Size));read:=0
    for read<len(got)&&err==nil{
     var m int;m,err=f.ReadAt(ctx,got[read:],int64(read));read+=m
     if err==io.EOF{err=nil;break};if err==nil&&m==0{err=fmt.Errorf("read-full made no progress at %d",read)}
    }
    n=read
    if err==nil&&(read!=len(got)||!bytes.Equal(got,payload)){err=fmt.Errorf("complete read-back differs: got=%d expected=%d",read,len(payload))}
    if closeErr:=f.Close(ctx);err==nil{err=closeErr}
   }
  case "truncate":
   entry,e:=c.Lookup(ctx,1,os.Args[4]);if e!=nil{fail(e)}
   f,e:=c.OpenData(ctx,entry.Inode);if e!=nil{fail(e)}
   err=f.Truncate(ctx,offset)
   if closeErr:=f.Close(ctx);err==nil{err=closeErr}
  case "rename-self":
   err=c.RenameEntry(ctx,1,os.Args[4],1,os.Args[4]+".renamed")
  case "unlink":
   err=c.Unlink(ctx,1,os.Args[4],meta.UnlinkNonDirectory)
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
                    selector = selectors.DefaultSelector()
                    try:
                        selector.register(incoming, selectors.EVENT_READ)
                        selector.register(outgoing, selectors.EVENT_READ)
                        while True:
                            for key, _ in selector.select():
                                src = key.fileobj
                                data = src.recv(65536)
                                if not data:
                                    return
                                (outgoing if src is incoming else incoming).sendall(data)
                    finally:
                        selector.close()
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


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='bin/compactfs')
    parser.add_argument('--work-root', default='/data1')
    parser.add_argument('--remote-host', default='root@192.168.41.100')
    parser.add_argument('--local-address', help='local Gateway listen address; default loopback in --local-only')
    parser.add_argument('--local-only', action='store_true', help='run every service locally and partition its directed Raft connections over TCP')
    parser.add_argument('--crosshost-multiwriter', action='store_true',
                        help='add the two-host, two-SDK-writer lease/append/fencing acceptance phase')
    parser.add_argument('--yes', action='store_true',
                        help='confirm the explicit two-host run and active-benchmark preflight')
    parser.add_argument('--mib', type=int, default=4)
    parser.add_argument('--report')
    args = parser.parse_args(argv)
    args.local_address = args.local_address or ('127.0.0.1' if args.local_only else '192.168.68.254')
    try:
        loopback_address = ipaddress.ip_address(args.local_address).is_loopback
    except ValueError:
        loopback_address = args.local_address == 'localhost'
    if args.mib < 1 or args.mib > 32 or (not args.local_only and loopback_address):
        parser.error('use 1..32 MiB and a routable local NIC address for two-host mode')
    if args.local_only and args.local_address != '127.0.0.1':
        parser.error('--local-only uses loopback')
    if args.crosshost_multiwriter and args.local_only:
        parser.error('--crosshost-multiwriter requires the two-host topology')
    if args.crosshost_multiwriter and not args.yes:
        parser.error('--crosshost-multiwriter requires --yes after checking active benchmark and peer-host ownership')
    if args.crosshost_multiwriter and not args.report:
        parser.error('--crosshost-multiwriter requires a new --report path for durable evidence')
    return args


def main():
    args = parse_args()
    repo = Path(__file__).resolve().parent.parent
    source_revision = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', 'HEAD'],
        check=True, capture_output=True, text=True, timeout=10).stdout.strip()
    source_status = subprocess.run(
        ['git', '-C', str(repo), 'status', '--porcelain=v1', '--untracked-files=all'],
        check=True, capture_output=True, text=True, timeout=10).stdout.splitlines()
    active_benchmarks = cap1m_conflicts(
        subprocess.run(['ps', '-eo', 'pid=,args='], check=True, capture_output=True, text=True, timeout=10).stdout,
        os.getpid())
    if args.crosshost_multiwriter:
        if source_status:
            raise SystemExit('--crosshost-multiwriter evidence requires a clean source worktree: ' + repr(source_status[:20]))
        if active_benchmarks:
            raise SystemExit('refusing two-host acceptance while cap1m is active: ' + repr(active_benchmarks))
        report_path = Path(args.report)
        if report_path.exists():
            raise SystemExit('--crosshost-multiwriter refuses to replace an existing report: ' + str(report_path))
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
        'binary_sha256': sha256_path(binary),
        'runner_blake2b': hashlib.blake2b(Path(__file__).read_bytes()).hexdigest(),
        'runner_sha256': sha256_path(Path(__file__)),
        'source': {'revision': source_revision, 'worktree_clean': not source_status,
                   'worktree_status': source_status},
        'preflight': {'active_cap1m': active_benchmarks, 'requires_clean_worktree': args.crosshost_multiwriter},
        'physical_hosts': 2, 'local_address': args.local_address,
        'topology': 'two local Meta + one remote Meta, independent single-member Raft Auth, two gateways, RF3 from two local Data + one remote Data and a local spare',
        'network': 'only gateways listen on NIC addresses; every Meta member endpoint is an owner gateway physical-service URL; Meta/Auth/Data private listeners are loopback',
        'dataset': 'seeded unique incompressible bytes generated before functional timing',
        'codec': 'raw', 'chunk_bytes': 1048576,
        'cache': 'new client session per operation; decoded read cache/read-ahead/staging disabled; host page cache retained',
        'sync_boundary': 'RF3 durable objects and majority-weight Meta namespace/placement commit; backend fsync before success',
        'performance_scope': 'functional regression timings, not a physical link throughput benchmark',
        'checks': [], 'operations': [], 'commands': [], 'status_history': [], 'owned_processes': [],
        'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'cleanup': {'status': 'not_checked', 'residual_owned_processes': []},
    }
    if args.crosshost_multiwriter:
        report['crosshost_multiwriter'] = {
            'requested': True, 'executed': False, 'status': 'not_started',
            'checks': [], 'failures': [], 'helpers': {}, 'hosts': {},
            'dataset': {'window_bytes': 1 << 20, 'append_workers': 2,
                        'append_records_per_writer': 4, 'append_record_bytes': 4096},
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

    def read_process_identity(pid_source, expected, host):
        if host == 'remote':
            result = ssh(['python3', '-c', PROC_IDENTITY, '@file:' + pid_source, expected],
                         capture_output=True, text=True, timeout=15)
        else:
            result = subprocess.run(['python3', '-c', PROC_IDENTITY, str(pid_source), expected],
                                    check=True, capture_output=True, text=True, timeout=15)
        value = json.loads(result.stdout)
        value['host'] = host
        value['expected_executable'] = expected
        return value

    def capture_process(item, expected, host):
        if not args.crosshost_multiwriter:
            return
        if host == 'remote':
            ssh(['python3', '-c', REMOTE_WAIT_FILE, item['pidfile'], '10'], timeout=15)
            value = read_process_identity(item['pidfile'], expected, host)
        else:
            value = read_process_identity(item['process'].pid, expected, host)
        value['role'] = item['name']
        item['identity'] = value
        report['owned_processes'].append(value)

    def signal_item(item, sig):
        if not item['remote']:
            # Popen owns this PID; never locate a process by executable name.
            item['process'].send_signal(sig)
            return
        identity = item.get('identity') or {}
        source = str(identity['pid']) if identity.get('pid') else '@file:' + item['pidfile']
        ssh(['python3', '-c', REMOTE_SIGNAL_PROCESS, source, item['remote_program'], int(sig),
             identity.get('starttime', -1)], capture_output=True, timeout=15)

    def residual_item(item):
        identity = item.get('identity')
        if not identity:
            return False
        if item['remote']:
            result = ssh(['python3', '-c', REMOTE_PROC_ALIVE, str(identity['pid']), item['remote_program'],
                          identity['starttime']], capture_output=True, text=True, timeout=15)
            return result.stdout.strip() == 'true'
        try:
            stat = Path(f"/proc/{identity['pid']}/stat").read_text()
            return parse_proc_stat(stat)['starttime'] == identity['starttime']
        except (FileNotFoundError, ProcessLookupError, ValueError):
            return False

    def host_identity(host):
        code = r'''import json,platform,socket,sys
from pathlib import Path
print(json.dumps({"hostname":socket.gethostname(),"node":platform.node(),"machine":platform.machine(),"system":platform.system(),"release":platform.release(),"version":platform.version(),"python":platform.python_version(),"boot_id":Path("/proc/sys/kernel/random/boot_id").read_text().strip(),"boot_time_epoch":float(Path("/proc/stat").read_text().split("btime ")[1].split()[0])}))'''
        if host == 'remote':
            result = ssh(['python3', '-c', code], capture_output=True, text=True, timeout=20)
        else:
            result = subprocess.run(['python3', '-c', code], check=True, capture_output=True, text=True, timeout=20)
        return json.loads(result.stdout)

    def remote_wait(path, seconds=90):
        ssh(['python3', '-c', REMOTE_WAIT_FILE, path, str(seconds)], timeout=seconds + 10)

    def barrier_exists(path, remote):
        if remote:
            result = ssh(['python3', '-c', 'import os,sys;print("true" if os.path.exists(sys.argv[1]) else "false")', path],
                         capture_output=True, text=True, timeout=15)
            return result.stdout.strip() == 'true'
        return Path(path).exists()

    def barrier_touch(path, remote, content=''):
        if remote:
            ssh(['python3', '-c',
                 'import sys;from pathlib import Path;Path(sys.argv[1]).write_text(sys.argv[2])', path, content],
                timeout=15)
        else:
            Path(path).write_text(content)

    def barrier_json(path, remote):
        if remote:
            result = ssh(['python3', '-c', 'import sys;print(open(sys.argv[1]).read())', path],
                         capture_output=True, text=True, timeout=15)
            return json.loads(result.stdout)
        return json.loads(Path(path).read_text())

    def barrier_mkdir(path, remote):
        if remote:
            ssh(['mkdir', '-p', path], timeout=15)
        else:
            Path(path).mkdir()

    def copy_payload_to_remote(path, remote_path):
        subprocess.run(['scp', '-q', str(path), args.remote_host + ':' + str(remote_path)],
                       check=True, timeout=60)
        digest = sha256_path(path)
        result = ssh(['python3', '-c',
                      'import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())',
                      str(remote_path)], capture_output=True, text=True, timeout=20)
        assert result.stdout.strip() == digest, f'remote payload digest differs: {remote_path}'
        return digest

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

    def start(name, argv, remote=False, program=None, remote_program=None):
        logfile = open(root / (name + '.log'), 'ab', buffering=0)
        logs.append(logfile)
        local_program = str(program or binary)
        remote_executable = str(remote_program or (remote_root + '/compactfs'))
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
            remote_argv = ['env', 'HOME=' + remote_root + '/home', 'python3', '-c', code, pidfile, remote_executable] + [str(v) for v in argv]
            recorded(['ssh-owned-supervisor', args.remote_host] + remote_argv)
            process = subprocess.Popen(['ssh', '-T', '-o', 'BatchMode=yes', args.remote_host, shlex.join(remote_argv)], stdin=subprocess.PIPE, stdout=logfile, stderr=logfile)
            item = {'process': process, 'remote': True, 'name': name, 'pidfile': pidfile,
                    'remote_program': remote_executable, 'executable': remote_executable}
        else:
            process = subprocess.Popen(recorded([local_program] + list(argv)), env=env, stdout=logfile, stderr=logfile)
            item = {'process': process, 'remote': False, 'name': name,
                    'executable': local_program}
        processes.append(item)
        capture_process(item, item['executable'], 'remote' if remote else 'local')
        return item

    def stop(item, sig=signal.SIGTERM):
        process = item['process']
        if item.get('paused') and process.poll() is None:
            signal_item(item, signal.SIGCONT)
            item['paused'] = False
        if process.poll() is not None:
            if item['remote'] and item.get('identity') and residual_item(item):
                signal_item(item, signal.SIGCONT)
                signal_item(item, signal.SIGTERM)
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline and residual_item(item):
                    time.sleep(.1)
                if residual_item(item):
                    signal_item(item, signal.SIGKILL)
                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline and residual_item(item):
                        time.sleep(.1)
                if residual_item(item):
                    raise RuntimeError('owned remote child survived supervisor exit: ' + repr(item['identity']))
            item['stopped'] = True
            return
        signal_item(item, sig)
        try:
            process.wait(timeout=25)
        except subprocess.TimeoutExpired:
            if item['remote']:
                signal_item(item, signal.SIGKILL)
                process.wait(timeout=15)
            else:
                process.kill()
                process.wait(timeout=15)
        item['stopped'] = True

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

    def sdk(operation, name, endpoint=None, must_fail=False, payload_file=None, offset=None,
            error_contains=None):
        started = time.monotonic()
        probe_env = dict(env, CPFS_TEST_NO_QUORUM='1' if must_fail else '0')
        argv = [root/'probe', operation, credentials/'client.json', endpoint or local_gw, name, payload_file or root/'payload']
        if offset is not None:
            argv.append(offset)
        result = subprocess.run(recorded(argv),
                                capture_output=True, text=True, env=probe_env, timeout=20 if must_fail else 100)
        if must_fail:
            assert result.returncode > 0, 'minority accepted ' + operation + ' on ' + name
            if error_contains is not None:
                assert error_contains.lower() in result.stderr.lower(), (operation, error_contains, result.stderr[-2000:])
            report['operations'].append({'operation': operation, 'path': name, 'expected_rejection': True,
                                         'expected_error_contains': error_contains,
                                         'stderr': result.stderr[-2000:], 'seconds': time.monotonic() - started})
            return
        if result.returncode:
            raise RuntimeError('SDK operation failed: ' + operation + ': ' + result.stderr[-3000:])
        item = json.loads(result.stdout)
        item['seconds'] = time.monotonic() - started
        report['operations'].append(item)
        return item

    def start_helper(name, helper, argv, remote=False):
        helper = Path(helper)
        return start(name, argv, remote=remote, program=root / helper.name,
                     remote_program=(remote_root + '/' + helper.name) if remote else None)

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

    def verify_open_handle_transitions():
        path = 'open-handle-window.bin'
        renamed_path = path + '.renamed'
        payload = root / 'open-handle-payload'
        payload.write_bytes((b'compactfs-open-handle\0' + bytes(range(256))) * 64)
        sdk('write', path, payload_file=payload)
        sdk('read-full', path, payload_file=payload)
        state = root / 'open-handle-state'
        state.mkdir()
        holder = start_helper('open-handle-holder', root/'open-handle', [
            '-server', local_gw, '-credentials', credentials/'client.json',
            '-path', path, '-payload', payload, '-state', state])
        ready = wait(lambda: json.loads((state/'ready.json').read_text())
                     if (state/'ready.json').exists() else None,
                     'open handle reaches its initial read', [holder], seconds=30)
        assert ready['inode'] > 0 and ready['nlink'] == 1, ready
        assert ready['size'] == len(payload.read_bytes()) and ready['matches'] is True, ready

        sdk('rename-self', path, payload_file=payload)
        sdk('absent', path, payload_file=payload)
        sdk('read-full', renamed_path, payload_file=payload)
        (state/'rename').write_text('')
        renamed = wait(lambda: json.loads((state/'after-rename.json').read_text())
                       if (state/'after-rename.json').exists() else None,
                       'held descriptor reads after rename', [holder], seconds=30)
        assert renamed['inode'] == ready['inode'] and renamed['nlink'] == 1, renamed
        assert renamed['size'] == ready['size'] and renamed['matches'] is True, renamed

        sdk('unlink', renamed_path, payload_file=payload)
        sdk('absent', renamed_path, payload_file=payload)
        (state/'unlink').write_text('')
        unlinked = wait(lambda: json.loads((state/'after-unlink.json').read_text())
                        if (state/'after-unlink.json').exists() else None,
                        'held descriptor reads after unlink', [holder], seconds=30)
        assert unlinked['inode'] == ready['inode'] and unlinked['nlink'] == 0, unlinked
        assert unlinked['size'] == ready['size'] and unlinked['matches'] is True, unlinked

        (state/'close').write_text('')
        final_path = state/'final.json'
        deadline = time.monotonic() + 30
        while not final_path.exists():
            if holder['process'].poll() is not None:
                raise RuntimeError('held descriptor exited without final state; log=' + str(root/'open-handle-holder.log'))
            if time.monotonic() >= deadline:
                raise RuntimeError('held descriptor did not publish final state')
            time.sleep(.05)
        final = json.loads(final_path.read_text())
        holder['process'].wait(timeout=10)
        assert holder['process'].returncode == 0, holder['process'].returncode
        assert final['verified'] is True and final['closed'] is True and final['inode'] == ready['inode'], final
        report['open_handle_rename_unlink'] = {
            'initial': ready, 'after_rename': renamed, 'after_unlink': unlinked, 'final': final,
            'state': str(state), 'holder_pid': holder['process'].pid}
        report['checks'].append('a separate SDK process held the inode open while another client renamed and then unlinked its path; the holder reread the exact body with the same inode, observed nlink 1 after rename and 0 after unlink, then closed cleanly')

    def launch_crosshost_delayed(name, file_name, payload, offset, barrier_name, expect, remote):
        local_payload = root / (barrier_name + '.payload')
        local_payload.write_bytes(payload)
        if remote:
            directory = remote_root + '/' + barrier_name
            payload_path = remote_root + '/' + barrier_name + '.payload'
            credentials_path = remote_root + '/credentials/client.json'
            result_path = directory + '/result.json'
            barrier_mkdir(directory, True)
            copy_payload_to_remote(local_payload, payload_path)
        else:
            directory = root / barrier_name
            payload_path = local_payload
            credentials_path = credentials / 'client.json'
            result_path = directory / 'result.json'
            barrier_mkdir(directory, False)
        item = start_helper(name, root/'delayed-writer', [
            '-server', remote_gw if remote else local_gw, '-credentials', credentials_path,
            '-route', 'proxy', '-barrier', directory, '-path', file_name,
            '-payload', payload_path, '-offset', str(offset), '-marker', 'writer-put',
            '-resume', 'writer-resume', '-result', result_path, '-expect', expect], remote=remote)
        marker = directory + '/writer-put' if remote else directory / 'writer-put'
        if remote:
            remote_wait(marker, 90)
        else:
            wait(lambda: marker.exists(), name + ' reaches the first Data PUT', [item])
        plan = barrier_json(directory + '/writer-plan.json' if remote else directory / 'writer-plan.json', remote)
        assert plan['inode'] > 0 and plan['offset'] == offset and plan['bytes'] == len(payload), plan
        signal_item(item, signal.SIGSTOP)
        item['paused'] = True
        return item, directory, plan, remote

    def release_crosshost_delayed(item, directory, remote):
        resume_path = (directory + '/writer-resume') if remote else (Path(directory) / 'writer-resume')
        barrier_touch(resume_path, remote)
        signal_item(item, signal.SIGCONT)
        item['paused'] = False

    def finish_crosshost_delayed(item, directory, remote):
        result_path = directory + '/result.json' if remote else Path(directory) / 'result.json'
        deadline = time.monotonic() + 60
        while not barrier_exists(result_path, remote):
            if item['process'].poll() is not None:
                raise RuntimeError(item['name'] + ' exited without a result; log=' + str(root/(item['name']+'.log')))
            if time.monotonic() >= deadline:
                raise RuntimeError(item['name'] + ' produced no result before timeout; log=' + str(root/(item['name']+'.log')))
            time.sleep(.2)
        result = barrier_json(result_path, remote)
        try:
            item['process'].wait(timeout=30)
        except subprocess.TimeoutExpired:
            raise RuntimeError(item['name'] + ' wrote a result but did not exit; log=' + str(root/(item['name']+'.log')))
        if item['process'].returncode:
            raise RuntimeError(item['name'] + ' rejected an expected outcome: ' + repr(result))
        return result

    def resume_crosshost_delayed(item, directory, remote):
        release_crosshost_delayed(item, directory, remote)
        return finish_crosshost_delayed(item, directory, remote)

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

    def run_crosshost_multiwriter(leader_index):
        result = report['crosshost_multiwriter']
        result['status'] = 'running'
        (root/'crosshost-window-seed').write_bytes(delayed_seed)
        sdk('write', 'crosshost-windows.bin', payload_file=root/'crosshost-window-seed')
        sdk('read-full', 'crosshost-windows.bin', payload_file=root/'crosshost-window-seed')
        step('submit two different 1 MiB windows of one inode from two hosts')
        local_writer, local_barrier, local_plan, local_remote = launch_crosshost_delayed(
            'crosshost-window-local', 'crosshost-windows.bin', delayed_old, 0,
            'crosshost-window-local-barrier', 'success', False)
        remote_writer, remote_barrier, remote_plan, remote_remote = launch_crosshost_delayed(
            'crosshost-window-remote', 'crosshost-windows.bin', delayed_new, delayed_window,
            'crosshost-window-remote-barrier', 'success', True)
        assert local_plan['inode'] == remote_plan['inode'], (local_plan, remote_plan)
        local_snapshot, local_lease = matching_lease(meta_bases[leader_index], local_plan)
        remote_snapshot, remote_lease = matching_lease(meta_bases[leader_index], remote_plan)
        assert local_snapshot['fence'] == remote_snapshot['fence'], (local_snapshot, remote_snapshot)
        release_crosshost_delayed(local_writer, local_barrier, local_remote)
        release_crosshost_delayed(remote_writer, remote_barrier, remote_remote)
        local_result = finish_crosshost_delayed(local_writer, local_barrier, local_remote)
        remote_result = finish_crosshost_delayed(remote_writer, remote_barrier, remote_remote)
        assert local_result['outcome'] == remote_result['outcome'] == 'success', (local_result, remote_result)
        expected_windows = delayed_old + delayed_new
        (root/'crosshost-window-expected').write_bytes(expected_windows)
        readback = sdk('read-full', 'crosshost-windows.bin', payload_file=root/'crosshost-window-expected')
        result['two_host_windows'] = {
            'inode': local_plan['inode'], 'local_plan': local_plan, 'remote_plan': remote_plan,
            'local_result': local_result, 'remote_result': remote_result,
            'local_lease': local_lease, 'remote_lease': remote_lease,
            'local_barrier': str(local_barrier), 'remote_barrier': str(remote_barrier),
            'fence_before': local_snapshot['fence'], 'readback': readback,
            'sha256': hashlib.sha256(expected_windows).hexdigest(),
        }
        result['checks'].append('two independent SDK processes, one on each physical host, committed different 1 MiB windows of the same inode; a full third read returned both windows')
        step('append fixed records to one inode from independent SDK processes on both hosts')
        (root/'empty-payload').write_bytes(b'')
        sdk('write', 'append.log', payload_file=root/'empty-payload')
        append_workers, append_records, append_size = 2, 4, 4096
        append_local_dir = root/'crosshost-append-local'
        append_remote_dir = remote_root + '/crosshost-append-remote'
        barrier_mkdir(append_local_dir, False)
        barrier_mkdir(append_remote_dir, True)
        local_append_item = start_helper('crosshost-append-local', root/'append-client', [
            '-server', local_gw, '-credentials', credentials/'client.json', '-route', 'proxy',
            '-adapter', 'native', '-barrier', append_local_dir, '-worker', '0',
            '-records', str(append_records), '-size', str(append_size),
            '-result', append_local_dir/'result.json'], remote=False)
        remote_append_item = start_helper('crosshost-append-remote', root/'append-client', [
            '-server', remote_gw, '-credentials', remote_root+'/credentials/client.json', '-route', 'proxy',
            '-adapter', 'native', '-barrier', append_remote_dir, '-worker', '1',
            '-records', str(append_records), '-size', str(append_size),
            '-result', append_remote_dir+'/result.json'], remote=True)
        wait(lambda: (append_local_dir/'ready-0').exists(), 'local append client is ready',
             [local_append_item])
        remote_wait(append_remote_dir + '/ready-1', 30)
        barrier_touch(append_local_dir/'start', False)
        barrier_touch(append_remote_dir + '/start', True)
        wait(lambda: local_append_item['process'].poll() is not None and remote_append_item['process'].poll() is not None,
             'both cross-host append clients exit', seconds=90)
        if local_append_item['process'].returncode or remote_append_item['process'].returncode:
            raise RuntimeError('an append client failed; inspect '+str(root/'crosshost-append-*.log'))
        local_receipts = barrier_json(append_local_dir/'result.json', False)
        remote_receipts = barrier_json(append_remote_dir+'/result.json', True)
        append_image = compose_append(local_receipts + remote_receipts, append_workers,
                                      append_records, append_size)
        (root/'crosshost-append-expected').write_bytes(append_image)
        append_readback = sdk('read-full', 'append.log', payload_file=root/'crosshost-append-expected')
        result['two_host_append'] = {
            'receipts': local_receipts + remote_receipts, 'bytes': len(append_image),
            'local_barrier': str(append_local_dir), 'remote_barrier': append_remote_dir,
            'local_result': str(append_local_dir/'result.json'),
            'remote_result': append_remote_dir+'/result.json',
            'sha256': hashlib.sha256(append_image).hexdigest(), 'readback': append_readback,
        }
        result['checks'].append(
            f'both hosts appended {append_records} records each through the atomic appender; '
            f'{len(local_receipts) + len(remote_receipts)} non-overlapping ranges cover the complete '
            f'{len(append_image)}-byte file and match a full read')
        step('exactly revoke a writer paused on the remote host and require ESTALE')
        result['dataset'].update({
            'revoke_seed_blake2b': hashlib.blake2b(delayed_revoke_seed).hexdigest(),
            'revoke_old_blake2b': hashlib.blake2b(delayed_revoke_old).hexdigest(),
        })
        (root/'crosshost-revoke-seed').write_bytes(delayed_revoke_seed)
        sdk('write', 'crosshost-revoke.bin', payload_file=root/'crosshost-revoke-seed')
        revoke_writer, revoke_barrier, revoke_plan, revoke_remote = launch_crosshost_delayed(
            'crosshost-revoke-writer', 'crosshost-revoke.bin', delayed_revoke_old, 0,
            'crosshost-revoke-barrier', 'stale', True)
        revoke_snapshot, revoke_lease = matching_lease(meta_bases[leader_index], revoke_plan)
        revoked = admin('revoke', meta_bases[leader_index], {
            'id': revoke_lease['id'], 'epoch': revoke_lease['epoch'], 'fence': revoke_lease['fence'],
            'reason': 'cross-host multiwriter exact revoke acceptance'})
        assert revoked['revoked'] == 1 and revoked['fence'] == revoke_lease['fence'], revoked
        revoke_result = resume_crosshost_delayed(revoke_writer, revoke_barrier, revoke_remote)
        assert revoke_result['outcome'] == 'stale' and 'writer lease' in revoke_result.get('error', '').lower(), revoke_result
        revoke_readback = sdk('read-full', 'crosshost-revoke.bin', payload_file=root/'crosshost-revoke-seed')
        result['exact_revoke'] = {'lease': revoke_lease, 'fence_before': revoke_snapshot['fence'],
                                  'revoked': revoked, 'result': revoke_result, 'readback': revoke_readback,
                                  'barrier': str(revoke_barrier), 'remote_writer': revoke_remote}
        result['checks'].append('a remote-host SDK writer paused before its first real Data PUT held one durable lease; exact id/epoch/fence revoke made its resumed commit ESTALE and preserved the old body')
        step('SIGKILL the active Meta, require the new leader FenceAll, and resume the old writer')
        result['dataset'].update({
            'fence_seed_blake2b': hashlib.blake2b(delayed_fence_seed).hexdigest(),
            'fence_old_blake2b': hashlib.blake2b(delayed_fence_old).hexdigest(),
        })
        (root/'crosshost-fence-seed').write_bytes(delayed_fence_seed)
        sdk('write', 'crosshost-fence.bin', payload_file=root/'crosshost-fence-seed')
        fence_writer, fence_barrier, fence_plan, fence_remote = launch_crosshost_delayed(
            'crosshost-fence-writer', 'crosshost-fence.bin', delayed_fence_old, 0,
            'crosshost-fence-barrier', 'error', False)
        fence_snapshot, fence_lease = matching_lease(meta_bases[leader_index], fence_plan)
        stop(meta_nodes[leader_index], signal.SIGKILL)
        replacement = leader(exclude=(leader_index,))
        def fenced():
            value = admin('list', meta_bases[replacement])
            live = {record['id'] for record in (value.get('leases') or [])}
            if fence_lease['id'] in live or value['fence'] <= fence_snapshot['fence']:
                return None
            return value
        fenced_state = wait(fenced, 'replacement leader durably fences the paused cross-host writer')
        sdk('read-full', 'crosshost-fence.bin', payload_file=root/'crosshost-fence-seed')
        fence_result = resume_crosshost_delayed(fence_writer, fence_barrier, fence_remote)
        assert fence_result['outcome'] != 'success', fence_result
        fence_readback = sdk('read-full', 'crosshost-fence.bin', payload_file=root/'crosshost-fence-seed')
        sdk('write', 'crosshost-after-fence.bin', payload_file=root/'crosshost-window-seed')
        sdk('read-full', 'crosshost-after-fence.bin', payload_file=root/'crosshost-window-seed')
        result['leader_fence'] = {
            'killed_leader': leader_index+1, 'replacement_leader': replacement+1,
            'paused_lease': fence_lease, 'fence_before': fence_snapshot['fence'],
            'fenced_state': fenced_state, 'old_writer': fence_result,
            'old_window_readback': fence_readback, 'barrier': str(fence_barrier),
            'remote_writer': fence_remote,
        }
        result['checks'].append('SIGKILL of the active Meta elected a replacement whose durable FenceAll removed the paused generation; the resumed old writer could not publish and a fresh writer read/write succeeded')
        result['status'] = 'passed'
        result['executed'] = True
        return replacement

    try:
        report['go_build_info'] = subprocess.run(['go', 'version', '-m', str(binary)], capture_output=True, text=True, check=True, timeout=20).stdout
        product_build = build_info_fields(report['go_build_info'])
        report['product_build'] = product_build
        if args.crosshost_multiwriter:
            if product_build.get('vcs.revision') != source_revision:
                raise RuntimeError('product binary revision does not match the clean source: ' +
                                   repr(product_build.get('vcs.revision')) + ' != ' + source_revision)
            if product_build.get('vcs.modified') != 'false':
                raise RuntimeError('product binary was built from a modified worktree: ' +
                                   repr(product_build.get('vcs.modified')))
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
            remote_sha256 = ssh(['python3', '-c', 'import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())', remote_root+'/compactfs'], capture_output=True, text=True).stdout.strip()
            assert remote_sha256 == report['binary_sha256'], 'remote binary SHA-256 differs'
            report['remote_binary_sha256'] = remote_sha256
        report['hosts'] = {'local': host_identity('local')}
        if not args.local_only:
            report['hosts']['remote'] = host_identity('remote')
            remote_processes = ssh(['ps', '-eo', 'pid=,args='], capture_output=True, text=True).stdout
            remote_benchmarks = cap1m_conflicts(remote_processes, -1)
            report['preflight']['remote_active_cap1m'] = remote_benchmarks
            if args.crosshost_multiwriter:
                if remote_benchmarks:
                    raise RuntimeError('refusing two-host acceptance while remote cap1m is active: ' +
                                       repr(remote_benchmarks))
                if report['hosts']['local']['boot_id'] == report['hosts']['remote']['boot_id']:
                    raise RuntimeError('local and remote endpoints resolve to the same boot ID')
        if args.crosshost_multiwriter:
            report['crosshost_multiwriter']['hosts'] = report['hosts']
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
        helper_names = ['delayed-writer', 'renewed-writer', 'writerlease-admin', 'open-handle']
        if args.crosshost_multiwriter:
            helper_names.append('append-client')
        report['helper_binaries'] = {}
        for name in helper_names:
            subprocess.run(['go', 'build', '-trimpath', '-o', str(root/name), str(Path(__file__).resolve().parent/('verify-'+name+'.go'))],
                           cwd=Path(__file__).resolve().parent.parent,
                           env=dict(os.environ, CGO_ENABLED='0', GOWORK='off'), check=True, timeout=120)
            report['helper_binaries'][name] = {'path': str(root/name), 'sha256': sha256_path(root/name)}
        if args.crosshost_multiwriter:
            assert remote_root
            for name in ('delayed-writer', 'append-client'):
                local_helper, remote_helper = root/name, remote_root+'/'+name
                subprocess.run(['scp', '-q', str(local_helper), args.remote_host+':'+remote_helper], check=True, timeout=90)
                ssh(['chmod', '700', remote_helper])
                remote_digest = ssh(['python3', '-c', 'import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())', remote_helper], capture_output=True, text=True).stdout.strip()
                assert remote_digest == report['helper_binaries'][name]['sha256'], 'remote helper SHA-256 differs: '+name
                report['helper_binaries'][name]['remote_path'] = remote_helper
                report['helper_binaries'][name]['remote_sha256'] = remote_digest
            client_credential = remote_root+'/credentials/client.json'
            subprocess.run(['scp', '-q', str(credentials/'client.json'), args.remote_host+':'+client_credential], check=True, timeout=30)
            ssh(['chmod', '600', client_credential])
            credential_sha256 = sha256_path(credentials/'client.json')
            remote_credential_sha256 = ssh([
                'python3', '-c',
                'import hashlib,sys;print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())',
                client_credential], capture_output=True, text=True).stdout.strip()
            assert remote_credential_sha256 == credential_sha256, 'remote client credentials differ'
            report['crosshost_multiwriter']['helpers'] = report['helper_binaries']
            report['crosshost_multiwriter']['client_credential_sha256'] = credential_sha256
        payload = random.Random(20261109).randbytes(args.mib*1048576)
        (root/'payload').write_bytes(payload)
        report['dataset_blake2b'] = hashlib.blake2b(payload).hexdigest()
        delayed_window = 1 << 20
        delayed_seed = bytes([0x11]) * delayed_window + bytes([0x22]) * delayed_window
        delayed_old = bytes([0xA1]) * delayed_window
        delayed_old_failover = bytes([0xA3]) * delayed_window
        delayed_new = bytes([0xB2]) * delayed_window
        # Lease/revoke and leader-fence phases must reach a real Data PUT.
        # Reusing a payload already published by the window phase makes the
        # dedup fast path finish before the runner can observe and pause it.
        delayed_revoke_seed = secrets.token_bytes(delayed_window)
        delayed_revoke_old = secrets.token_bytes(delayed_window)
        delayed_fence_seed = secrets.token_bytes(delayed_window)
        delayed_fence_old = secrets.token_bytes(delayed_window)
        truncate_window_bytes = secrets.token_bytes(delayed_window)
        renewed_window = 1 << 20
        renewed_old = bytes([0xC3]) * renewed_window
        renewed_new = random.Random(20261122).randbytes(renewed_window)
        renewed_stale_new = random.Random(20261123).randbytes(renewed_window)
        report['renewed_writer_window'] = renewed_window
        report['renewed_writer_old_blake2b'] = hashlib.blake2b(renewed_old).hexdigest()
        report['renewed_writer_new_blake2b'] = hashlib.blake2b(renewed_new).hexdigest()
        report['renewed_stale_commit_new_blake2b'] = hashlib.blake2b(renewed_stale_new).hexdigest()
        report['delayed_writer_window'] = delayed_window
        report['delayed_writer_seed_blake2b'] = hashlib.blake2b(delayed_seed).hexdigest()
        report['delayed_writer_old_blake2b'] = hashlib.blake2b(delayed_old).hexdigest()
        report['delayed_writer_failover_old_blake2b'] = hashlib.blake2b(delayed_old_failover).hexdigest()
        report['delayed_writer_new_blake2b'] = hashlib.blake2b(delayed_new).hexdigest()
        report['truncate_window_blake2b'] = hashlib.blake2b(truncate_window_bytes).hexdigest()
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
            step('hold a renewed immutable commit after publication, revoke its exact lease, and require the delayed commit to fail stale')
            (root/'renewed-stale-old').write_bytes(renewed_new)
            (root/'renewed-stale-new').write_bytes(renewed_stale_new)
            sdk('write', 'renewed-stale-window.bin', payload_file=root/'renewed-stale-old')
            sdk('read', 'renewed-stale-window.bin', payload_file=root/'renewed-stale-old')
            stale_directory = root/'renewed-stale-upload'
            stale_directory.mkdir()
            stale_item = start_helper('renewed-stale-writer', root/'renewed-writer', [
                '-server', local_gw, '-credentials', credentials/'client.json', '-route', 'proxy',
                '-barrier', stale_directory, '-path', 'renewed-stale-window.bin',
                '-payload', root/'renewed-stale-new', '-result', stale_directory/'result.json',
                '-expect-commit', 'stale'])
            wait(lambda: (stale_directory/'prepared.json').exists(),
                 'stale-commit writer prepares a unique immutable object', [stale_item])
            stale_prepared = json.loads((stale_directory/'prepared.json').read_text())
            stale_initial_snapshot, stale_initial_lease = matching_lease(meta_bases[first_leader], stale_prepared)
            assert stale_initial_lease['id'] == stale_prepared['lease_id'], stale_initial_lease
            (stale_directory/'continue-prepared').write_text('')
            wait(lambda: (stale_directory/'renewed.json').exists(),
                 'stale-commit writer renews its durable lease before RF3 PUT', [stale_item])
            stale_renewed = json.loads((stale_directory/'renewed.json').read_text())
            assert stale_renewed['lease_id'] == stale_prepared['lease_id'] and stale_renewed['lease_fence'] == stale_prepared['lease_fence'], stale_renewed
            assert stale_renewed['lease_epoch'] > stale_prepared['lease_epoch'], stale_renewed
            (stale_directory/'continue-put').write_text('')
            wait(lambda: (stale_directory/'published.json').exists(),
                 'stale-commit writer publishes all three immutable replicas without changing the mapping', [stale_item])
            stale_published = json.loads((stale_directory/'published.json').read_text())
            assert len(stale_published['receipts']) == 3, stale_published
            assert len({receipt['node_id'] for receipt in stale_published['receipts']}) == 3, stale_published
            sdk('read', 'renewed-stale-window.bin', payload_file=root/'renewed-stale-old')
            stale_snapshot, stale_lease = matching_lease(meta_bases[first_leader], stale_published)
            stale_revoked = admin('revoke', meta_bases[first_leader], {
                'id': stale_lease['id'], 'epoch': stale_lease['epoch'], 'fence': stale_lease['fence'],
                'reason': 'published object delayed commit fencing regression'})
            assert stale_revoked['revoked'] == 1 and stale_revoked['fence'] == stale_lease['fence'], stale_revoked
            (stale_directory/'continue-commit').write_text('')
            def stale_complete():
                if (stale_directory/'result.json').exists():
                    return True
                if stale_item['process'].poll() is not None:
                    raise RuntimeError('stale-commit writer exited without a result; log=' + str(root/'renewed-stale-writer.log'))
                return False
            wait(stale_complete, 'revoked writer sends its delayed direct.commit and records ESTALE', seconds=90)
            stale_item['process'].wait(timeout=15)
            if stale_item['process'].returncode:
                raise RuntimeError('stale-commit writer failed; log=' + str(root/'renewed-stale-writer.log'))
            stale_result = json.loads((stale_directory/'result.json').read_text())
            assert stale_result['success'] and stale_result['commit_outcome'] == 'stale', stale_result
            assert 'writer lease' in stale_result.get('commit_error', '').lower(), stale_result
            assert not stale_result['readback_verified'], stale_result
            sdk('read', 'renewed-stale-window.bin', payload_file=root/'renewed-stale-old')
            report['renewed_stale_commit'] = {
                'prepared': stale_prepared, 'renewed': stale_renewed, 'published': stale_published,
                'initial_lease': stale_initial_lease, 'commit_lease': stale_lease,
                'initial_fence': stale_initial_snapshot['fence'], 'commit_fence': stale_snapshot['fence'],
                'revoked': stale_revoked, 'result': stale_result}
            report['checks'].append('a writer published a new three-replica immutable object, then its exact durable lease was revoked before the delayed direct.commit; the commit returned ESTALE and the original file body remained visible')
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
            step('reject truncate while an independent writer owns a window, then truncate and read the empty file')
            sdk('write', 'truncate-window.bin', payload_file=root/'delayed-seed')
            sdk('read', 'truncate-window.bin', payload_file=root/'delayed-seed')
            (root/'truncate-window').write_bytes(truncate_window_bytes)
            (root/'truncate-complete').write_bytes(delayed_seed[:delayed_window] + truncate_window_bytes)
            (root/'truncate-empty').write_bytes(b'')
            truncate_writer, truncate_barrier, truncate_plan = paused_writer(
                'truncate-delayed-writer', 'truncate-window.bin', truncate_window_bytes, delayed_window, 'truncate-delay', 'success')
            truncate_rejected = sdk('truncate', 'truncate-window.bin', payload_file=root/'truncate-empty', offset=0,
                                    must_fail=True, error_contains='temporarily unavailable')
            rename_rejected = sdk('rename-self', 'truncate-window.bin', payload_file=root/'truncate-empty',
                                  must_fail=True, error_contains='temporarily unavailable')
            unlink_rejected = sdk('unlink', 'truncate-window.bin', payload_file=root/'truncate-empty',
                                  must_fail=True, error_contains='temporarily unavailable')
            truncate_result = resume_writer(truncate_writer, truncate_barrier)
            sdk('read-full', 'truncate-window.bin', payload_file=root/'truncate-complete')
            sdk('truncate', 'truncate-window.bin', payload_file=root/'truncate-empty', offset=0)
            sdk('read-full', 'truncate-window.bin', payload_file=root/'truncate-empty')
            sdk('rename-self', 'truncate-window.bin', payload_file=root/'truncate-empty')
            sdk('absent', 'truncate-window.bin', payload_file=root/'truncate-empty')
            sdk('read-full', 'truncate-window.bin.renamed', payload_file=root/'truncate-empty')
            sdk('unlink', 'truncate-window.bin.renamed', payload_file=root/'truncate-empty')
            sdk('absent', 'truncate-window.bin.renamed', payload_file=root/'truncate-empty')
            report['truncate_with_active_writer'] = {
                'plan': truncate_plan, 'rejected': truncate_rejected,
                'rename_rejected': rename_rejected, 'unlink_rejected': unlink_rejected,
                'writer_result': truncate_result, 'barrier': str(truncate_barrier)}
            report['checks'].append('a live independent write lease made truncate, rename and unlink return EAGAIN with the writer window still present; after commit, truncate/rename/unlink and fresh reads observed the exact empty-file transitions')
            verify_open_handle_transitions()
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
            try:
                wait(converged, 'old reports converge after reconnecting live voters', seconds=300)
            except RuntimeError:
                report['convergence_failure_statuses'] = statuses()
                report['convergence_failure_links'] = {str(key): link.connected() for key, link in links.items()}
                raise
            report['status_after_full_cut_heal'] = statuses()
            first_leader = leader()
            wait_data(first_leader)
            sdk('read', 'before-failover')
            sdk('read', 'after-partition')
            sdk('absent', 'no-quorum-write')
            sdk('absent', 'isolated-write')
            report['checks'].append('with no connected majority no read or write is confirmed; healing preserves the two confirmed files and both rejected names remain absent')
        else:
            report['checks'].append('three physical Meta members replicate over HMAC WebSockets addressed only by public owner gateway routes; RF3 remote Data bytes stream through gateways and match')
            if args.crosshost_multiwriter:
                replacement = run_crosshost_multiwriter(first_leader)
                report['crosshost_multiwriter']['replacement_leader'] = replacement+1
                report['checks'].append('the explicit two-host Multi-Writer phase passed its window, append, revoke and leader-fence checks')
        if args.crosshost_multiwriter:
            next_leader = leader(exclude=(first_leader,))
            expected = report['crosshost_multiwriter']['replacement_leader']-1
            if next_leader != expected:
                raise RuntimeError('cross-host leader changed after the explicit SIGKILL phase: ' +
                                   repr((expected, next_leader)))
            report['checks'].append('the replacement elected by the explicit two-host Meta SIGKILL remains active and accepts new SDK traffic')
        else:
            step('kill owned active Meta and wait for automatic quorum failover')
            stop(meta_nodes[first_leader], signal.SIGKILL)
            next_leader = leader(exclude=(first_leader,))
            report['checks'].append('SIGKILL of the active Meta elects a new quorum leader without external fencing commands; fresh authenticated sessions read confirmed data and commit new RF3 data')
        report['failover_leader'] = next_leader+1
        if args.local_only:
            wait_data(next_leader)
        sdk('read', 'before-failover')
        sdk('write', 'after-failover')
        sdk('read', 'after-failover')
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
        if args.local_only:
            sdk('read', 'delayed-window.bin', payload_file=root/'delayed-seed')
            sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-new', offset=0)
            sdk('read-range', 'failover-window.bin', payload_file=root/'delayed-seed-1', offset=delayed_window)
            report['checks'].append('after Meta SIGKILL/reopen, authority-only loss and RF3 repair, the revoked writer window is still absent while the fenced-generation writer window remains committed')
        if args.crosshost_multiwriter:
            result = report['crosshost_multiwriter']
            result['recovery'] = {
                'windows': sdk('read-full', 'crosshost-windows.bin', payload_file=root/'crosshost-window-expected'),
                'append': sdk('read-full', 'append.log', payload_file=root/'crosshost-append-expected'),
                'revoked_writer': sdk('read-full', 'crosshost-revoke.bin', payload_file=root/'crosshost-revoke-seed'),
                'fenced_writer': sdk('read-full', 'crosshost-fence.bin', payload_file=root/'crosshost-fence-seed'),
            }
            report['checks'].append('after Meta restart, partial authority loss and RF3 repair, all two-host windows, append records, revoked body and fenced body read back intact')
        report['final_status'] = statuses()
        report['remote_services'] = discover(remote_gw)['services']
        report['success'] = True
        step('all consensus, recovery and complete gateway stream checks passed')
    except BaseException as error:
        report['error'] = repr(error)
        if args.crosshost_multiwriter:
            report['crosshost_multiwriter']['status'] = 'failed'
            report['crosshost_multiwriter']['failures'].append(repr(error))
        step('failed: '+repr(error))
        raise
    finally:
        cleanup = []
        for item in reversed(processes):
            try:
                stop(item)
            except BaseException as error:
                cleanup.append(item['name']+': '+repr(error))
        residual = []
        if args.crosshost_multiwriter:
            for item in processes:
                if not item.get('identity'):
                    cleanup.append(item['name']+': missing captured process identity')
                    continue
                try:
                    if residual_item(item):
                        residual.append(item['identity'])
                except BaseException as error:
                    cleanup.append(item['name']+': residual verification failed: '+repr(error))
            if residual:
                cleanup.append('owned process residuals: '+repr([(item['host'], item['pid']) for item in residual]))
            report['cleanup'] = {
                'status': 'clean' if not residual and not cleanup else 'failed',
                'owned_process_count': len(processes),
                'residual_owned_processes': residual,
                'processes': [{'name': item['name'], 'stopped': bool(item.get('stopped')),
                               'identity': item.get('identity')} for item in processes],
                'remote_runtime_preserved_for_evidence': remote_root if not args.local_only else None,
            }
        for link in links.values():
            try:
                link.close()
            except BaseException as error:
                cleanup.append('Raft relay '+str(link.port)+': '+repr(error))
        if args.crosshost_multiwriter and 'cleanup' in report:
            if cleanup and report['cleanup'].get('status') == 'clean':
                report['cleanup']['status'] = 'failed'
            report['cleanup']['errors'] = cleanup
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
