#!/usr/bin/env python3
"""Isolated two-host eventual metadata regression using real CLI processes.

Local Home and three Data processes use loopback. The remote replica uses
loopback and registers only its fixed follower route at the remote NIC Gateway.
SSH deploys and supervises owned processes; replication uses real HTTP/WS TCP.
This is an SDK/CLI functional regression, with no FUSE mount or throughput claim.
All attempts, logs, credentials and native databases remain in new owned dirs.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import signal
import socket
import subprocess
import tempfile
import time
import traceback
import urllib.error
import urllib.request


PROBE = r'''package main
import (
 "bytes"
 "context"
 "crypto/sha256"
 "encoding/binary"
 "encoding/hex"
 "encoding/json"
 "errors"
 "fmt"
 "hash/crc32"
 "io"
 "math/rand"
 "os"
 "sort"
 "strconv"
 "syscall"
 "time"
 "github.com/lfhy/compactfs/fs/cluster"
 clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
 "github.com/lfhy/compactfs/fs/meta"
 "github.com/lfhy/compactfs/fs/option"
 "github.com/lfhy/compactfs/fs/replica"
)
func fail(e error){fmt.Fprintln(os.Stderr,e);os.Exit(1)}
func must(e error){if e!=nil{fail(e)}}
func main(){
 ctx,cancel:=context.WithTimeout(context.Background(),180*time.Second);defer cancel()
 var result any
 if os.Args[1]=="digest" {
  engine,e:=meta.Open(meta.Options{Path:os.Args[2],Engine:meta.EngineNative});must(e)
  snapshot,e:=(&meta.EngineStore{Engine:engine}).Load(ctx);must(e);must(snapshot.Validate())
  // Hash every raw namespace/extension key and value, including xattrs with
  // non-UTF8 keys. Snapshot's JSON omits Entry.Xattrs and is insufficient.
  skip:=map[string]bool{"eventual_home_v1":true,"clustermeta_applied_v1":true,"replica_outbox_v1":true,"replica_outbox_ack_v1":true,"replica_applied_v1":true,"replica_position_v1":true,"replica_outbox_state_v1":true,"replica_snapshot_v1":true,"replica_snapshot_offer_v1":true}
  hash:=sha256.New();counts:=map[string]int{};records:=0
  write:=func(value []byte){var n [8]byte;binary.BigEndian.PutUint64(n[:],uint64(len(value)));hash.Write(n[:]);hash.Write(value)}
  must(engine.View(ctx,func(tx meta.ReadTx)error{
   buckets:=[][]byte{}
   if e:=tx.(meta.BucketReadTx).Buckets(func(b []byte)error{if !skip[string(b)]{buckets=append(buckets,bytes.Clone(b))};return nil});e!=nil{return e}
   sort.Slice(buckets,func(i,j int)bool{return bytes.Compare(buckets[i],buckets[j])<0})
   for _,bucket:=range buckets{
    type pair struct{key,value []byte};values:=[]pair{}
    if e:=tx.ForEach(bucket,nil,func(k,v []byte)error{values=append(values,pair{bytes.Clone(k),bytes.Clone(v)});return nil});e!=nil{return e}
    sort.Slice(values,func(i,j int)bool{return bytes.Compare(values[i].key,values[j].key)<0})
    for _,value:=range values{write(bucket);write(value.key);write(value.value);records++};if len(values)>0{counts[string(bucket)]=len(values)}
   };return nil
  }))
  must(engine.Close())
  result=map[string]any{"sha256":hex.EncodeToString(hash.Sum(nil)),"format":"sorted raw (bucket,key,value), each BE64-length-prefixed; only named replication-control buckets omitted; empty buckets omitted","records":records,"buckets":counts,"inodes":len(snapshot.Entries),"dentries":len(snapshot.Dentries),"orphans":len(snapshot.Orphans),"schema":snapshot.Version}
 } else if os.Args[1]=="native-receipt" || os.Args[1]=="source-snapshot" {
  engine,e:=meta.Open(meta.Options{Path:os.Args[2],Engine:meta.EngineNative});must(e);must(engine.(meta.Syncer).Sync(ctx))
  if os.Args[1]=="native-receipt" {
   info,found,e:=meta.ReadMutationSnapshotReceipt(ctx,engine,"namespace");must(e)
   position,e:=meta.ReadMutationPosition(ctx,engine,"namespace");must(e)
   result=map[string]any{"found":found,"info":info,"sequence":position.Sequence}
  } else {
   outbox,e:=meta.NewOutbox(engine,"namespace");must(e)
   info,pending,e:=outbox.PendingSnapshot(ctx,os.Args[3]);must(e)
   cursor,e:=outbox.AckCursor(ctx,os.Args[3]);must(e);state,e:=outbox.State(ctx);must(e)
   result=map[string]any{"pending":pending,"pending_info":info,"ack":cursor,"outbox":map[string]any{"head":state.Head,"trimmed_through":state.TrimmedThrough,"bytes":state.Bytes}}
  }
  must(engine.Close())
 } else {
  cfg,e:=cluster.LoadConfig(os.Args[2]);must(e)
  if os.Args[1]=="status" || os.Args[1]=="snapshot-receipt" {
   call,cancel:=context.WithTimeout(ctx,5*time.Second);defer cancel()
   identity:=cfg.Identities[cfg.ReplicaAccessKeyID]
   home:=replica.EventualHome{Domain:"namespace",HomeIncarnation:cfg.Incarnation,HomeEpoch:fmt.Sprintf("eventual/%s/%s/%d",cfg.Incarnation,identity.Principal,cfg.AuthEpoch)}
   rpc,e:=cluster.DialRPC(call,os.Args[3]+"/v1/control",cluster.RPCClientConfig{ClusterID:cfg.ClusterID,NodeID:cfg.MetaNodeID,AccessKeyID:cfg.ReplicaAccessKeyID,SecretAccessKey:cfg.ReplicaSecretAccessKey,MaxMessageBytes:replica.EventualRPCMessageBytes});must(e)
   if os.Args[1]=="status" {
    var status replica.EventualStatus;must(rpc.Call(call,"eventual.status",home,&status));result=status
   } else {
    var info meta.MutationSnapshotInfo;must(json.Unmarshal([]byte(os.Args[4]),&info));must(info.Validate())
    request:=struct{replica.EventualHome;Info meta.MutationSnapshotInfo `json:"info"`}{home,info}
    var ack replica.EventualSnapshotAck;must(rpc.Call(call,"eventual.snapshot.receipt",request,&ack));result=ack
   }
   must(rpc.Close())
  } else {
   policy:=option.ConsistencyConfig{Mode:option.ConsistencyEventual};if os.Args[1]=="strict"{policy=option.ConsistencyConfig{}}
   client,e:=clusterfs.Dial(ctx,clusterfs.ClientConfig{Server:os.Args[3],ClusterID:cfg.ClusterID,NodeID:cfg.MetaNodeID,AccessKeyID:cfg.AccessKeyID,SecretAccessKey:cfg.SecretAccessKey,Consistency:policy,DataRoute:"proxy"})
   if os.Args[1]=="strict" {if client!=nil{client.Close()};if !errors.Is(e,syscall.ESTALE){fail(fmt.Errorf("strict client accepted eventual or unexpected rejection: %v",e))};result=map[string]any{"strict_rejected":true}
   } else {
    must(e);phase:=os.Args[4];count,e:=strconv.Atoi(os.Args[5]);must(e);size,e:=strconv.Atoi(os.Args[6]);must(e)
    directory,e:=client.Create(ctx,1,phase,meta.KindDirectory,0750,17,23);must(e)
    checks:=[]map[string]any{};table:=crc32.MakeTable(crc32.Castagnoli)
    for i:=0;i<count;i++{
     payload:=make([]byte,size);_,e=rand.New(rand.NewSource(int64(crc32.ChecksumIEEE([]byte(phase)))*97+int64(i))).Read(payload);must(e)
     before,after:=fmt.Sprintf("before-%03d",i),fmt.Sprintf("kept-%03d",i)
     file,e:=client.CreateData(ctx,directory.Inode,before,0);must(e)
     n,e:=file.WriteAt(ctx,payload,0);if e==nil&&n!=len(payload){e=io.ErrShortWrite};if e==nil{e=file.Sync(ctx,true)};closeErr:=file.Close(ctx);must(e);must(closeErr)
     must(client.RenameEntry(ctx,directory.Inode,before,directory.Inode,after))
     entry,e:=client.Lookup(ctx,directory.Inode,after);must(e)
     xname:="user.crosshost-\xff";xvalue:=append([]byte{0xff,0},[]byte(phase)...);must(client.SetXattr(ctx,entry.Inode,xname,xvalue,0))
     xread,e:=client.GetXattr(ctx,entry.Inode,xname);must(e);if !bytes.Equal(xread,xvalue){fail(errors.New("xattr byte mismatch"))}
     alias:=fmt.Sprintf("alias-%03d",i);_,e=client.Link(ctx,entry.Inode,directory.Inode,alias);must(e);must(client.Unlink(ctx,directory.Inode,alias,meta.UnlinkNonDirectory))
     temporary:=fmt.Sprintf("removed-%03d",i);_,e=client.Create(ctx,directory.Inode,temporary,meta.KindFile,0600,0,0);must(e);must(client.Unlink(ctx,directory.Inode,temporary,meta.UnlinkNonDirectory))
     reader,e:=client.OpenData(ctx,entry.Inode);must(e);got:=make([]byte,len(payload));n,e=reader.ReadAt(ctx,got,0);if e==io.EOF{e=nil};closeErr=reader.Close(ctx);must(e);must(closeErr)
     expected,actual:=crc32.Checksum(payload,table),crc32.Checksum(got,table)
     if n!=len(payload)||expected!=actual||!bytes.Equal(payload,got){fail(fmt.Errorf("complete payload mismatch: bytes=%d crc32c=%08x want=%08x",n,actual,expected))}
     checks=append(checks,map[string]any{"name":after,"inode":entry.Inode,"bytes":n,"crc32c":fmt.Sprintf("%08x",actual)})
    }
    must(client.RenameEntry(ctx,1,phase,1,phase+"-done"));must(client.SyncMetadata(ctx));must(client.Sync(ctx));volume:=client.VolumeID();must(client.Close())
    result=map[string]any{"phase":phase,"directory":phase+"-done","volume_id":volume,"checks":checks,"closed_all_handles":true}
   }
  }
 }
 must(json.NewEncoder(os.Stdout).Encode(result))
}
'''


REMOTE_SUPERVISOR = r'''import json,os,signal,subprocess,sys,threading
root,token,pidfile=sys.argv[1:4]
assert json.load(open(root+'/owner.json'))['token']==token
p=subprocess.Popen(sys.argv[4:],stdin=subprocess.DEVNULL,start_new_session=True)
ticks=open('/proc/'+str(p.pid)+'/stat').read().rsplit(')',1)[1].split()[19]
with open(pidfile+'.tmp','w') as f:json.dump({'pid':p.pid,'pgid':os.getpgid(p.pid),'start_ticks':ticks,'token':token},f)
os.replace(pidfile+'.tmp',pidfile)
def stop(sig=signal.SIGTERM):
 if p.poll() is None:
  try:os.killpg(p.pid,sig)
  except ProcessLookupError:pass
def terminate(*unused):
 stop()
 timer=threading.Timer(15,stop,args=(signal.SIGKILL,));timer.daemon=True;timer.start()
for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT):signal.signal(sig,terminate)
def eof():
 while os.read(0,65536):pass
 terminate()
threading.Thread(target=eof,daemon=True).start()
try:sys.exit(p.wait())
finally:
 stop()
 try:p.wait(timeout=15)
 except subprocess.TimeoutExpired:
  stop(signal.SIGKILL);p.wait(timeout=5)
'''


OWNED_PROCESS = r'''import json,os,socket,sys,time
from pathlib import Path
root,token,reference,binary,action,sig=sys.argv[1:]
assert json.load(open(root+'/owner.json'))['token']==token
if reference.startswith('{'):info=json.loads(reference)
else:
 for unused in range(100):
  if os.path.exists(reference):break
  time.sleep(.1)
 info=json.load(open(reference))
assert info['token']==token
pid=info['pid'];base=Path('/proc/'+str(pid))
try:
 cmd=(base/'cmdline').read_bytes().split(b'\0')
 stat=(base/'stat').read_text().rsplit(')',1)[1].split();ticks=stat[19]
except (FileNotFoundError,ProcessLookupError):
 info['already_gone']=True;print(json.dumps(info));sys.exit(0)
assert ticks==info['start_ticks'] and os.getpgid(pid)==info['pgid']==pid, 'foreign PID generation/group'
if not cmd[0] and stat[0]=='Z':
 info['already_gone']=True;print(json.dumps(info));sys.exit(0)
assert cmd[0].decode()==binary and any(root.encode() in value for value in cmd), 'foreign command'
if action=='signal':
 try:os.killpg(pid,int(sig))
 except ProcessLookupError:info['already_gone']=True
if action=='sockets':
 inodes=set()
 for fd in (base/'fd').iterdir():
  try:
   link=os.readlink(fd)
   if link.startswith('socket:['):inodes.add(link[8:-1])
  except FileNotFoundError:pass
 values=[]
 def endpoint(raw):
  address,port=raw.split(':');return socket.inet_ntop(socket.AF_INET,bytes.fromhex(address)[::-1])+':'+str(int(port,16))
 for line in (base/'net/tcp').read_text().splitlines()[1:]:
  fields=line.split()
  if fields[9] in inodes:values.append({'local':endpoint(fields[1]),'remote':endpoint(fields[2]),'state':fields[3]})
 info['tcp4']=values
info.pop('token',None);print(json.dumps(info))
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--source-sha', required=True, help='Product source commit, verified against checkout and build metadata')
    parser.add_argument('--binary-sha256')
    parser.add_argument('--work-root', default='/data1')
    parser.add_argument('--remote-host', default='root@192.168.41.100')
    parser.add_argument('--remote-address', default='192.168.41.100')
    parser.add_argument('--local-address', default='192.168.68.254')
    parser.add_argument('--port-base', type=int, default=18100)
    parser.add_argument('--files', type=int, default=4)
    parser.add_argument('--mib', type=int, default=1)
    parser.add_argument('--report')
    args = parser.parse_args()
    if not 1 <= args.files <= 32 or not 1 <= args.mib <= 16 or not 1024 <= args.port_base <= 65529:
        parser.error('require 1..32 files, 1..16 MiB per file, and port-base 1024..65529')
    binary = Path(args.binary).resolve(strict=True)
    repo = Path(__file__).resolve().parent.parent
    if subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=repo, text=True).strip() != args.source_sha:
        parser.error('checkout HEAD differs from --source-sha')
    if subprocess.check_output(['git', 'diff', '--name-only', 'HEAD', '--', '*.go', 'go.mod', 'go.sum'], cwd=repo, text=True).strip():
        parser.error('Go sources differ from the supplied product commit')
    root = Path(tempfile.mkdtemp(prefix='compactfs-eventual-crosshost-', dir=args.work_root))
    token, mesh_key = secrets.token_hex(24), secrets.token_hex(32)
    (root / 'owner.json').write_text(json.dumps({'tool': Path(__file__).name, 'token': token}))
    (root / 'home' / '.compactfs').mkdir(parents=True)
    empty = root / 'empty.toml'
    empty.write_text('')
    mesh_config = root / 'mesh.toml'
    mesh_config.write_text('[cluster]\nmesh_key = ' + json.dumps(mesh_key) + '\n')
    mesh_config.chmod(0o600)
    env = dict(os.environ, HOME=str(root / 'home'), NO_PROXY='*', no_proxy='*')
    report_path = Path(args.report).resolve() if args.report else root / 'report.json'
    if report_path.exists():
        report_path = report_path.with_name(report_path.stem + '-attempt-' + token[:8] + report_path.suffix)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report = {'success': False, 'source_sha': args.source_sha, 'binary': str(binary), 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'runner_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(), 'local_root': str(root), 'remote_host': args.remote_host, 'physical_hosts': 2, 'topology': 'local loopback Home+3Data; remote NIC Gateway+loopback replication-only target; no FUSE', 'codec': 'raw', 'chunk_bytes': 1048576, 'metadata_engine': 'native', 'sync_boundary': 'local durable Home+outbox; RF3 backend object writes; remote durable ACK is asynchronous', 'cache': 'no client metadata cache/staging/decoded read cache/read-ahead; host page cache retained', 'failure_scope': 'owned target process SIGKILL and explicit empty-database replacement; not power loss', 'performance_scope': 'functional timings only, not throughput evidence', 'attempts': [], 'statuses': [], 'checks': [], 'cleanup_errors': [], 'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}
    processes, logs, remote_root = [], [], None

    def save():
        temporary = report_path.with_suffix(report_path.suffix + '.tmp')
        temporary.write_text(json.dumps(report, indent=2, sort_keys=True))
        os.replace(temporary, report_path)

    def invoke(argv, *, remote=False, timeout=60, check=True, **kwargs):
        actual = [str(value) for value in argv]
        display = ['<mesh-key>' if value == mesh_key else value for value in actual]
        if remote:
            actual = ['ssh', '-T', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', args.remote_host, shlex.join(actual)]
        item = {'argv': display, 'remote': remote, 'started': time.time()}
        report['attempts'].append(item)
        try:
            result = subprocess.run(actual, capture_output=True, text=True, timeout=timeout, **kwargs)
            item.update(returncode=result.returncode, stdout=result.stdout, stderr=result.stderr)
            if check and result.returncode:
                raise RuntimeError('owned command failed: ' + repr(display) + ': ' + result.stderr[-2000:])
            return result
        except Exception as error:
            item['error'] = repr(error)
            raise
        finally:
            item['seconds'] = time.time() - item['started']
            save()

    def remote(argv, **kwargs):
        return invoke(argv, remote=True, **kwargs)

    def inspect(item, action='info', sig=0):
        remote_process = item['remote']
        reference = item['pidfile'] if remote_process else json.dumps(item['identity'])
        return json.loads(invoke(['python3', '-c', OWNED_PROCESS, remote_root if remote_process else root, token, reference, item['binary'], action, str(int(sig))], remote=remote_process, timeout=20).stdout)

    def start(name, argv, *, remote_process=False, executable=None, separate_stderr=False):
        log = open(root / (name + '.log'), 'xb', buffering=0)
        logs.append(log)
        error_log = log
        if separate_stderr:
            error_log = open(root / (name + '.stderr.log'), 'xb', buffering=0)
            logs.append(error_log)
        values = [str(value) for value in argv]
        executable = str(executable or ((remote_root + '/compactfs') if remote_process else binary))
        if remote_process:
            pidfile = remote_root + '/' + name + '.pid.json'
            command = ['env', 'HOME=' + remote_root + '/home', 'NO_PROXY=*', 'no_proxy=*', 'python3', '-c', REMOTE_SUPERVISOR, remote_root, token, pidfile, executable] + values
            proc = subprocess.Popen(['ssh', '-T', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', args.remote_host, shlex.join(command)], stdin=subprocess.PIPE, stdout=log, stderr=error_log, start_new_session=True)
            item = {'name': name, 'process': proc, 'remote': True, 'pidfile': pidfile}
        else:
            proc = subprocess.Popen([executable] + values, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=error_log, start_new_session=True)
            ticks = Path('/proc/' + str(proc.pid) + '/stat').read_text().rsplit(')', 1)[1].split()[19]
            item = {'name': name, 'process': proc, 'remote': False, 'identity': {'pid': proc.pid, 'pgid': os.getpgid(proc.pid), 'start_ticks': ticks, 'token': token}}
        item['binary'] = executable
        item['evidence'] = {'name': name, 'binary': executable, 'controller_pid': proc.pid, 'controller_pgid': os.getpgid(proc.pid), 'remote': remote_process, 'argv': ['<mesh-key>' if value == mesh_key else value for value in values], 'log': str(root / (name + '.log'))}
        if separate_stderr:
            item['evidence']['stderr_log'] = str(root / (name + '.stderr.log'))
        report.setdefault('processes', []).append(item['evidence'])
        processes.append(item)
        save()
        item['evidence']['owned_identity'] = inspect(item)
        save()
        return item

    def stop(item, sig=signal.SIGTERM):
        proc = item['process']
        if item['evidence'].get('stopped'):
            return
        expected_code = (256 - signal.SIGKILL if item['remote'] else -signal.SIGKILL) if sig == signal.SIGKILL else 0
        item['evidence'].update(expected_returncode=expected_code, expected_sigkill=sig == signal.SIGKILL)
        if not item['remote'] and proc.poll() is not None:
            item['evidence']['returncode'] = proc.returncode
            item['evidence']['stopped'] = True
            if proc.returncode != expected_code:
                raise RuntimeError('owned process exited unexpectedly: ' + item['name'] + ': ' + str(proc.returncode))
            return
        item['evidence']['owned_signal'] = inspect(item, 'signal', sig)
        try:
            proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            if item['remote']:
                item['evidence']['owned_escalation'] = inspect(item, 'signal', signal.SIGKILL)
                if proc.stdin:
                    proc.stdin.close()
                try:
                    proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGTERM)  # our SSH controller only
                    proc.wait(timeout=10)
            else:
                item['evidence']['owned_escalation'] = inspect(item, 'signal', signal.SIGKILL)
                proc.wait(timeout=10)
        item['evidence'].update(returncode=proc.returncode, signal=int(sig), stopped=True)
        if proc.stdin:
            proc.stdin.close()
        save()
        if proc.returncode != expected_code:
            raise RuntimeError('owned process exit differs from expected ' + str(expected_code) + ': ' + item['name'] + ': ' + str(proc.returncode))

    def join_ssh_controller(item):
        proc = item['process']
        if proc.stdin:
            proc.stdin.close()  # remote EOF terminates/escalates only its child PGID
        try:
            proc.wait(timeout=25)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGTERM)  # this Popen controller is still ours
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)
        item['evidence']['fallback_controller_returncode'] = proc.returncode

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def http(url, json_result=False):
        request = urllib.request.Request(url, headers={'X-Cpfs-Mesh-Key': mesh_key})
        with opener.open(request, timeout=2) as response:
            return json.load(response) if json_result else response.status

    def wait(check, message, seconds=60):
        deadline, last = time.monotonic() + seconds, None
        while time.monotonic() < deadline:
            for item in processes:
                if not item['evidence'].get('stopped') and item['process'].poll() is not None:
                    raise RuntimeError('owned process exited during ' + message + ': ' + item['name'] + '; see ' + item['evidence']['log'])
            try:
                value = check()
                if value:
                    return value
            except (OSError, ValueError, RuntimeError) as error:
                last = repr(error)
            time.sleep(.1)
        raise RuntimeError(message + ': timeout; last=' + str(last))

    def status():
        value = http(home_url + '/replicationz', True)
        report['statuses'].append({'time': time.time(), 'value': value})
        save()
        return value

    def probe(operation, *values, remote_probe=False):
        if not remote_probe:
            return json.loads(invoke([root / 'probe', operation] + list(values), timeout=200).stdout)
        # Finite probes also own a remote process group and EOF supervisor.
        item = start('remote-probe-' + operation + '-' + str(len(processes)), [operation] + list(values), remote_process=True, executable=remote_root + '/probe', separate_stderr=True)
        began = time.time()
        try:
            code = item['process'].wait(timeout=200)
        except subprocess.TimeoutExpired:
            stop(item)
            raise
        item['evidence'].update(returncode=code, expected_returncode=0, stopped=True)
        item['process'].stdin.close()
        output = Path(item['evidence']['log']).read_text()
        stderr = Path(item['evidence']['stderr_log']).read_text()
        report.setdefault('remote_probe_attempts', []).append({'operation': operation, 'returncode': code, 'stdout': output, 'stderr': stderr, 'seconds': time.time() - began})
        save()
        if code:
            raise RuntimeError('owned remote probe failed: ' + stderr[-2000:] + output[-2000:])
        return json.loads(output)

    def interrupted(signum, unused):
        raise KeyboardInterrupt('received signal ' + str(signum))

    for signum in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, interrupted)

    try:
        if args.binary_sha256 and report['binary_sha256'] != args.binary_sha256:
            raise RuntimeError('binary SHA256 differs from supplied expected hash')
        report['go_build_info'] = invoke(['go', 'version', '-m', binary]).stdout
        if 'vcs.revision=' + args.source_sha not in report['go_build_info'] or 'vcs.modified=false' not in report['go_build_info']:
            raise RuntimeError('binary build metadata does not match the clean source commit')
        for port in [args.port_base, args.port_base + 3, args.port_base + 4, args.port_base + 5]:
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', port))
        preflight = "import json,os,platform,socket,tempfile,time,sys;ports=json.loads(sys.argv[1]);sockets=[]\nfor p in ports:\n s=socket.socket();s.bind(('0.0.0.0',p));sockets.append(s)\nroot=tempfile.mkdtemp(prefix='compactfs-eventual-crosshost-',dir='/root');os.chmod(root,0o700);json.dump({'token':sys.argv[2]},open(root+'/owner.json','w'));print(json.dumps({'root':root,'clock':time.time(),'machine':platform.machine(),'free_bytes':os.statvfs(root).f_bavail*os.statvfs(root).f_frsize}))"
        before = time.time()
        info = json.loads(remote(['python3', '-c', preflight, json.dumps([args.port_base + 1, args.port_base + 2]), token]).stdout)
        after = time.time()
        remote_root = info['root']
        if not remote_root.startswith('/root/compactfs-eventual-crosshost-') or info['machine'] != 'x86_64':
            raise RuntimeError('unexpected remote root or CPU architecture')
        info.update(clock_offset_seconds=info['clock'] - (before + after) / 2, clock_uncertainty_seconds=(after - before) / 2)
        report['remote_preflight'], report['remote_root'] = info, remote_root
        if abs(info['clock_offset_seconds']) + info['clock_uncertainty_seconds'] > 20:
            raise RuntimeError('clock difference/uncertainty exceeds safe HMAC/Gateway margin; clocks were not changed')
        remote(['mkdir', '-p', remote_root + '/home/.compactfs', remote_root + '/credentials'])
        remote(['python3', '-c', 'from pathlib import Path;import sys;Path(sys.argv[1]).write_text("")', remote_root + '/empty.toml'])
        invoke(['scp', '-q', mesh_config, args.remote_host + ':' + remote_root + '/mesh.toml'])
        remote(['chmod', '600', remote_root + '/mesh.toml'])
        (root / 'probe.go').write_text(PROBE)
        invoke(['go', 'build', '-trimpath', '-o', root / 'probe', root / 'probe.go'], cwd=repo, env=dict(os.environ, CGO_ENABLED='0', GOWORK='off'), timeout=180)
        report['probe_sha256'] = hashlib.sha256((root / 'probe').read_bytes()).hexdigest()
        for path, name in [(binary, 'compactfs'), (root / 'probe', 'probe')]:
            invoke(['scp', '-q', path, args.remote_host + ':' + remote_root + '/' + name], timeout=120)
        remote(['chmod', '700', remote_root + '/compactfs', remote_root + '/probe'])
        copied = json.loads(remote(['python3', '-c', 'import hashlib,json,sys;print(json.dumps({p:hashlib.sha256(open(p,"rb").read()).hexdigest() for p in sys.argv[1:]}))', remote_root + '/compactfs', remote_root + '/probe']).stdout)
        if copied[remote_root + '/compactfs'] != report['binary_sha256'] or copied[remote_root + '/probe'] != report['probe_sha256']:
            raise RuntimeError('copied executable hashes differ')
        home_url = 'http://127.0.0.1:' + str(args.port_base)
        gateway_url = 'http://' + args.remote_address + ':' + str(args.port_base + 1)
        replica_url = 'http://127.0.0.1:' + str(args.port_base + 2)
        replica_route = gateway_url + '/v1/services/meta/replica-copy'
        report['endpoints'] = {'home': home_url, 'remote_gateway': gateway_url, 'replica_private': replica_url, 'replication_fixed_route': replica_route}
        credentials = root / 'credentials'
        invoke([binary, 'server', 'init', '--directory', credentials, '--data-nodes', '3', '--compute-nodes', '0', '--meta-server', home_url], env=env)
        # Keep default init role files unchanged: explicit eventual dispatch
        # bypasses Raft while reusing its dedicated source Meta identity.
        invoke(['scp', '-q', credentials / 'meta.json', args.remote_host + ':' + remote_root + '/credentials/meta.json'])
        remote(['chmod', '600', remote_root + '/credentials/meta.json'])
        remote_gateway = start('remote-gateway', ['gw', '-c', remote_root + '/mesh.toml', '--host', args.remote_address, '--port', str(args.port_base + 1), '--advertise', gateway_url], remote_process=True)
        wait(lambda: http(gateway_url + '/healthz') == 200, 'remote Gateway readiness')
        common = ['server', 'meta', '-c', empty, '--cluster-config', credentials / 'meta.json', '--listen', home_url[7:], '--metadata', root / 'home-native', '--metadata-engine', 'native', '--cluster-index', root / 'placement.db', '--meta-consistency=eventual', '--replica-peers=replica-copy@' + replica_route, '--replica-retry=100ms', '--replica-timeout=2s', '--external-auth=false', '--maintenance-interval=0', '--cache=', '--writeback=false', '--metadata-backup=false', '--codec=raw', '--worker-mode=local', '--chunk-size=1MiB', '--read-cache-bytes=0', '--read-ahead=0', '--sync-mode=backend']
        home_process = start('home', common)
        for index in range(1, 4):
            address = '127.0.0.1:' + str(args.port_base + 2 + index)
            start('data-' + str(index), ['server', 'data', '-c', empty, '--cluster-config', credentials / ('data-' + str(index) + '.json'), '--listen', address, '--advertise', 'http://' + address, '--directory', root / ('data-' + str(index)), '--heartbeat=100ms'])
        wait(lambda: http(home_url + '/healthz') == 200, 'Home RF3 readiness')
        report['strict_client'] = probe('strict', credentials / 'client.json', home_url)

        def mutate(phase):
            result = probe('mutate', credentials / 'client.json', home_url, phase, str(args.files), str(args.mib * 1048576))
            report.setdefault('workloads', []).append(result)
            current = status()
            if not result['closed_all_handles'] or current['outbox']['bytes'] == 0:
                raise RuntimeError('mutations did not retain an asynchronous durable backlog')
            return current

        offline = mutate('offline-first')
        if offline['peers'][0]['ack'] != 0:
            raise RuntimeError('initially offline target unexpectedly acknowledged')
        target_argv = ['-gw', gateway_url, 'server', 'meta', '-c', remote_root + '/mesh.toml', '--cluster-config', remote_root + '/credentials/meta.json', '--listen', replica_url[7:], '--advertise', replica_url, '--metadata', remote_root + '/replica-native', '--metadata-engine=native', '--meta-consistency=eventual', '--replica-only', '--replica-id=replica-copy', '--external-auth=false', '--replica-retry=100ms', '--replica-timeout=2s']

        def catch_up(expected):
            def caught():
                value = status()
                return value if value['peers'][0]['ack'] >= expected and value['outbox']['trimmed_through'] >= expected else None
            value = wait(caught, 'ACK/prune catch-up to ' + str(expected))
            signed = probe('status', credentials / 'meta.json', replica_route)
            if signed['replica_id'] != 'replica-copy' or signed['sequence'] != value['local_sequence']:
                raise RuntimeError('fixed-route durable status differs from Home published position')
            report.setdefault('signed_replica_statuses', []).append(signed)
            return value

        target = start('replica-first', target_argv, remote_process=True)
        catch_up(offline['local_sequence'])
        # Only the target's owned PGID is killed, preserving native state.
        stop(target, signal.SIGKILL)
        stopped = mutate('while-target-killed')
        if stopped['peers'][0]['ack'] >= stopped['local_sequence']:
            raise RuntimeError('killed replica unexpectedly confirmed new mutations')
        target = start('replica-restarted', target_argv, remote_process=True)
        catch_up(stopped['local_sequence'])
        final_work = probe('mutate', credentials / 'client.json', home_url, 'online-final', str(args.files), str(args.mib * 1048576))
        report['workloads'].append(final_work)
        if not final_work['closed_all_handles']:
            raise RuntimeError('final workload left a handle open')
        # Probe has exited after closing every data file and client session.
        before_replacement = catch_up(status()['local_sequence'])
        baseline = before_replacement['local_sequence']
        if before_replacement['peers'][0]['ack'] != baseline or before_replacement['outbox'] != {'bytes': 0, 'head': baseline, 'trimmed_through': baseline}:
            raise RuntimeError('empty-database test requires a fully ACKed and pruned Home')
        stop(target)
        # Preserve the entire old native directory as evidence. Only this
        # stopped process's owned path is renamed; no database is deleted.
        replacement = "import json,os,pathlib,sys;root=pathlib.Path(sys.argv[1]);assert json.load(open(root/'owner.json'))['token']==sys.argv[2];source=root/'replica-native';saved=root/'replica-native-before-replacement';assert source.is_dir() and not source.is_symlink() and not saved.exists();os.rename(source,saved);fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY);os.fsync(fd);os.close(fd);print(json.dumps({'old_database':str(saved),'new_database':str(source),'old_preserved':saved.is_dir(),'new_absent':not source.exists()}))"
        preserved = json.loads(remote(['python3', '-c', replacement, remote_root, token]).stdout)
        if not preserved['old_preserved'] or not preserved['new_absent']:
            raise RuntimeError('old target database was not preserved before replacement')
        report['empty_database_recovery'] = {'baseline_sequence': baseline, 'before': before_replacement, 'preserved': preserved}
        save()
        target = start('replica-empty-replacement', target_argv, remote_process=True)

        def rebuilt_without_new_mutations():
            value = status()
            if value['local_sequence'] != baseline or value['peers'][0]['ack'] != baseline or value['outbox'] != before_replacement['outbox']:
                raise RuntimeError('Home sequence/ACK/outbox changed during idle empty-database recovery')
            signed = probe('status', credentials / 'meta.json', replica_route)
            if signed['replica_id'] != 'replica-copy' or signed['sequence'] != baseline:
                return None
            return {'home': value, 'signed_target': signed}

        rebuilt = wait(rebuilt_without_new_mutations, 'idle sender snapshot reconstruction at ' + str(baseline), seconds=120)
        # A status cursor alone cannot prove an installed image. Read the
        # durable receipt only after stopping the owned native writer, reopen
        # that same database, then verify its exact receipt over HMAC/Gateway.
        stop(target)
        receipt = probe('native-receipt', remote_root + '/replica-native', remote_probe=True)
        if not receipt['found'] or receipt['sequence'] != baseline or receipt['info']['sequence'] != baseline:
            raise RuntimeError('rebuilt target lacks its exact durable snapshot receipt')
        snapshot_info = receipt['info']
        target = start('replica-rebuilt-reopened', target_argv, remote_process=True)
        wait(lambda: probe('status', credentials / 'meta.json', replica_route)['sequence'] == baseline, 'rebuilt target reopen at snapshot S')
        signed_receipt = probe('snapshot-receipt', credentials / 'meta.json', replica_route, json.dumps(snapshot_info, separators=(',', ':')))
        if signed_receipt['replica_id'] != 'replica-copy' or signed_receipt['sequence'] != baseline or signed_receipt['info'] != snapshot_info:
            raise RuntimeError('fixed-route durable receipt differs from the reopened native snapshot')
        stable = status()
        if stable['local_sequence'] != baseline or stable['peers'][0]['ack'] != baseline or stable['outbox'] != before_replacement['outbox']:
            raise RuntimeError('snapshot recovery changed the existing source ACK or Home sequence')
        report['empty_database_recovery'].update(rebuilt=rebuilt, native_receipt=receipt, authenticated_receipt=signed_receipt, after=stable, no_new_home_mutations=True)
        save()

        post_snapshot = probe('mutate', credentials / 'client.json', home_url, 'after-snapshot', str(args.files), str(args.mib * 1048576))
        report['workloads'].append(post_snapshot)
        if not post_snapshot['closed_all_handles']:
            raise RuntimeError('post-snapshot workload left a handle open')
        final = catch_up(status()['local_sequence'])
        if final['local_sequence'] <= baseline:
            raise RuntimeError('Home did not continue with S+1 after snapshot reconstruction')
        report['empty_database_recovery']['continued_sequence'] = final['local_sequence']
        services = http(gateway_url + '/v1/gateway/state', True)['services']
        report['gateway_services'] = services
        if len(services) != 1 or services[0]['id'] != 'replica-copy' or services[0]['role'] != 'follower' or services[0]['endpoint'] != replica_url:
            raise RuntimeError('Gateway did not preserve a private fixed follower route')
        connections = {'home': inspect(home_process, 'sockets'), 'remote_gateway': inspect(remote_gateway, 'sockets'), 'replica': inspect(target, 'sockets')}
        report['owned_tcp4'] = connections
        if not any(row['state'] == '01' and row['remote'] == args.remote_address + ':' + str(args.port_base + 1) and row['local'].startswith(args.local_address + ':') for row in connections['home']['tcp4']):
            raise RuntimeError('Home has no owned established TCP connection over the two hosts NICs')
        if not any(row['state'] == '01' and row['local'] == args.remote_address + ':' + str(args.port_base + 1) and row['remote'].startswith(args.local_address + ':') for row in connections['remote_gateway']['tcp4']):
            raise RuntimeError('remote Gateway has no owned connection from the source host NIC')
        if not any(row['state'] == '01' and row['remote'] == replica_url[7:] and row['local'].startswith('127.0.0.1:') for row in connections['remote_gateway']['tcp4']):
            raise RuntimeError('remote Gateway has no owned loopback connection to the target')
        if not any(row['state'] == '01' and row['local'] == replica_url[7:] and row['remote'].startswith('127.0.0.1:') for row in connections['replica']['tcp4']):
            raise RuntimeError('target has no owned loopback connection from its Gateway')
        listeners = [row['local'] for row in connections['replica']['tcp4'] if row['state'] == '0A']
        if listeners != [replica_url[7:]]:
            raise RuntimeError('replication target listener is not isolated to the expected loopback socket')
        try:
            http(gateway_url + '/v1/control')
            raise RuntimeError('default Gateway Meta route selected a replication-only follower')
        except urllib.error.HTTPError as error:
            if error.code != 503:
                raise
        stop(home_process)
        stop(target)
        source_snapshot = probe('source-snapshot', root / 'home-native', 'replica-copy')
        final_receipt = probe('native-receipt', remote_root + '/replica-native', remote_probe=True)
        report['stopped_snapshot_confirmation'] = {'source': source_snapshot, 'target': final_receipt}
        if source_snapshot['pending'] or source_snapshot['ack'] != final['local_sequence'] or source_snapshot['outbox'] != final['outbox']:
            raise RuntimeError('source did not durably confirm the snapshot before later event ACKs')
        if not final_receipt['found'] or final_receipt['info'] != snapshot_info or final_receipt['sequence'] != final['local_sequence']:
            raise RuntimeError('final target lost the verified snapshot receipt or S+1 suffix')
        local_digest = probe('digest', root / 'home-native')
        remote_digest = probe('digest', remote_root + '/replica-native', remote_probe=True)
        report['stopped_namespace_digests'] = {'home': local_digest, 'replica': remote_digest}
        if local_digest != remote_digest or local_digest['buckets'].get('xattrs', 0) == 0:
            raise RuntimeError('stopped native namespaces, including raw xattrs, differ')
        report['checks'] = ['strict client refused eventual Home', 'initially offline replica did not block local durable topology/RF3 data commits', 'cross-host fixed Gateway HMAC stream advanced durable ACK and pruned outbox', 'owned target SIGKILL followed by offline mutations and same-native restart/catch-up', 'fully ACKed/pruned target replaced with empty database; idle sender rebuilt snapshot without new Home mutation or changing source ACK', 'reopened native snapshot receipt matched exact authenticated fixed-route receipt', 'post-snapshot S+1 workload replicated; stopped source had no pending snapshot and retained final ACK', 'CRC32C and complete byte read-back passed for every payload', 'default Gateway Meta route excluded follower', 'all handles closed before final status; stopped raw namespace digest including xattrs matched']
        report['success'] = True
    except BaseException as error:
        report['error'], report['traceback'] = repr(error), traceback.format_exc()
    finally:
        # Reverse startup order, with Home explicitly stopped before Data.
        homes = [item for item in processes if item['name'] == 'home']
        others = [item for item in reversed(processes) if item['name'] != 'home']
        for item in homes + others:
            try:
                stop(item)
            except Exception as error:
                report['cleanup_errors'].append({'process': item['name'], 'error': repr(error), 'unverified_remote_cleanup': item['remote'] and not item['evidence'].get('stopped', False)})
                if item['remote']:
                    try:
                        join_ssh_controller(item)
                    except Exception as join_error:
                        report['cleanup_errors'].append({'process': item['name'], 'unverified_remote_cleanup': True, 'controller_join_error': repr(join_error)})
        for log in logs:
            log.close()
        if report['cleanup_errors']:
            report['success'] = False
        report['finished_utc'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
        save()
        print(json.dumps({'success': report['success'], 'report': str(report_path), 'local_root': str(root), 'remote_root': remote_root}), flush=True)
    return 0 if report['success'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
