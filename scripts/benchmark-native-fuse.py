#!/usr/bin/env python3
"""Benchmark fresh Local or existing native-SPDK storage through kernel FUSE.

No service startup, device formatting, driver changes or global cache eviction.
Only this process's fresh mount and foreground child are stopped on exit.
"""
import argparse,pathlib,subprocess,json,time,os,hashlib,socket,struct,posixpath
p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--output',type=pathlib.Path,required=True,help='new nonexistent directory, normally below /data1')
p.add_argument('--binary',type=pathlib.Path,default=pathlib.Path(__file__).resolve().parents[1]/'bin/compactfs')
p.add_argument('--sdk-binary',type=pathlib.Path,help='optional benchmark-native-mount.go build; uses the public SDK and owned native namespaces')
p.add_argument('--spdk-socket',dest='socket',help='existing native service; omitted selects Local in output/backend')
p.add_argument('--spdk-prefix',default='',help='private native namespace, required with --sdk-binary')
p.add_argument('--spdk-expected-identity',default='',help='pinned native identity, required with --sdk-binary')
p.add_argument('--array-shared-members',type=int,default=0,help='logical Prefix members sharing the SDK native service; not independent SPDK leaves')
p.add_argument('--jobs',type=int,default=32)
p.add_argument('--gib',type=int,default=64)
p.add_argument('--read-cache-mib',type=int,default=0)
p.add_argument('--read-workers',type=int,default=32)
p.add_argument('--spdk-rpc',type=pathlib.Path,help='optional owned SPDK RPC Unix socket for read-only bdev counters')
p.add_argument('--spdk-max-conns',type=int,default=64,help='connection limit per SPDK leaf, including Array members')
p.add_argument('--array-spdk-socket',action='append',default=[],metavar='PATH',help='repeatable independent SPDK object socket for a fresh Array; excludes --array-member and --spdk-socket')
p.add_argument('--array-spdk-rpc',action='append',default=[],type=pathlib.Path,metavar='PATH',help='repeatable RPC socket for read-only counters of every Array SPDK service')
p.add_argument('--array-member',action='append',default=[],metavar='PATH',help='repeatable independent Local directory for a fresh Array backend; omit for a single Local root')
p.add_argument('--array-level',default='raid0',help='Array level used with --array-member (default raid0)')
p.add_argument('--array-id',default='',help='stable Array identity across rounds; default is the output directory name')
p.add_argument('--array-parallel',type=int,default=8,help='Array member fan-out limit used with --array-member')
p.add_argument('--array-temp',type=pathlib.Path,help='Array spool directory; default is output/array-temp, normally on /data1')
p.add_argument('--seed',type=int,default=None,help='fio seed; omitted uses a fresh dataset to avoid backend dedup between cases')
args=p.parse_args()
if sum(bool(item) for item in (args.array_member,args.array_spdk_socket,args.socket))>1: p.error('--array-member, --array-spdk-socket and --spdk-socket are mutually exclusive')
if len(args.array_member)==1 or len(args.array_spdk_socket)==1: p.error('Array needs at least two independent members')
if args.array_spdk_rpc and len(args.array_spdk_rpc)!=len(args.array_spdk_socket):p.error('--array-spdk-rpc must provide one RPC socket per Array SPDK member')
if not 1<=args.spdk_max_conns<=1024:p.error('--spdk-max-conns must be 1..1024')
if args.array_shared_members and not 2<=args.array_shared_members<=256:p.error('--array-shared-members must be zero or 2..256')
if args.sdk_binary and (not args.socket or not args.spdk_prefix or not args.spdk_expected_identity):p.error('--sdk-binary needs --spdk-socket, --spdk-prefix and --spdk-expected-identity')
if (args.spdk_prefix or args.array_shared_members) and not args.sdk_binary:p.error('native namespaces/shared members require --sdk-binary')
if args.sdk_binary and (posixpath.normpath(args.spdk_prefix)!=args.spdk_prefix or args.spdk_prefix.startswith('/') or args.spdk_prefix in ('.','..') or args.spdk_prefix.startswith('../')):p.error('--spdk-prefix must be a clean relative private namespace')
requested_prefix=args.spdk_prefix
namespace_nonce=os.urandom(16).hex() if args.sdk_binary else ''
if args.sdk_binary:args.spdk_prefix+='/run-'+namespace_nonce
if args.seed is None:args.seed=int.from_bytes(os.urandom(4),'little')
assert args.jobs>0 and args.gib>0 and args.gib*1024%args.jobs==0 and args.read_cache_mib>=0 and args.read_workers>0
base=args.output.resolve();base.mkdir(mode=0o700)
args.name=base.name
mount=base/'mnt';mount.mkdir();binary=args.binary.resolve(strict=True)
config=base/'config.toml'
array_members=[pathlib.Path(item).resolve() for item in args.array_member]
array_sockets=[pathlib.Path(item).resolve() for item in args.array_spdk_socket]
array_identities=[]
def receive_exact(client,size):
 data=b''
 while len(data)<size:
  part=client.recv(size-len(data))
  if not part:raise RuntimeError('truncated SPDK HELLO')
  data+=part
 return data
for path in array_sockets:
 with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
  client.settimeout(5);client.connect(str(path));client.sendall(struct.pack('!IHHIIQQ',0x43535031,1,0,0,0,0,0))
  magic,op,status,reserved1,reserved2,size,checksum=struct.unpack('!IHHIIQQ',receive_exact(client,32))
  if (magic,op,status,reserved1,reserved2,checksum)!=(0x43535031,1,0,0,0,0) or not 0<size<=512:raise RuntimeError('invalid SPDK HELLO')
  array_identities.append(receive_exact(client,size).decode())
if len(set(array_sockets))!=len(array_sockets) or len(set(array_identities))!=len(array_identities):raise RuntimeError('Array SPDK members must have independent sockets and storage identities')
config_text=''
if array_members or array_sockets:
 temp=(args.array_temp or base/'array-temp').resolve()
 temp.mkdir(mode=0o700,exist_ok=True)
 config_text=f"[storage]\nbackend_type='array'\n[storage.array]\nid={(args.array_id or base.name)!r}\nlevel={args.array_level!r}\nparallel={args.array_parallel}\ntemp_dir={str(temp)!r}\n"
 for index,path in enumerate(array_members):
  config_text+=f"[[storage.array.members]]\nid='member{index}'\ntype='local'\npath={str(path)!r}\n"
 for index,path in enumerate(array_sockets):
  config_text+=f"[[storage.array.members]]\nid='member{index}'\ntype='spdk'\n[storage.array.members.spdk]\nsocket={str(path)!r}\nmax_conns={args.spdk_max_conns}\nexpected_identity={array_identities[index]!r}\n"
config.write_text(config_text)
(base/'owner.json').write_text(json.dumps({'kind':'compactfs-native-fuse-benchmark-v1','pid':os.getpid(),'spdk_prefix':args.spdk_prefix,'namespace_nonce':namespace_nonce})+'\n')
if args.sdk_binary:
 temp=(args.array_temp or base/'array-temp').resolve()
 if args.array_shared_members:temp.mkdir(mode=0o700,exist_ok=True)
 command=[str(args.sdk_binary.resolve(strict=True)),'--output',str(base),'--spdk-socket',args.socket,'--spdk-prefix',args.spdk_prefix,'--spdk-expected-identity',args.spdk_expected_identity,'--spdk-max-conns',str(args.spdk_max_conns),'--read-cache-mib',str(args.read_cache_mib),'--read-workers',str(args.read_workers),'--array-shared-members',str(args.array_shared_members),'--array-id',args.array_id or base.name,'--array-level',args.array_level,'--array-temp',str(temp),'--array-parallel',str(args.array_parallel)]
else:
 command=[str(binary),'mount','--foreground','--config',str(config),'--metadata',str(base/'metadata.db'),'--cache','','--writeback=false','--sync-mode','backend','--codec','raw','--chunk-size','4MiB','--workers','32','--write-queue','128','--read-cache-bytes',str(args.read_cache_mib)+'MiB','--read-ahead','0','--read-workers',str(args.read_workers),'--metadata-backup=false','--new-volume']
 if args.socket:
  command+=['--backend-type','spdk','--spdk-socket',args.socket,'--spdk-max-conns',str(args.spdk_max_conns)]
  if args.spdk_expected_identity:command+=['--spdk-expected-identity',args.spdk_expected_identity]
 elif array_members or array_sockets: command+=['--backend-type','array']
 else: command+=['--backend',str(base/'backend')]
 command+=[str(mount)]
(base/'mount-command.json').write_text(json.dumps(command,indent=2)+'\n')
report={'command':command,'argv':os.sys.argv,'binary_sha256':hashlib.sha256(pathlib.Path(command[0]).read_bytes()).hexdigest(),'logical_bytes':args.gib*2**30,'jobs':args.jobs,'read_workers':args.read_workers,'fio_seed':args.seed,'profile':False,'codec':'raw','chunk_bytes':4*2**20,'raw_cache':False,'encoded_cache':False,'decoded_cache_mib':args.read_cache_mib,'sync_boundary':'each file fsync waits for backend and metadata; fio end_fsync=1','cases':{}}
if args.sdk_binary:
 report['sdk']={'binary':command[0],'stats_cli':str(binary),'stats_cli_sha256':hashlib.sha256(binary.read_bytes()).hexdigest(),'spdk_prefix':args.spdk_prefix,'requested_prefix_root':requested_prefix,'native_identity':args.spdk_expected_identity,'shared_max_conns':args.spdk_max_conns}
 if args.array_shared_members:report['shared_array']={'id':args.array_id or base.name,'level':args.array_level,'parallel':args.array_parallel,'spool_dir':str(temp),'prefixes':[args.spdk_prefix+'/member'+str(i) for i in range(args.array_shared_members)],'topology':'logical namespaces sharing one native service and failure domain; not independent SPDK leaves'}
report['daemon_cpu_ticks_per_second']=os.sysconf('SC_CLK_TCK')
if array_members or array_sockets: report['array']={'id':args.array_id or base.name,'level':args.array_level,'parallel':args.array_parallel,'member_type':'spdk' if array_sockets else 'local','members':[str(path) for path in (array_sockets or array_members)],'storage_identities':array_identities,'spool_dir':str(temp)}
report['metric_scope']={
 'daemon_cpu':'FUSE mount process user + system CPU ticks around fio; excludes fio and SPDK service',
 'daemon_peak_rss':'/proc VmHWM sampled after fio; peak since this phase mount started, including startup',
 'fio_completion_p99':'fio clat for 1MiB data I/O; excludes separate fsync, submission and whole-run wall time',
}
proc=None;log=None

def save(): (base/'report.json').write_text(json.dumps(report,indent=2)+'\n')
def start():
 global proc,log
 log=(base/'mount.log').open('a');proc=subprocess.Popen(command,stdout=log,stderr=log)
 until=time.monotonic()+30
 while not os.path.ismount(mount):
  if proc.poll() is not None: raise RuntimeError('mount exited '+str(proc.returncode))
  if time.monotonic()>until: raise TimeoutError('mount timeout')
  time.sleep(.05)
 report['mount_pid']=proc.pid
 if args.array_shared_members:
  report['backend']='array-shared-spdk'
 elif args.socket:
  report['backend']='spdk'
 elif array_members or array_sockets:
  report['backend']='array'
 else: report['backend']='local'

def stop():
 global proc,log
 if proc is None:return
 if os.path.ismount(mount): subprocess.run(['fusermount3','-u',str(mount)],check=True,timeout=60)
 try: proc.wait(timeout=60)
 except subprocess.TimeoutExpired: proc.terminate();proc.wait(timeout=15)
 if log:log.close()
 if proc.returncode!=0:raise RuntimeError('owned mount exit '+str(proc.returncode))
 proc=None

def stats():return json.loads(subprocess.check_output([str(binary),'stat','--json',str(mount)],text=True,timeout=15))

def daemon_usage(pid):
 root=pathlib.Path('/proc')/str(pid)
 fields=(root/'stat').read_text().rsplit(') ',1)[1].split() # starts at stat field 3
 status=dict(line.split(':',1) for line in (root/'status').read_text().splitlines() if ':' in line)
 return {'pid':pid,'user_ticks':int(fields[11]),'system_ticks':int(fields[12]),'peak_rss_kib':int(status['VmHWM'].split()[0])}

def native_rpc_stats(path):
 with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
  client.settimeout(10);client.connect(str(path))
  client.sendall(json.dumps({'jsonrpc':'2.0','id':1,'method':'bdev_get_iostat'}).encode()+b'\n')
  data=b''
  while len(data)<2**20:
   part=client.recv(65536)
   if not part:raise RuntimeError('truncated SPDK iostat response')
   data+=part
   try:response=json.loads(data)
   except json.JSONDecodeError:continue
   if 'error' in response:raise RuntimeError(response['error'])
   return response['result']
  raise RuntimeError('SPDK iostat response too large')

def native_stats():
 if args.array_spdk_rpc:return {str(path):native_rpc_stats(path) for path in args.array_spdk_rpc}
 if args.spdk_rpc:return native_rpc_stats(args.spdk_rpc)
 return None

def phase(mode):
 nativebefore=native_stats();before=stats();diskbefore=pathlib.Path('/proc/diskstats').read_text()
 fio=['fio','--name=dataset','--directory='+str(mount),'--filename_format=data.$jobnum','--size='+str(args.gib*1024//args.jobs)+'M','--numjobs='+str(args.jobs),'--ioengine=libaio','--iodepth=4','--direct=1','--thread=1','--bs=1M','--group_reporting=1','--randseed='+str(args.seed),'--refill_buffers=1','--scramble_buffers=1','--buffer_compress_percentage=0','--verify=crc32c','--verify_interval=1M','--verify_fatal=1','--verify_state_save=0','--verify_state_load=0','--output-format=json','--output='+str(base/(mode+'.fio.json')),'--aux-path='+str(base)]
 if mode=='write':fio+=['--rw=write','--do_verify=0','--end_fsync=1']
 else:fio+=['--rw=read','--verify_only=1','--do_verify=1','--allow_file_create=0']
 (base/(mode+'.command.json')).write_text(json.dumps(fio,indent=2)+'\n')
 usagebefore=daemon_usage(proc.pid)
 started=time.monotonic()
 with (base/(mode+'.log')).open('w') as f: result=subprocess.run(fio,stdout=f,stderr=subprocess.STDOUT,timeout=900)
 elapsed=time.monotonic()-started
 if result.returncode:raise RuntimeError('fio '+mode+' failed '+str(result.returncode))
 usageafter=daemon_usage(proc.pid)
 d=json.loads((base/(mode+'.fio.json')).read_text());assert all(j['error']==0 for j in d['jobs']);j=d['jobs'][0];io=j['write' if mode=='write' else 'read'];assert io['io_bytes']==args.gib*2**30
 after=stats();item={'native_bdev_before':nativebefore,'native_bdev_after':native_stats(),'wall_seconds':elapsed,'wall_mib_s':args.gib*1024/elapsed,'fio_mib_s':io['bw_bytes']/2**20,'before':before,'after':after,'diskstats_before':diskbefore,'diskstats_after':pathlib.Path('/proc/diskstats').read_text()}
 ticks=sum(usageafter[k]-usagebefore[k] for k in ('user_ticks','system_ticks'))
 cpu=ticks/report['daemon_cpu_ticks_per_second']
 p99=io.get('clat_ns',{}).get('percentile',{}).get('99.000000')
 item.update(daemon_process_before=usagebefore,daemon_process_after=usageafter,
             daemon_cpu_seconds=cpu,daemon_cpu_seconds_per_gib=cpu/(io['io_bytes']/2**30),
             daemon_peak_rss_kib=usageafter['peak_rss_kib'],fio_completion_p99_ms=None if p99 is None else p99/1e6)
 assert after['queue_pending_jobs']==0 and after['queue_errors']==0,after
 assert after['cache_put_operations']==0 and after['cache_get_operations']==0,'unexpected encoded cache active'
 for k in ['backend_put_errors','backend_get_errors','decode_errors','encode_errors']:assert after[k]==0,(k,after[k])
 if mode=='write':
  assert after['backend_put_operations']-before['backend_put_operations']==args.gib*256,'unexpected deduplication: use a fresh dataset seed'
  assert after['backend_put_bytes']-before['backend_put_bytes']==args.gib*2**30,'unexpected stored bytes for raw dataset'
 report['cases'][mode]=item;save();print(args.name,mode,item['wall_mib_s'],'MiB/s',flush=True)
try:
 start();phase('write');stop()
 if not args.socket and not array_sockets:
  for root in (array_members or [base/'backend']):
   for file in root.rglob('*'):
    if file.is_file():
     fd=os.open(file,os.O_RDONLY)
     try:os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED)
     finally:os.close(fd)
 start();phase('read');stop();report['verified']=True;save()
finally:
 stop();save()
