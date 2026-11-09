#!/usr/bin/env python3
"""Owned-process two-Meta/RF3/FUSE failover regression on an isolated directory."""
import argparse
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
import urllib.error
import urllib.request


def free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary', default='bin/compactfs')
    parser.add_argument('--work-root', default='/data1')
    parser.add_argument('--mib', type=int, default=4)
    parser.add_argument('--report')
    args = parser.parse_args()
    if args.mib < 1:
        parser.error('--mib must be positive')
    binary = str(Path(args.binary).resolve())
    root = Path(tempfile.mkdtemp(prefix='compactfs-ha-regression-', dir=args.work_root))
    (root / 'owner').write_text('verify-cluster-ha.py\n')
    (root / 'empty.toml').write_text('')
    report = {'root': str(root), 'binary': binary,
              'binary_blake2b': hashlib.blake2b(Path(binary).read_bytes()).hexdigest(),
              'topology': 'loopback, 2 synchronous Meta + RF3 Data + Gateway + FUSE',
              'codec': 'raw', 'chunk_bytes': 1048576, 'data_route': 'direct',
              'sync_boundary': 'RF3 objects + both Meta journals and applied native databases',
              'checks': [], 'measurements': {}}
    processes, mounts, logs = [], [], []

    def step(value):
        print(time.strftime('%H:%M:%S'), value, flush=True)

    def run(argv, timeout=40, check=True):
        result = subprocess.run([binary] + [str(x) for x in argv], capture_output=True,
                                text=True, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError('command failed: ' + ' '.join(str(x) for x in argv[:3]) + '\n' + result.stderr)
        return result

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
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)

    def status(url, path='/healthz'):
        try:
            response = urllib.request.urlopen(url + path, timeout=1)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            data = response.read()
            return response.status, json.loads(data) if path == '/replicaz' else data

    def ready(url, proc, replica=False):
        until = time.monotonic() + 40
        while time.monotonic() < until:
            if proc.poll() is not None:
                raise RuntimeError('service exited; logs: ' + str(root))
            try:
                code, state = status(url, '/replicaz' if replica else '/healthz')
                if code == 200:
                    return state
            except (OSError, ValueError):
                pass
            time.sleep(0.05)
        raise RuntimeError('readiness timeout: ' + url)

    def mounted(point):
        for line in Path('/proc/self/mountinfo').read_text().splitlines():
            value = re.sub(r'\\([0-7]{3})', lambda match: chr(int(match.group(1), 8)), line.split()[4])
            if value == str(point.resolve()):
                return True
        return False

    def mount(name, url):
        point = root / name
        point.mkdir()
        proc = start(name, ['mount', '--foreground', '-c', root / 'empty.toml', '--server', url,
                            '--cluster-credentials', root / 'credentials/client.json', '--data-route', 'direct', point])
        mounts.append((point, proc))
        until = time.monotonic() + 30
        while time.monotonic() < until:
            if proc.poll() is not None:
                raise RuntimeError('mount exited: ' + str(root / (name + '.log')))
            if mounted(point):
                return point
            time.sleep(0.05)
        raise RuntimeError('mount timeout: ' + name)

    def unmount_all():
        for point, proc in reversed(mounts):
            if mounted(point):
                subprocess.run(['fusermount3', '-u', str(point)], capture_output=True, check=True, timeout=15)
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                stop(proc)
                raise RuntimeError('mount process did not exit: ' + str(point))
        mounts.clear()

    def workload(code, *values):
        result = subprocess.run(['python3', '-c', code] + [str(x) for x in values], capture_output=True,
                                text=True, timeout=40)
        if result.returncode:
            raise RuntimeError('FUSE workload failed: ' + result.stderr)
        return result.stdout

    def meta_args(config, url, directory):
        return ['server', 'meta', '-c', root / 'empty.toml', '--cluster-config', config,
                '--listen', url.removeprefix('http://'), '--metadata', directory / 'namespace.db',
                '--cluster-index', directory / 'placement.db', '--authority-directory', directory / 'authority',
                '--cache', '', '--writeback=false', '--metadata-backup=false', '--codec', 'raw',
                '--worker-mode', 'local', '--chunk-size', '1MiB', '--read-cache-bytes', '0',
                '--read-ahead', '0', '--sync-mode', 'backend']

    try:
        a_url, b_url, gateway_url = ['http://127.0.0.1:' + str(free_port()) for _ in range(3)]
        run(['server', 'init', '--directory', root / 'credentials', '--meta-server', gateway_url,
             '--standby-server', b_url, '--data-nodes', '3', '--compute-nodes', '0'])
        a_cfg, b_cfg = root / 'credentials/meta-a.json', root / 'credentials/meta-b.json'
        a_args = meta_args(a_cfg, a_url, root / 'meta-a')
        b_args = meta_args(b_cfg, b_url, root / 'meta-b')
        gateway_args = lambda upstream: ['server', 'gateway', '--listen', gateway_url.removeprefix('http://'), '--upstream', upstream]
        gateway = start('gateway-a', gateway_args(a_url))
        a = start('meta-a', a_args)
        b = start('meta-b', b_args)
        nodes = []
        for i in range(1, 4):
            endpoint = 'http://127.0.0.1:' + str(free_port())
            argv = ['server', 'data', '--cluster-config', root / f'credentials/data-{i}.json',
                    '--listen', endpoint.removeprefix('http://'), '--advertise', endpoint,
                    '--directory', root / f'data-{i}', '--heartbeat', '200ms']
            nodes.append(start(f'data-{i}', argv))
        step('waiting for both Meta and RF3 Data')
        ready(a_url, a)
        ready(b_url, b, replica=True)
        assert status(b_url)[0] == 503, 'standby served clients'
        report['checks'].append('standby only serves replication; client health remains unavailable')
        payload = root / 'expected'
        payload.write_bytes(random.Random(90211).randbytes(args.mib * 1048576))
        point = mount('mount-before', gateway_url)
        start_time = time.monotonic()
        workload('import os,sys; data=open(sys.argv[2],"rb").read(); f=open(sys.argv[1]+"/confirmed","wb",buffering=0); assert f.write(data)==len(data); os.fsync(f.fileno()); f.close()', point, payload)
        report['measurements']['confirmed_write_seconds'] = time.monotonic() - start_time
        workload('import sys; assert open(sys.argv[1]+"/confirmed","rb").read()==open(sys.argv[2],"rb").read()', point, payload)
        before = status(a_url, '/replicaz')[1]
        follower = status(b_url, '/replicaz')[1]
        assert before['committed'] == follower['committed'] == follower['applied']
        assert before['head_hash'] == follower['head_hash']
        report['initial_sequence'] = before['committed']
        report['checks'].append('confirmed FUSE write/read matches common committed/applied hash prefix on both Meta')
        unmount_all()
        stop(a, signal.SIGKILL)
        assert status(b_url)[0] == 503, 'standby automatically promoted'
        stop(b)
        stop(gateway)
        step('primary killed; execute local owned-process fencer and manual promotion')
        fencer = root / 'fence-owned-process.py'
        fencer.write_text('#!/usr/bin/env python3\nimport os,sys,pathlib\npid=int(sys.argv[1]); root=pathlib.Path(sys.argv[2]); assert (root/"owner").read_text()=="verify-cluster-ha.py\\n"\ntry: os.kill(pid,0)\nexcept ProcessLookupError: pass\nelse: raise SystemExit("owned old-primary process still alive")\n(root/"fence-executed").write_text(str(pid)+" fenced\\n")\n')
        fencer.chmod(0o700)
        promote = ['server', 'promote', '-c', root / 'empty.toml', '--cluster-config', b_cfg,
                   '--metadata', root / 'meta-b/namespace.db', '--cluster-index', root / 'meta-b/placement.db',
                   '--authority-directory', root / 'meta-b/authority', '--fence-command', json.dumps([str(fencer), str(a.pid), str(root)]),
                   '--replacement-config', a_cfg, '--replacement-directory', root / 'replacement-a',
                   '--promoted-server', b_url, '--peer', a_url, '--cache', '', '--metadata-backup=false',
                   '--codec', 'raw', '--worker-mode', 'local']
        rejected = run(['server', 'promote', '--cluster-config', b_cfg], check=False)
        assert rejected.returncode != 0
        promotion = run(promote)
        (root / 'promotion.stdout').write_text(promotion.stdout)
        assert (root / 'fence-executed').exists()
        new_cfg = json.loads(b_cfg.read_text())
        replacement_cfg = root / 'replacement-a/meta.json'
        other_cfg = json.loads(replacement_cfg.read_text())
        assert new_cfg['auth_epoch'] == 2 == other_cfg['auth_epoch']
        assert new_cfg['incarnation'] == other_cfg['incarnation']
        assert other_cfg['authority_role'] == 'follower'
        report['checks'].append('promotion refuses absent fence/identity, executes auditable owned-process fencer, emits scoped replacement config')
        gateway = start('gateway-b', gateway_args(b_url))
        b = start('meta-b-promoted', b_args)
        time.sleep(1)
        assert b.poll() is None
        assert status(b_url)[0] == 503, 'promotion activated without replacement standby'
        step('replacement standby rebuilds from the retained common WAL')
        replacement_args = meta_args(replacement_cfg, a_url, root / 'replacement-a')
        a = start('replacement-a', replacement_args)
        ready(b_url, b)
        follower = ready(a_url, a, replica=True)
        promoted = status(b_url, '/replicaz')[1]
        assert follower['committed'] == promoted['committed'] == follower['applied']
        assert follower['head_hash'] == promoted['head_hash']
        for i in range(1, 4):
            gate = json.loads((root / f'data-{i}/authority-gate.json').read_text())
            assert gate['epoch'] == 2 and gate['incarnation'] == new_cfg['incarnation']
        report['checks'].append('missing replacement blocks all service; empty replacement replays complete WAL; all RF3 Data persist new epoch/incarnation')
        point = mount('mount-after', gateway_url)
        workload('import os,sys; p=sys.argv[1]; data=open(sys.argv[2],"rb").read(); assert open(p+"/confirmed","rb").read()==data; f=open(p+"/after","wb",buffering=0); assert f.write(data[::-1])==len(data); os.fsync(f.fileno()); f.close(); os.rename(p+"/after",p+"/after-renamed"); assert open(p+"/after-renamed","rb").read()==data[::-1]', point, payload)
        unmount_all()
        after = status(b_url, '/replicaz')[1]
        report['post_promotion_sequence'] = after['committed']
        assert after['committed'] > before['committed']
        step('restart new primary and read from a fresh client')
        stop(b, signal.SIGKILL)
        assert status(a_url)[0] == 503
        b = start('meta-b-restarted', b_args)
        ready(b_url, b)
        point = mount('mount-restarted', gateway_url)
        workload('import sys; p=sys.argv[1]; data=open(sys.argv[2],"rb").read(); assert open(p+"/confirmed","rb").read()==data; assert open(p+"/after-renamed","rb").read()==data[::-1]', point, payload)
        report['checks'].append('fresh FUSE client reads old confirmed bytes and confirms new write/rename; new primary SIGKILL/restart preserves both')
        report['dataset_bytes'] = payload.stat().st_size
        report['dataset_blake2b'] = hashlib.blake2b(payload.read_bytes()).hexdigest()
        report['success'] = True
        step('all two-Meta checks passed')
    except Exception as error:
        report['success'] = False
        report['error'] = repr(error)
        step('failed: ' + repr(error))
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
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == '__main__':
    main()
