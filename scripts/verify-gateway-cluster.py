#!/usr/bin/env python3
"""Owned processes: peer gateways, independent Auth, RF3 and real FUSE.

This is a same-host functional regression, not a physical multi-host benchmark.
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
import socket
import subprocess
import tempfile
import time
import tomllib
import urllib.request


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
        'codec': 'raw', 'chunk_bytes': 1048576,
        'sync_boundary': 'RF3 objects/descriptors plus local Meta namespace/placement fsync; no Meta standby',
        'checks': [], 'commands': [],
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
            with socket.create_connection(('127.0.0.1', value), timeout=1):
                return True
        wait(connected, 'listener ready ' + str(value), (process,))

    def mounted(point):
        target = str(point.resolve())
        for line in Path('/proc/self/mountinfo').read_text().splitlines():
            actual = re.sub(r'\\([0-7]{3})', lambda match: chr(int(match.group(1), 8)), line.split()[4])
            if actual == target:
                return True
        return False

    def mount(name, url, expect_failure=False, data_route='direct'):
        point = root / name
        point.mkdir()
        process = start(name, ['-gw', url, 'mount', '-c', empty, '--foreground',
                               '--cluster-credentials', root / 'credentials/client.json',
                               '--data-route', data_route, point])
        mounts.append((point, process))
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if process.poll() is not None:
                if expect_failure and process.returncode:
                    return None, process.returncode
                raise RuntimeError('mount exited: ' + name + '; see owned log')
            if mounted(point):
                if expect_failure:
                    raise AssertionError('fresh FUSE client authenticated while Auth was stopped')
                return point, process
            time.sleep(0.05)
        stop(process)
        raise RuntimeError('FUSE mount timeout: ' + name)

    def unmount_all():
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
        if failures:
            raise RuntimeError('owned mount cleanup failed: ' + repr(failures))

    def workload(code, *values):
        result = subprocess.run(['python3', '-c', code] + [str(value) for value in values],
                                capture_output=True, text=True, env=env, timeout=30)
        if result.returncode:
            raise RuntimeError('FUSE workload failed: ' + result.stderr[-2000:])
        return result.stdout.strip()

    try:
        gateway_ports = [port() for _ in range(3)]
        gateways = ['http://127.0.0.1:' + str(value) for value in gateway_ports]
        gateway_args, gateway_processes = [], []
        for i, value in enumerate(gateway_ports):
            argv = ['gw', '-port', value, '--host', '127.0.0.1', '--advertise', gateways[i]]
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

        run(['server', 'init', '--directory', root / 'credentials', '--data-nodes', '3',
             '--compute-nodes', '0', '--meta-server', gateways[0]])
        auth_port, meta_port = port(), port()
        auth_args = ['-gw', gateways[1], 'auth', '-port', auth_port, '--host', '127.0.0.1',
                     '--cluster-config', root / 'credentials/auth.json', '--state', root / 'auth/state.db']
        auth = start('auth', auth_args)
        tcp_ready(auth_port, auth)
        meta_url = 'http://127.0.0.1:' + str(meta_port)
        meta_args = ['-gw', gateways[0], 'server', 'meta', '-c', empty,
                     '--cluster-config', root / 'credentials/meta.json', '--external-auth',
                     '--listen', '127.0.0.1:' + str(meta_port), '--metadata', root / 'meta/namespace.db',
                     '--cluster-index', root / 'meta/placement.db', '--cache', '', '--writeback=false',
                     '--metadata-backup=false', '--codec', 'raw', '--worker-mode', 'local',
                     '--chunk-size', '1MiB', '--read-cache-bytes', '0', '--read-ahead', '0', '--sync-mode', 'backend']
        meta = start('meta', meta_args)
        for i in range(1, 4):
            endpoint = 'http://127.0.0.1:' + str(port())
            start('data-' + str(i), ['server', 'data', '-gw', gateways[2],
                  '--cluster-config', root / ('credentials/data-' + str(i) + '.json'),
                  '--listen', endpoint.removeprefix('http://'), '--advertise', endpoint,
                  '--directory', root / ('data-' + str(i)), '--heartbeat', '200ms'])
        step('wait independent Auth, Meta and all Data through any gateway')
        def all_services():
            expected = {('auth', 'auth'), ('meta', 'meta'), ('data', 'data-1'), ('data', 'data-2'), ('data', 'data-3')}
            return all({(item['kind'], item['id']) for item in discover(url)['services']} == expected for url in gateways)
        wait(all_services, 'service discovery convergence', (auth, meta))
        ready(meta_url, meta)
        report['checks'].append('Auth at B, Meta at A and three Data at C are discoverable at every gateway; Data register through C to Meta at A')

        payload = random.Random(20261109).randbytes(args.mib * 1048576)
        payload_path = root / 'payload'
        payload_path.write_bytes(payload)
        step('mount two real FUSE clients using only global -gw')
        a, _ = mount('mount-c-direct', gateways[2])
        b, _ = mount('mount-b-proxy', gateways[1], data_route='proxy')
        workload('import os,sys; data=open(sys.argv[2],"rb").read(); f=open(sys.argv[1]+"/confirmed","wb",buffering=0); assert f.write(data)==len(data); os.fsync(f.fileno()); f.close()', a, payload_path)
        workload('import sys; assert open(sys.argv[1]+"/confirmed","rb").read()==open(sys.argv[2],"rb").read()', b, payload_path)
        report['checks'].append('two FUSE clients use global -gw without --server; direct write through C and proxy read through B to Data owned by C match after RF3/backend fsync')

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
        workload('import os,sys; f=open(sys.argv[1]+"/after-auth","wb",buffering=0); assert f.write(b"Auth restarted") == 14; os.fsync(f.fileno()); f.close()', a)
        workload('import sys; assert open(sys.argv[1]+"/after-auth","rb").read()==b"Auth restarted"', b)
        report['checks'].append('same Auth state reopens and authorizes new STS; RF3 write/read succeeds after Auth restart')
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
        report['dataset_bytes'] = len(payload)
        report['dataset_blake2b'] = hashlib.blake2b(payload).hexdigest()
        report['gateway_ports'] = gateway_ports
        report['data_object_counts'] = [sum(path.is_file() for path in (root / ('data-' + str(i)) / 'objects/clusterdata/v1/objects').glob('*')) for i in range(1, 4)]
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
