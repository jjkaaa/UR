from pathlib import Path
import errno
import os
import pwd
import time

BOOT = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
REQUIRED = {'rbytes', 'wbytes', 'rios', 'wios'}

def bounded_text(path, limit):
    with Path(path).open('rb') as f:
        data = f.read(limit + 1)
    if len(data) > limit:
        raise ValueError('source exceeds bounded reader capacity')
    return data.decode('ascii')

def error_state(ex):
    if isinstance(ex, PermissionError):
        return 'PERMISSION_DENIED'
    if isinstance(ex, (FileNotFoundError, ProcessLookupError)):
        return 'MISSING_OR_EXITED'
    if isinstance(ex, ValueError):
        return 'INVALID'
    return 'READ_ERROR'

def cgroup_snapshot(cgroup, reader=bounded_text):
    source = Path(cgroup) / 'io.stat'
    result = dict(source=str(source), begin_ns=time.monotonic_ns(),
                  status=None, complete=False, raw=None, devices=None, reason=None)
    try:
        raw = reader(source, 1 << 20)
        result['raw'] = raw
        devices = {}
        for line in raw.splitlines():
            parts = line.split()
            if not parts:
                continue
            device = parts[0]
            pair = device.split(':')
            if len(pair) != 2 or not all(x.isdigit() for x in pair) or device in devices:
                raise ValueError('invalid or duplicate device identity')
            values = {}
            for field in parts[1:]:
                key, value = field.split('=', 1)
                if key in values or not value.isdigit():
                    raise ValueError('invalid or duplicate counter')
                values[key] = int(value)
            if not REQUIRED.issubset(values):
                raise ValueError('required byte/op counters absent')
            devices[device] = values
        result.update(raw=raw, devices=devices, status='AVAILABLE', complete=True)
        if not devices:
            result.update(status='AVAILABLE_EMPTY', complete=False,
                          reason='readable file but no device counters observed; conservative preflight blocks until coverage is demonstrated')
    except (OSError, ValueError, UnicodeError) as ex:
        result.update(status=error_state(ex), reason=dict(type=type(ex).__name__,
                      errno=getattr(ex, 'errno', None), message=str(ex)))
    result['end_ns'] = time.monotonic_ns()
    return result

def cgroup_delta(before, after):
    result = dict(status='INCOMPLETE', complete=False, devices=None, reason=None,
                  before_ns=before['end_ns'], after_ns=after['end_ns'])
    if not before['complete'] or not after['complete']:
        result['reason'] = 'endpoint snapshot unavailable/incomplete'
        return result
    deltas = {}
    for device in sorted(set(before['devices']) | set(after['devices'])):
        a = before['devices'].get(device)
        b = after['devices'].get(device)
        if a is None or b is None:
            deltas[device] = dict(status='DEVICE_ENDPOINT_UNOBSERVED', values=None)
            continue
        if set(a) != set(b) or any(b[key] < a[key] for key in a):
            deltas[device] = dict(status='COUNTER_RESET_OR_SCHEMA_CHANGED', values=None)
            continue
        deltas[device] = dict(status='AVAILABLE', values={k: b[k] - a[k] for k in a})
    result['devices'] = deltas
    if all(x['status'] == 'AVAILABLE' for x in deltas.values()):
        result.update(status='AVAILABLE', complete=True)
    else:
        result['reason'] = 'per-device delta has unobserved endpoint or changed counter; no zero baseline fabricated'
    return result

def identity(pid):
    q = Path('/proc') / str(pid)
    stat = bounded_text(q / 'stat', 1 << 16)
    tail = stat[stat.rfind(')') + 2:].split()
    status = {}
    for line in bounded_text(q / 'status', 1 << 16).splitlines():
        key, value = line.split(':', 1)
        status[key] = value.strip()
    uids = list(map(int, status['Uid'].split()))
    users = []
    for uid in uids:
        try:
            users.append(pwd.getpwuid(uid).pw_name)
        except KeyError:
            users.append(None)
    executable = None
    executable_error = None
    try:
        executable = os.readlink(q / 'exe')
    except OSError as ex:
        executable_error = dict(status=error_state(ex), errno=ex.errno, message=str(ex))
    cmdline = None
    cmdline_error = None
    try:
        with (q / 'cmdline').open('rb') as f:
            command = f.read(65537)
        if len(command) > 65536:
            raise ValueError('cmdline exceeds bounded reader capacity')
        cmdline = command.replace(b'\0', b' ').decode(errors='replace')
    except (OSError, ValueError) as ex:
        cmdline_error = dict(status=error_state(ex), errno=getattr(ex, 'errno', None), message=str(ex))
    return dict(pid=int(pid), boot_id=BOOT, start_ticks=int(tail[19]),
                state=tail[0], uid_real_effective_saved_fs=uids,
                user_real_effective_saved_fs=users,
                cgroup=bounded_text(q / 'cgroup', 1 << 16).strip().split('0::')[-1],
                executable=executable, executable_error=executable_error,
                cmdline=cmdline, cmdline_error=cmdline_error,
                observed_ns=time.monotonic_ns())

def process_snapshot(expected, role, reader=bounded_text, injected=False):
    result = dict(source=f"/proc/{expected['pid']}/io", role=role,
                  is_business_process=(role == 'payload_stub'),
                  included_in_primary_aggregate=False, injected=injected,
                  expected_identity=expected, current_identity=None,
                  status=None, values=None, raw=None, reason=None,
                  begin_ns=time.monotonic_ns())
    try:
        current = identity(expected['pid'])
        result['current_identity'] = current
        if current['boot_id'] != expected['boot_id'] or current['start_ticks'] != expected['start_ticks']:
            result.update(status='PID_REUSED', reason='identity changed; new PID counters not read')
        else:
            raw = reader(Path(result['source']), 1 << 16)
            result['raw'] = raw
            values = {}
            for line in raw.splitlines():
                key, value = line.split(':', 1)
                if key in values or not value.strip().isdigit():
                    raise ValueError('invalid/duplicate process counter')
                values[key] = int(value)
            if not {'read_bytes', 'write_bytes'}.issubset(values):
                raise ValueError('required process counters absent')
            result.update(status='AVAILABLE', values=values, raw=raw)
    except (OSError, ValueError, UnicodeError) as ex:
        state = error_state(ex)
        if state == 'MISSING_OR_EXITED':
            state = 'EXITED_OR_UNOBSERVABLE'
        result.update(status=state, reason=dict(type=type(ex).__name__,
                      errno=getattr(ex, 'errno', None), message=str(ex)))
    result['end_ns'] = time.monotonic_ns()
    return result

def primary_admitted(snapshots):
    return bool(snapshots.get('experiment', {}).get('complete'))

def permission_fixture(path, limit):
    raise PermissionError(errno.EACCES, 'explicit no-business fixture: supplemental PID I/O denied', str(path))
