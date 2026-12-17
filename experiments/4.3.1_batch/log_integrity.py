"""Strict path-aggregate byte audit; the known END finalizer has a separate contract.

No length is inferred by subtracting writer counts from the final length.
Callers supply an independently observed baseline or evidence of exclusive creation.
"""
from pathlib import Path
import csv,re
class IntegrityError(RuntimeError):pass
FIELDS=('bytes','generated_bytes_at_drain','errors','dropped_before_buffer_bytes','unwritten_bytes','opens')
def validate_row(row,cwd,baseline,end_contract=None):
    raw=row['path'];path=Path(raw);path=path if path.is_absolute() else Path(cwd)/path
    resolved=path.resolve(strict=True);st=resolved.stat()
    if path.is_symlink():raise IntegrityError('unexpected symbolic link '+str(path))
    for name in FIELDS:
        if name not in row:raise IntegrityError('missing counter '+name+' path='+raw)
    count={k:int(row[k]) for k in FIELDS}
    if any(v<0 for v in count.values()):raise IntegrityError('negative counter '+raw)
    if count['errors'] or count['dropped_before_buffer_bytes'] or count['unwritten_bytes'] or count['generated_bytes_at_drain']!=count['bytes']:
        raise IntegrityError('write/loss counters failed path='+raw+' counters='+repr(count))
    if baseline is None or 'start_B' not in baseline or not baseline.get('evidence'):
        raise IntegrityError('independent start-length evidence missing path='+raw)
    start=int(baseline['start_B']);expected=start+count['bytes'];difference=st.st_size-expected
    for key,actual in [('inode',st.st_ino),('device',st.st_dev)]:
        if key in baseline and baseline[key]!=actual:raise IntegrityError('file identity changed '+key+' path='+raw)
    result={'path':str(resolved),'start_B':start,'end_B':st.st_size,'writer_B':count['bytes'],'expected_B':expected,'difference_B':difference,'mode':'path_aggregate_writes','baseline_evidence':baseline['evidence']}
    if end_contract is not None:
        # This is not a generic exemption for END. Bind the exact source-proven lifecycle,
        # successful native/wrapper receipt, expected old literal, and timestamp interval.
        if resolved!=Path(end_contract['path']).resolve() or resolved.name!='END':raise IntegrityError('wrong END contract path '+raw)
        if end_contract.get('lifecycle')!='counted_close_literal_then_finish_truncates_to_timestamp':raise IntegrityError('unproved END lifecycle '+raw)
        if not end_contract.get('source_identity_verified') or end_contract.get('native_exit')!=0 or end_contract.get('wrapper_exit')!=0:
            raise IntegrityError('END producer identity or lifecycle exit missing '+raw)
        literal=b'independent normal close\n'
        if start!=0 or count['opens']!=1 or count['bytes']!=len(literal):raise IntegrityError('END counted literal mismatch '+raw)
        data=resolved.read_bytes()
        if re.fullmatch(rb'[1-9][0-9]*\n',data) is None:raise IntegrityError('invalid final END timestamp '+raw)
        timestamp=int(data)
        if not int(end_contract['begin_ns'])<=timestamp<=int(end_contract['end_ns']):raise IntegrityError('END outside native lifecycle '+raw)
        if timestamp<int(end_contract['last_query_end_ns']):raise IntegrityError('END precedes last query '+raw)
        result.update(mode='validated_two_producer_completion_marker',counted_literal_B=len(literal),finalizer_timestamp_ns=timestamp,finalizer_B=len(data),replacement_delta_B=len(data)-len(literal),counter_domain='buffered counted literal only; finalizer std::ofstream is uncounted',expected_B=len(data),difference_B=0,original_counter_length_difference_B=difference)
    elif difference:
        raise IntegrityError('length mismatch path={} resolved={} start={} writer={} expected={} actual={} difference={:+d}'.format(raw,resolved,start,count['bytes'],expected,st.st_size,difference))
    return result
def validate_statistics(stats,cwd,baseline_for,end_contract=None):
    results=[];seen=set()
    with Path(stats).open() as f:
        for row in csv.DictReader(f,delimiter='\t'):
            raw=Path(row['path']);path=raw if raw.is_absolute() else Path(cwd)/raw;path=path.resolve(strict=True)
            if path in seen:raise IntegrityError('duplicate path counter rows '+str(path))
            seen.add(path)
            contract=end_contract if end_contract is not None and path==Path(end_contract['path']).resolve() else None
            results.append(validate_row(row,cwd,baseline_for(path),contract))
    return results
