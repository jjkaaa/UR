from pathlib import Path
import sys,json,os
sys.path.insert(0,str(Path(__file__).parent))
from log_integrity import *
P=Path(__file__).parent.parent;T=P/'tests/checker';T.mkdir()
results=[]
def row(f,n,opens=1,**extra):return dict(path=str(f),bytes=str(n),generated_bytes_at_drain=str(n),errors='0',dropped_before_buffer_bytes='0',unwritten_bytes='0',opens=str(opens),**extra)
def check(name,fn,success):
    try:r=fn()
    except (IntegrityError,FileNotFoundError,ValueError) as ex:
        assert not success,(name,repr(ex));results.append({'case':name,'expected_failure_detected':True,'error':repr(ex)});return
    assert success,name;results.append({'case':name,'PASS':True,'result':r})
f=T/'fresh';f.write_bytes(b'new');check('new file',lambda:validate_row(row(f,3),T,{'start_B':0,'evidence':'exclusive new file'}),True)
f=T/'append';f.write_bytes(b'prior');st=f.stat();baseline={'start_B':st.st_size,'inode':st.st_ino,'device':st.st_dev,'evidence':'independent stat before append'}
with f.open('ab') as out:out.write(b'next')
check('existing append',lambda:validate_row(row(f,4),T,baseline),True)
check('append without baseline',lambda:validate_row(row(f,4),T,None),False)
f=T/'truncate';f.write_bytes(b'oldold');st=f.stat();base={'start_B':6,'evidence':'independent old length'};f.write_bytes(b'new')
check('unapproved truncation',lambda:validate_row(row(f,3),T,base),False)
f=T/'short';f.write_bytes(b'ab');check('missing bytes',lambda:validate_row(row(f,3),T,{'start_B':0,'evidence':'exclusive'}),False)
f=T/'multi';f.write_bytes(b'old');st=f.stat();base={'start_B':3,'inode':st.st_ino,'evidence':'stat before two path-aggregate append writers'}
with f.open('ab') as a,f.open('ab') as b:a.write(b'aa');b.write(b'bbb')
check('two writers aggregated same-process path counter',lambda:validate_row(row(f,5,2),T,base),True)
check('one writer count cannot cover two writers',lambda:validate_row(row(f,2),T,base),False)
f=T/'bad';f.write_bytes(b'x');r=row(f,1);r['errors']='1';check('write error',lambda:validate_row(r,T,{'start_B':0,'evidence':'exclusive'}),False)
r=row(f,1);del r['unwritten_bytes'];check('missing count',lambda:validate_row(r,T,{'start_B':0,'evidence':'exclusive'}),False)
check('wrong path',lambda:validate_row(row(T/'absent',1),T,{'start_B':0,'evidence':'exclusive'}),False)
f=T/'END';f.write_bytes(b'200\n');contract={'path':str(f),'lifecycle':'counted_close_literal_then_finish_truncates_to_timestamp','source_identity_verified':True,'native_exit':0,'wrapper_exit':0,'begin_ns':100,'end_ns':300,'last_query_end_ns':199}
check('known END finalizer',lambda:validate_row(row(f,25),T,{'start_B':0,'evidence':'exclusive'},contract),True)
check('END cannot be ignored by filename',lambda:validate_row(row(f,25),T,{'start_B':0,'evidence':'exclusive'}),False)
f.write_bytes(b'20x\n');check('malformed END',lambda:validate_row(row(f,25),T,{'start_B':0,'evidence':'exclusive'},contract),False)
f.write_bytes(b'400\n');check('END outside phase',lambda:validate_row(row(f,25),T,{'start_B':0,'evidence':'exclusive'},contract),False)
(P/'receipts/checker-tests.json').write_text(json.dumps({'PASS':True,'cases':results,'index_calls':0},indent=2))
print('checker tests PASS',len(results))
