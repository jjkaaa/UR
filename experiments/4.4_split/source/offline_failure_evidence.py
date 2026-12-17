from pathlib import Path
import json,struct,hashlib,os
P=Path(__file__).resolve().parents[1];W=P/'tests/scan-validation/work'
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def put(n,obj):
 with(P/n).open('x')as f:json.dump(obj,f,indent=2,ensure_ascii=False);f.write('\n')
visibility=W/'query_root.manifest/roots/1/visibility';data=visibility.read_bytes();v,n=struct.unpack_from('<IQ',data);at=12+n;length=struct.unpack_from('<Q',data,at)[0];at+=8;directory=data[at:at+length].decode();at+=length;artifact_hash=struct.unpack_from('<Q',data,at)[0];at+=8
put('evidence/root1-visibility-offline.json',{'source':str(visibility),'SHA256':sha(visibility),'decoder_basis':'QueryRootCandidateCodec::EncodeVisibility/DecodeVisibility, kVersion=1; u32 version,u64 count,bytes[count],u64 path length,path,u64 hash','codec_version':v,'visibility_count':n,'visibility_deleted_marker_count':sum(b==254 for b in data[12:12+n]),'metadata_directory':directory,'metadata_hash':artifact_hash,'all_bytes_consumed':at==len(data),'data_bytes':len(data),'live_native_values_printed_at_failure':False,'scope':'persisted initial root1, not a second index load'})
index=W/'metadataIndex.bin';raw=index.read_bytes();count=struct.unpack_from('<i',raw)[0];result={'path':str(index),'SHA256':sha(index),'count_header':count,'bytes':len(raw),'status':'NOT_DECODED'}
if count==10000 and len(raw)==4+8*(count+1):
 offsets=struct.unpack_from('<'+str(count+1)+'Q',raw,4);body=(W/'metadata.bin').read_bytes();matches=offsets[0]==0 and offsets[-1]==len(body)and all(offsets[i]<=offsets[i+1]and body[offsets[i]:offsets[i+1]]==str(i).encode()for i in range(count));result.update(status='PASS_OFFLINE_LEGACY_TAGS'if matches else 'MISMATCH',source_ID_tag_count=10000,all_decimal_source_ID_tags_match=matches,body_SHA256=hashlib.sha256(body).hexdigest(),scope='legacy metadata files only, not QueryRoot metadata binding validation')
put('evidence/legacy-metadata-offline.json',result)
rows=[json.loads(line)for line in(P/'logs/whole-run-resources.jsonl').read_text().splitlines()]
def kv(text):return {k:int(v)for k,v in (line.split()for line in text.splitlines())}
stage=json.loads((P/'tests/scan-validation/receipts/scan-validation-sampling.json').read_text());before=stage['io_before'];after=stage['io_after'];devices={}
for d,val in(after.get('devices')or{}).items():
 b=(before.get('devices')or{}).get(d);devices[d]={'before':b,'after':val,'delta':{k:val[k]-b[k]for k in val}if b else None,'status':'COMPLETE_BOUNDARY_DELTA'if b else 'NO_BASELINE'}
e0=kv(stage['memory_events_before']);e1=kv(stage['memory_events_after']);mem={'sample_count':len(rows),'cgroup_memory_peak_B':max(int(r['memory.peak'])for r in rows),'sampled_memory_current_peak_B':max(int(r['memory.current'])for r in rows),'sampled_anon_peak_B':max(kv(r['memory.stat']).get('anon',0)for r in rows),'sampled_file_peak_B':max(kv(r['memory.stat']).get('file',0)for r in rows),'minimum_sampled_free_B':min(r['free']for r in rows),'OOM_delta':{k:e1[k]-e0.get(k,0)for k in e1 if k.startswith('oom')},'scan_monitor_samples':stage['generated'],'phase_device_IO':devices,'IO_scope':'shared dedicated slice stage-before/after boundaries; includes concurrent controller/logging and delayed copy writeback, not isolated native scanner IO','native_PID_IO':'not collected; never substitute bwrap/Python IO','limits_runtime_verified':True,'business_runs_started':0,'update_calls':0,'real_Split_calls':0}
put('reports/preflight-and-failed-scan-resources.json',mem)
manifest={str(p.relative_to(W)):{'bytes':p.stat().st_size,'allocated_B':p.stat().st_blocks*512,'inode':p.stat().st_ino,'nlink':p.stat().st_nlink,'symlink':p.is_symlink()}for p in W.rglob('*')if p.is_file()};put('evidence/failed-work-file-inventory.json',manifest)
put('evidence/frozen-code-postcheck.json',{'all_frozen_paths_unchanged':all(Path(p).exists()and sha(Path(p))==h for p,h in json.loads((P/'freeze.json').read_text()).items()),'new_after_failure_audit_script_is_separate_evidence':True})
free=os.statvfs(P);put('receipts/final-free-space.json',{'free_B':free.f_bavail*free.f_frsize,'guard_B':30000000000,'after_guard_B':free.f_bavail*free.f_frsize-30000000000})
print('root1 visibility',n,'metadata path',repr(directory),'hash',artifact_hash,'legacy tags',result['status'],'memory peak',mem['cgroup_memory_peak_B'],'IO',devices)
