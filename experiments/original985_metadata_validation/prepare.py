from pathlib import Path
import shutil,difflib
P=Path(__file__).resolve().parent;R=P.parent;B=R/'u1_core_evidence984_20261125';src=B/'source/evidence.cpp';s=src.read_text()
s=s.replace('std::vector<int8_t> initialTruth;','std::vector<int8_t> initialTruth;std::vector<std::string> expectedMetadata;std::string caseDirectory;')
anchor='struct QR{U id,a,b,root;int code;bool targetFound;};'
new=r'''
std::vector<std::string> readExpectedMetadata(const std::string&dataPath,const std::string&indexPath){
 std::ifstream ix(indexPath,std::ios::binary);need(bool(ix),"expected metadata index open");int32_t n=0;ix.read((char*)&n,4);need(n==10000,"expected metadata count");std::vector<uint64_t>offsets(n+1);ix.read((char*)offsets.data(),8*(n+1));need(ix.good()&&ix.peek()==EOF,"expected metadata index shape");std::ifstream data(dataPath,std::ios::binary);need(bool(data),"expected metadata data open");std::vector<char>bytes(offsets.back());data.read(bytes.data(),bytes.size());need(size_t(data.gcount())==bytes.size()&&data.peek()==EOF,"expected metadata data shape");std::vector<std::string>rows;for(int i=0;i<n;i++){need(offsets[i]<=offsets[i+1]&&offsets[i+1]<=bytes.size(),"metadata offsets");rows.emplace_back(bytes.data()+offsets[i],offsets[i+1]-offsets[i]);}return rows;
}
int32_t legacyFileMetadataCount(){std::ifstream f(caseDirectory+"/metadataIndex.bin",std::ios::binary);need(bool(f),"legacy metadata index open");int32_t n=-1;f.read((char*)&n,4);need(f.good()&&n>=0,"legacy metadata header");return n;}
void recordState(const std::string&label){auto root=s->EvidenceSnapshotForTesting();auto bound=root.Metadata();auto*api=s->GetMetadata();int visible=0;for(int i=0;i<root.VisibilityCount();i++)visible+=!root.Deleted(i);std::ofstream f(out+"/"+label+".json");f<<"{\"root\":"<<root.TopologyVersion()<<",\"samples\":"<<s->GetNumSamples()<<",\"logical_visibility_slots\":"<<root.VisibilityCount()<<",\"logical_visible_count\":"<<visible<<",\"root_MetadataState_present\":"<<(bound?"true":"false")<<",\"root_metadata_count\":"<<(bound?std::to_string(bound->Count()):"null")<<",\"root_metadata_status\":\""<<(bound?"bound":"not_bound")<<"\",\"legacy_metadata_file_count\":"<<legacyFileMetadataCount()<<",\"metadata_API_count\":"<<(api?std::to_string(api->Count()):"null")<<",\"metadata_read_path\":\""<<(bound?"recovered_versioned_MetadataState_override":"legacy_metadata_fallback_for_bootstrap")<<"\"}\n";f.flush();need(f.good(),"record metadata state");}
void validateMetadata(int n,U expectedRoot){auto root=s->EvidenceSnapshotForTesting();auto bound=root.Metadata();auto*api=s->GetMetadata();need(api&&api->Available()&&api->Count()==n,"actual metadata API count");std::unique_ptr<MetadataSet>boundData;
 if(bound){need(bound->Count()==n&&s->GetQueryRootMetadataCount()==n&&bound->ArtifactIdentityUnchanged(),"versioned metadata identity/count");boundData=bound->LoadMutable();need(boundData&&boundData->Count()==n,"versioned metadata materialization");}
 else{need(expectedRoot==1&&root.TopologyVersion()==1&&n==10000,"unbound metadata allowed only authenticated bootstrap root1");need(legacyFileMetadataCount()==10000,"bootstrap legacy count");}
 std::ofstream f(out+"/metadata-content.csv");f<<"VID,API_length,expected_length,API_content_match,root_MetadataState_present,bound_content_match\n";
 for(int id=0;id<n;id++){const std::string expected=id<10000?expectedMetadata[id]:std::string();auto actual=api->GetMetadata(id);bool ok=actual.Length()==expected.size()&&(expected.empty()||!memcmp(actual.Data(),expected.data(),expected.size()));bool bok=true;if(boundData){auto b=boundData->GetMetadata(id);bok=b.Length()==expected.size()&&(expected.empty()||!memcmp(b.Data(),expected.data(),expected.size()));}f<<id<<','<<actual.Length()<<','<<expected.size()<<','<<ok<<','<<bool(bound)<<','<<(boundData?(bok?"1":"0"):"")<<'\n';need(ok&&bok,"all metadata content equals clean mother and known empty updates");}
 event("metadata_content_pass","records="+std::to_string(n)+" bound="+std::to_string(bool(bound)));
}
'''
assert s.count(anchor)==1;s=s.replace(anchor,new+'\n'+anchor)
s=s.replace('QueryResult q(data,20,false);','QueryResult q(data,20,id==0);')
a='need(match,"query returned content/distance");if(vid==targetVID'
b='''need(match,"query returned content/distance");if(id==0){auto&meta=q.GetMetadata(k);const std::string expected=vid<10000?expectedMetadata[vid]:std::string();bool mok=meta.Length()==expected.size()&&(expected.empty()||!memcmp(meta.Data(),expected.data(),expected.size()));std::ofstream mf(out+"/query-metadata.csv",std::ios::app);mf<<id<<','<<k<<','<<vid<<','<<meta.Length()<<','<<expected.size()<<','<<mok<<'\\n';need(mok,"query returned metadata bytes");}if(vid==targetVID'''
assert s.count(a)==1;s=s.replace(a,b)
a='need(s->GetNumSamples()==n&&s->GetQueryRootVisibilityCount()==n&&s->GetQueryRootMetadataCount()==n,"count/metadata/visibility");'
b='recordState("validation-state-before");need(s->GetNumSamples()==n&&s->GetQueryRootVisibilityCount()==n,"sample count and committed visibility slots");validateMetadata(n,expectedRoot);'
assert s.count(a)==1;s=s.replace(a,b)
s=s.replace('void setupFiles(){std::ofstream(out+"/query-results.csv")','void setupFiles(){std::ofstream(out+"/query-metadata.csv")<<"query_id,rank,VID,API_length,expected_length,content_match\\n";std::ofstream(out+"/query-results.csv")')
s=s.replace('setupFiles();initialTruth=raw(argv[4],1000000);','setupFiles();caseDirectory=argv[2];const char*md=getenv("U1_EXPECTED_METADATA_DATA");const char*mi=getenv("U1_EXPECTED_METADATA_INDEX");need(md&&mi,"expected metadata input paths");expectedMetadata=readExpectedMetadata(md,mi);initialTruth=raw(argv[4],1000000);')
s=s.replace('event("load_ready","root="+std::to_string(s->GetQueryRootTopologyVersion()));','recordState("load-state");event("load_ready","root="+std::to_string(s->GetQueryRootTopologyVersion()));')
(P/'source/evidence.cpp').write_text(s)
(P/'test-vs984.diff').write_text(''.join(difflib.unified_diff(src.read_text().splitlines(True),s.splitlines(True),fromfile='executed984/evidence.cpp',tofile='metadata-aware985/evidence.cpp')))
for name in ['metadata.bin','metadataIndex.bin']:shutil.copyfile(R/'official_p0_index'/name,P/'inputs'/name)
print('test-only metadata model updated; strict vector/visibility/record scan retained; legacy bootstrap protocol not changed')
