from pathlib import Path
import hashlib,zipfile,json,csv
P=Path(__file__).resolve().parent;R=P.parent;D=P/'delivery';h=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
log=(R/'experiment_logs/20260728/实验总日志.md').read_text();(D/'authority984.md').write_text('## §984 '+log.split('## §984 ',1)[1])
for row in csv.DictReader((D/'evidence-index.csv').open()):assert h(Path(row['source_path']))==row['SHA256'],row['source_path']
files=sorted(f for f in D.rglob('*')if f.is_file()and '__pycache__'not in f.parts and f.name not in ['SHA256SUMS','core-evidence984.zip','core-evidence984.zip.sha256'])
(D/'SHA256SUMS').write_text(''.join(h(f)+'  '+str(f.relative_to(D))+'\n'for f in files))
with zipfile.ZipFile(D/'core-evidence984.zip','w',zipfile.ZIP_DEFLATED)as z:
 for f in files+[D/'SHA256SUMS']:z.write(f,str(f.relative_to(D)))
(D/'core-evidence984.zip.sha256').write_text(h(D/'core-evidence984.zip')+'  core-evidence984.zip\n')
print('unified partial package ready', (D/'core-evidence984.zip').stat().st_size)
