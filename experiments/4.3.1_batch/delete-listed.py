from pathlib import Path
import json,sys,os
from common import *
assert os.getuid()==1000
manifest=Path(sys.argv[1]);data=json.loads(manifest.read_text());d=manifest.parent.parent;work=d/'work'
assert d.parent==P/'rounds' and (d/'ROUND_PASS.json').is_file()
for row in data['files']:
    f=Path(row['path']);assert f.is_relative_to(work) and not f.is_symlink()
    assert f.stat().st_ino==row['inode'] and f.stat().st_size==row['logical_B'] and f.stat().st_nlink==1
for row in data['files']:Path(row['path']).unlink()
for f in sorted(map(Path,data['directories']),key=lambda f:len(f.parts),reverse=True):f.rmdir()
assert not work.exists()
print(json.dumps({'deleted_files':len(data['files']),'logical_B':sum(x['logical_B'] for x in data['files']),'allocated_B':sum(x['allocated_B'] for x in data['files'])}))
