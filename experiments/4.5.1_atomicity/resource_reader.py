from pathlib import Path
import time
def metric(path):
 p=Path(path);r={'path':str(p),'ns':time.monotonic_ns()}
 try:r.update(status='AVAILABLE',value=p.read_text(),reason=None)
 except OSError as e:r.update(status='NA',value=None,reason={'type':type(e).__name__,'errno':e.errno,'filename':e.filename,'message':str(e)})
 return r
