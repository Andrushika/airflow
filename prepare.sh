set -e; n=$1; D=/store/envs/$n; mkdir -p $D/up $D/work; export UV_CACHE_DIR=/store/cache
mount -t overlay overlay -o lowerdir=/usr/local,upperdir=$D/up,workdir=$D/work$X /usr/local
uv pip uninstall --system toml -q; uv pip install --system -q requests==2.32.3; cd /; umount -l /usr/local
/usr/bin/env python3 - $D/up <<'Y'
import os,sys,filecmp
up=sys.argv[1]+"/lib/python3.11/site-packages/"; n=0
for a in os.listdir("/store/cache/archive-v0"):
    b="/store/cache/archive-v0/"+a
    for d,_,fs in os.walk(b):
        for f in fs:
            q=os.path.join(d,f); p=up+os.path.relpath(q,b)
            if os.path.isfile(p) and os.stat(p).st_size and filecmp.cmp(p,q,False): os.link(q,p+".l"); os.replace(p+".l",p); n+=1
print("linked",n)
Y
