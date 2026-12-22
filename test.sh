#!/bin/bash
# SPDX-License-Identifier: Apache-2.0
# Can a container lay a per-checkout difference over the packages of its own image? Prints one PASS/FAIL line per question.
IMG=overlay-test; docker volume rm -f overlaytest-store overlaytest-a overlaytest-b >/dev/null 2>&1; docker volume create overlaytest-store >/dev/null; docker volume create overlaytest-a >/dev/null; docker volume create overlaytest-b >/dev/null
ok(){ if [ "$1" = 0 ]; then echo "PASS | $2"; else echo "FAIL | $2 | $3"; fi; }
echo "INFO | $(uname -r) $(uname -m) | $(. /etc/os-release; echo "$PRETTY_NAME") | docker $(docker version -f '{{.Server.Version}}') $(docker info -f '{{.Driver}} {{.SecurityOptions}}')"
MODE=""; try(){ local name=$1; shift; out=$(docker run --rm "$@" -v overlaytest-store:/store $IMG bash -c 'mkdir -p /store/try/up /store/try/work && mount -t overlay overlay -o lowerdir=/usr/local,upperdir=/store/try/up,workdir=/store/try/work'"$X"' /usr/local && touch /usr/local/x && test -e /store/try/up/x; r=$?; umount -l /usr/local 2>/dev/null; rm -rf /store/try; exit $r' 2>&1); r=$?; ok $r "mount with: $name" "$(echo "$out" | tail -1)"; return $r; }
X=${MOUNT_EXTRA:-}
try "no extra permission"
try "SYS_ADMIN" --cap-add SYS_ADMIN && MODE="--cap-add SYS_ADMIN"
try "SYS_ADMIN + apparmor=unconfined" --cap-add SYS_ADMIN --security-opt apparmor=unconfined && MODE="${MODE:---cap-add SYS_ADMIN --security-opt apparmor=unconfined}"
try "privileged" --privileged && MODE="${MODE:---privileged}"
[ -n "$MODE" ] || { echo "FAIL | nothing can mount"; exit 1; }; echo "INFO | using: $MODE"
printf 'requests==2.32.3\ntabulate==0.9.0\nrich==13.7.0\nuv==0.9.7\npip\nsetuptools\nwheel\n' > new.txt
cat > prepare.sh <<'P'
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
P
cat > dev.sh <<'P'
n=$1; shift; mkdir -p /priv/up /priv/work; mount -t overlay overlay -o lowerdir=/store/envs/$n/up:/usr/local,upperdir=/priv/up,workdir=/priv/work$X /usr/local || exit 97; eval "$@"
P
prep(){ docker run --rm $MODE -e X="$X" -v overlaytest-store:/store -v $PWD/prepare.sh:/prepare.sh:ro $IMG bash /prepare.sh $1; }
dev(){ n=$1; docker run --rm $MODE -e X="$X" -v overlaytest-store:/store:ro -v overlaytest-$n:/priv -v $PWD/dev.sh:/dev.sh:ro $IMG bash /dev.sh "$n" "$2"; }
V='python -c "import importlib.metadata as m,importlib.util as u,requests;print(requests.__version__,m.version(\"requests\"),bool(u.find_spec(\"toml\")))"'
o=$(prep a 2>&1); ok $? "prepare a" "$o"; echo "INFO | $o"; o=$(prep b 2>&1); ok $? "prepare b" "$o"
o=$(docker run --rm $IMG bash -c "$V"); [ "$o" = "2.31.0 2.31.0 True" ]; ok $? "image itself unchanged" "$o"
for n in a b; do o=$(dev $n "$V" 2>&1); [ "$o" = "2.32.3 2.32.3 False" ]; ok $? "$n sees new requests, toml hidden" "$o"; done
F=/usr/local/lib/python3.11/site-packages/requests/__init__.py
dev a "echo '# mark' >> $F" ; o=$(dev a "tail -1 $F"); [ "$o" = "# mark" ]; ok $? "edit in a survives a restart" "$o"
o=$(dev b "tail -1 $F"); [ "$o" != "# mark" ]; ok $? "edit in a not visible in b" "$o"
o=$(docker run --rm -v overlaytest-store:/store:ro $IMG bash -c 'grep -rl "^# mark" /store/cache /store/envs | wc -l; stat -c %h /store/envs/a/up/lib/python3.11/site-packages/requests/api.py' | tr '\n' ' '); [ "$o" = "0 3 " ]; ok $? "store untouched, one copy with 3 links" "$o"
dev a "echo x > /store/cache/x" >/dev/null 2>&1; [ $? != 0 ]; ok $? "writing the store is refused" ""
docker run -d --rm --name first $MODE -e X="$X" -v overlaytest-store:/store:ro -v overlaytest-a:/priv -v $PWD/dev.sh:/dev.sh:ro $IMG bash /dev.sh a "sleep 30" >/dev/null; sleep 3; o=$(dev a "$V" 2>&1); [ "$o" = "2.32.3 2.32.3 False" ]; ok $? "second container of the same checkout at the same time" "$o"; docker rm -f first >/dev/null
s=$(date +%s%N); dev a true; echo "INFO | whole container start with layers $(( ($(date +%s%N)-s)/1000000 )) ms"
