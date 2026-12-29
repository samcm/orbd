#!/usr/bin/env bash
# Starts (or, with `down`, removes) SeaweedFS and Garage in containers and prints, for each,
# the ORBD_TEST_S3 that the tests take. Their data goes with them.
set -euo pipefail

SEAWEED=chrislusf/seaweedfs:4.59
GARAGE=dxflrs/garage:v2.6.0
port_s=${SEAWEED_PORT:-18333} port_g=${GARAGE_PORT:-13900}
key=GK0123456789abcdef01234567
secret=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef

down() { docker rm -fv orbd-test-seaweed orbd-test-garage >/dev/null 2>&1 || true; }
down
if [ "${1:-}" = down ]; then exit; fi

docker run -d --name orbd-test-seaweed -p "127.0.0.1:$port_s:8333" \
    -e AWS_ACCESS_KEY_ID="$key" -e AWS_SECRET_ACCESS_KEY="$secret" \
    "$SEAWEED" server -dir=/data -s3 -master.volumeSizeLimitMB=256 -volume.max=20 >/dev/null

docker create --name orbd-test-garage -p "127.0.0.1:$port_g:3900" "$GARAGE" >/dev/null
conf=$(mktemp -d)
trap 'rm -rf "$conf"' EXIT
cat >"$conf/garage.toml" <<TOML
metadata_dir = "/meta"
data_dir = "/data"
db_engine = "sqlite"
replication_factor = 1
rpc_bind_addr = "[::]:3901"
rpc_secret = "$secret"
[s3_api]
s3_region = "garage"
api_bind_addr = "[::]:3900"
TOML
chmod 755 "$conf" && chmod 644 "$conf/garage.toml"
docker cp -q "$conf/garage.toml" orbd-test-garage:/etc/garage.toml
docker start orbd-test-garage >/dev/null
g() { docker exec orbd-test-garage /garage "$@"; }
for _ in $(seq 60); do g status >/dev/null 2>&1 && break || sleep 0.5; done
{
    g layout assign -z here -c 10G "$(g node id -q | cut -d@ -f1)"
    g layout apply --version 1
    g key import --yes "$key" "$secret"
    g bucket create orbd
    g bucket allow --read --write orbd --key "$key"
} >/dev/null 2>&1

for _ in $(seq 60); do
    echo s3.bucket.create -name orbd |
        docker exec -i orbd-test-seaweed weed shell 2>/dev/null | grep -q 'create bucket' && break
    sleep 1
done
echo "seaweed=http://127.0.0.1:$port_s,orbd,us-east-1,$key,$secret"
echo "garage=http://127.0.0.1:$port_g,orbd,garage,$key,$secret"
