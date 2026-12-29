#!/usr/bin/env bash
set -euo pipefail
folder=${1:?data directory}
out=${2:?new results directory}
scopes=${3:-32}
[[ $scopes =~ ^[1-9][0-9]*$ ]]
mkdir -- "$out"
qd_image=mirror.gcr.io/qdrant/qdrant@sha256:53d8c371bc3ae99e4353897ee594bfcfab7f72c4925f74471ebb34d9f6103a3e
pg_image=public.ecr.aws/docker/library/postgres@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8
fs_image=rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
containers=()
cleanup() {
  for job in "${sampler:-}" "${loader:-}"; do
    if [[ -n $job ]]; then
      kill "$job" 2>/dev/null || true
      wait "$job" || true
    fi
  done
  for id in "${containers[@]}"; do
    docker inspect --format '{{json .State}}' "$id" >> "$out/state.jsonl" || true
    docker rm -fv "$id" >/dev/null || true
  done
}
trap cleanup EXIT
start() {
  local cpu=$1 mem=$2
  shift 2
  id=$(docker run --pull never -d --cpus "$cpu" --memory "$mem" --memory-swap "$mem" "$@")
  containers+=("$id")
}
port() {
  local addr
  addr=$(docker port "$id" "$1/tcp")
  echo "${addr##*:}"
}
ready() {
  curl --noproxy '*' -fsS --max-time 4 --retry-all-errors --retry-delay 1 --retry 60 "http://127.0.0.1:$1" >/dev/null
}
POSTGRES_PASSWORD=$(openssl rand -hex 16)
RUSTFS_ACCESS_KEY=$(openssl rand -hex 8)
RUSTFS_SECRET_KEY=$(openssl rand -hex 16)
export POSTGRES_PASSWORD RUSTFS_ACCESS_KEY RUSTFS_SECRET_KEY
start 2 2304m -p 127.0.0.1::6333 -p 127.0.0.1::6334 -e QDRANT__TELEMETRY_DISABLED=true -e QDRANT__STORAGE__PERFORMANCE__MAX_SEARCH_THREADS=2 "$qd_image"
qd=$id
http=$(port 6333)
grpc=$(port 6334)
start 1 640m -p 127.0.0.1::5432 -e POSTGRES_PASSWORD -e POSTGRES_DB=pr22 "$pg_image"
pg=$id
sql=$(port 5432)
start 1 768m -p 127.0.0.1::9000 -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY -e RUSTFS_VOLUMES=/data -e RUSTFS_ADDRESS=0.0.0.0:9000 -v /data "$fs_image" rustfs
fs=$id
s3=$(port 9000)
ready "$http/readyz"
ready "$s3/health/ready"
for attempt in {1..60}; do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -d pr22 >/dev/null; then break; fi
  sleep 1
done
sample() {
  for pair in "qd:$qd:/qdrant/storage" "pg:$pg:/var/lib/postgresql" "fs:$fs:/data"; do
    local name container path
    IFS=: read -r name container path <<< "$pair"
    docker exec "$container" sh -c 'date +%s; cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.peak; du -sk "$1"' sh "$path" |
      awk -v name="$name" 'NR==1{ts=$1}NR==2{mem=$1}NR==3{peak=$1}NR==4{print ts,name,mem,peak,$1}' >> "$out/resources"
  done
}
while true; do sample; sleep 10; done &
sampler=$!
export no_proxy=localhost,127.0.0.1 NO_PROXY=localhost,127.0.0.1 PYTHONPATH=. OPENBLAS_NUM_THREADS=1
run=(uv run --offline --frozen python)
evidence=(scripts/pr22/evidence.py "$folder" "$out" "$scopes" "$sql" "$s3")
"${run[@]}" "${evidence[@]}" load &
loader=$!
"${run[@]}" scripts/pr22/scale.py "$folder" "$out" "$http" "$grpc" "$scopes"
wait "$loader"
loader=
"${run[@]}" "${evidence[@]}" replay
sample
