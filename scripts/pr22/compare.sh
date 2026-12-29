#!/usr/bin/env bash
set -euo pipefail
mode=${1:?A, C or D}
folder=${2:?data directory}
out=${3:?new results directory}
mkdir "$out"
pg_image=public.ecr.aws/docker/library/postgres@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8
os_image=public.ecr.aws/opensearchproject/opensearch:3.10.1@sha256:e4376b22e50c281676aba06a35eefcb28c6481d956ac751c71f2a4551eb4a108
qd_image=mirror.gcr.io/qdrant/qdrant@sha256:53d8c371bc3ae99e4353897ee594bfcfab7f72c4925f74471ebb34d9f6103a3e
containers=()
cleanup() {
  for id in "${containers[@]}"; do
    docker logs --tail 200 "$id" > "$out/$id.log" 2>&1 || true
    docker inspect --format '{{json .State}}' "$id" >> "$out/state.jsonl" || true
    docker rm -fv "$id" >/dev/null
  done
}
trap cleanup EXIT
start() {
  local name=$1 port=$2 cpu=$3 mem=$4
  shift 4
  local id addr
  id=$(docker run --pull never -d --name "pr22-$mode-$name-$$" --cpus "$cpu" --memory "$mem" --memory-swap "$mem" -p "127.0.0.1::$port" "$@")
  containers+=("$id")
  addr=$(docker port "$id" "$port/tcp")
  echo "$name ${addr##*:} $id" >> "$out/services"
}
case $mode in
 A) os_cpu=2; os_mem=2560m; heap=768 ;;
 C) os_cpu=1; os_mem=1536m; heap=512; qd_cpu=1; qd_mem=1024m ;;
 D) qd_cpu=2; qd_mem=2560m ;;
 *) exit 2 ;;
esac
PR22_PG_PASSWORD=$(openssl rand -hex 16)
export PR22_PG_PASSWORD
start pg 5432 0.5 512m -e "POSTGRES_PASSWORD=$PR22_PG_PASSWORD" -e POSTGRES_DB=pr22 "$pg_image"
if [[ $mode != D ]]; then
  opts=()
  if [[ $mode == C ]]; then
    opts=(--entrypoint bash "$os_image" -ec 'for p in plugins/*; do case "$p" in plugins/opensearch-security|plugins/opensearch-custom-codecs) continue ;; esac; rm -rf -- "$p"; done; exec ./opensearch-docker-entrypoint.sh opensearch')
  else
    opts=("$os_image")
  fi
  start os 9200 "$os_cpu" "$os_mem" -e discovery.type=single-node -e "node.processors=$os_cpu" -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true -e DISABLE_PERFORMANCE_ANALYZER_AGENT_CLI=true -e indices.queries.cache.size=5% -e "OPENSEARCH_JAVA_OPTS=-Xms${heap}m -Xmx${heap}m -XX:ActiveProcessorCount=$os_cpu" "${opts[@]}"
fi
if [[ $mode != A ]]; then
  start qd 6333 "$qd_cpu" "$qd_mem" -e QDRANT__TELEMETRY_DISABLED=true -e "QDRANT__STORAGE__PERFORMANCE__MAX_SEARCH_THREADS=$qd_cpu" "$qd_image"
fi
while read -r name port id; do
  if [[ $name == pg ]]; then
    for attempt in {1..60}; do
      if docker exec "$id" pg_isready -h 127.0.0.1 -U postgres -d pr22 >/dev/null; then break; fi
      sleep 1
    done
  else
    curl --noproxy '*' -fs --max-time 4 --retry-all-errors --retry-delay 1 --retry 90 "http://127.0.0.1:$port/" > "$out/$name.json"
  fi
done < "$out/services"
if [[ $mode != D ]]; then
  curl --noproxy '*' -fs "http://127.0.0.1:$(awk '$1=="os" {print $2}' "$out/services")/_cat/plugins" > "$out/plugins.txt"
fi
sample() {
  while true; do
    while read -r name port id; do
      docker exec "$id" sh -c 'date +%s; cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.peak /sys/fs/cgroup/cpu.stat' | awk -v name="$name" 'NR==1{ts=$1}NR==2{mem=$1}NR==3{peak=$1}$1=="usage_usec"{print ts,name,mem,peak,$2}' >> "$out/resources"
    done < "$out/services"
    sleep 1
  done
}
sample &
sampler=$!
trap 'kill "$sampler" 2>/dev/null || true; wait "$sampler" || true; cleanup' EXIT
NO_PROXY=localhost,127.0.0.1 PYTHONPATH=. OPENBLAS_NUM_THREADS=1 uv run --offline --frozen python scripts/pr22/compare.py "$mode" "$folder" "$out"
