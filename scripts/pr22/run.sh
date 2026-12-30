#!/usr/bin/env bash
set -Eeuo pipefail
script_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
engine="${1:?engine required}"
count="${2:-20000}"
stage="${3:?output directory required}"
mkdir -p "$stage"
if [[ -e "$stage/$engine.client.log" ]]; then
  echo "Choose a new output directory for this engine" >&2
  exit 2
fi
name="rag-vector-lab-${engine}-$$"
milvus_image=milvusdb/milvus@sha256:fe39aa0fa006be4825a177b6b41393465deece910351c33a58170444265c63d8
os_image=public.ecr.aws/opensearchproject/opensearch:3.10.1@sha256:e4376b22e50c281676aba06a35eefcb28c6481d956ac751c71f2a4551eb4a108
qdrant_image=mirror.gcr.io/qdrant/qdrant@sha256:53d8c371bc3ae99e4353897ee594bfcfab7f72c4925f74471ebb34d9f6103a3e
case "$engine" in
  milvus) image="$milvus_image"; internal=19530
    data_dir=/var/lib/milvus
    options=(-e ETCD_USE_EMBED=true -e ETCD_DATA_DIR=/var/lib/milvus/etcd -e ETCD_CONFIG_PATH=/milvus/configs/embedEtcd.yaml -e COMMON_STORAGETYPE=local -e GOMAXPROCS=2 --mount "type=bind,src=$script_dir/etcd.yaml,dst=/milvus/configs/embedEtcd.yaml,readonly")
    command=(milvus run standalone) ;;
  opensearch) image="$os_image"; internal=9200
    data_dir=/usr/share/opensearch/data
    options=(-e discovery.type=single-node -e node.processors=2 -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true -e 'OPENSEARCH_JAVA_OPTS=-Xms768m -Xmx768m -XX:ActiveProcessorCount=2')
    command=() ;;
  qdrant) image="$qdrant_image"; internal=6333
    data_dir=/qdrant/storage
    options=(-e QDRANT__STORAGE__PERFORMANCE__MAX_SEARCH_THREADS=2)
    command=() ;;
  *) exit 2 ;;
esac
container=""
network=""
sampler=""
cleanup() {
  if [[ -n "$sampler" ]]; then
    kill "$sampler" 2>/dev/null || true
    wait "$sampler" || true
  fi
  if [[ -n "$container" ]]; then
    docker logs --tail 6000 "$container" > "$stage/$engine.server.log" 2>&1 || true
    docker inspect --format '{{json .State}}' "$container" > "$stage/$engine.state.json" 2>&1 || true
    docker rm -fv "$container" > "$stage/$engine.cleanup.log" 2>&1
    if [[ -n "$(docker ps -aq --filter "id=$container")" ]]; then return 1; fi
    echo 'container absent' >> "$stage/$engine.cleanup.log"
  fi
  if [[ -n "$network" ]]; then
    docker network rm "$network" >> "$stage/$engine.cleanup.log"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
docker image inspect --format '{{json .Id}} {{json .RepoDigests}}' "$image" > "$stage/$engine.image.log"
network="$(docker network create --label org.rag-vector-lab=temporary "$name")"
container="$(docker run --pull never -d --name "$name" --label org.rag-vector-lab=temporary --network "$network" --cpus 2 --memory 2g --memory-swap 2g -p "127.0.0.1::$internal" "${options[@]}" "$image" "${command[@]}")"
port="$(docker port "$container" "$internal/tcp")"
docker inspect --format '{{json .HostConfig}} {{json .NetworkSettings.Ports}} {{json .Mounts}}' "$container" > "$stage/$engine.docker.log"
sample() {
  while true; do
    docker stats --no-stream --format '{{json .}}' "$container" >> "$stage/$engine.stats.jsonl" || break
    docker exec "$container" sh -c 'test -d "$1" || exit 0; date +%s; cat /sys/fs/cgroup/memory.peak; du -sk "$1"' sh "$data_dir" >> "$stage/$engine.usage.log" || break
    sleep 5
  done
}
sample &
sampler=$!
OPENBLAS_NUM_THREADS=2 OMP_NUM_THREADS=2 MKL_NUM_THREADS=2 uv run --offline --frozen python -u \
  "$script_dir/bench.py" "$engine" "$port" "$count" "$stage" 2>&1 | tee "$stage/$engine.client.log"
