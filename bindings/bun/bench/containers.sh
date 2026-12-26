#!/bin/bash
# Runs the benchmark between two containers: TCP and HTTP over Docker's bridge network, and the others over a
# shared volume that holds nothing but the sockets. The containers get no privileges and share no namespaces.
#
#   bench/containers.sh [RUNS]

set -euo pipefail
cd "$(dirname "$0")/.."

bun run build 2> /dev/null
name=shm-bun-$$
image=oven/bun:$(bun --version)-slim
servers=()
clean_up() {
  [ ${#servers[@]} = 0 ] || docker rm --force "${servers[@]}" > /dev/null
  docker volume rm --force $name > /dev/null
  docker network rm $name > /dev/null 2>&1 || true
}
trap clean_up EXIT

docker network create $name > /dev/null
docker volume create $name > /dev/null

run() {
  docker run --volume $name:/run/bench --volume "$PWD:/app:ro" "$@"
}
serve() {
  servers+=("$name-$1")
  run --detach --name "$name-$1" --network "$3" $image bun /app/bench/bench.ts serve "$1" "$2" > /dev/null
}
serve http 0.0.0.0:7420 $name
serve tcp 0.0.0.0:7421 $name
for kind in unix shm-sleep shm shm-reuse; do serve $kind /run/bench/$kind none; done

for ((i = 1; i <= ${1:-1}; i++)); do
  run --rm --network $name $image bun /app/bench/bench.ts measure "http=$name-http:7420" "tcp=$name-tcp:7421" \
    unix=/run/bench/unix shm-sleep=/run/bench/shm-sleep shm=/run/bench/shm \
    shm-reuse=/run/bench/shm-reuse
done
