#!/bin/bash
# Runs the benchmark between two containers: TCP over Docker's bridge network, and the others over a shared
# volume that holds nothing but the sockets. The containers get no privileges and share no namespaces.
#
#   containers/bench.sh [RUNS]

set -euo pipefail
cd "$(dirname "$0")/.."

target=x86_64-unknown-linux-gnu
RUSTFLAGS="-C target-feature=+crt-static" cargo build --quiet --release --target $target \
  --target-dir target/static --example bench
context=$(mktemp -d)
name=shm-bench-$$
servers=()
clean_up() {
  [ ${#servers[@]} = 0 ] || docker rm --force "${servers[@]}" > /dev/null
  docker volume rm --force $name > /dev/null
  docker network rm $name > /dev/null 2>&1 || true
  docker image rm --force $name > /dev/null
  rm -r "$context"
}
trap clean_up EXIT

cp target/static/$target/release/examples/bench containers/Dockerfile "$context"
docker build --quiet --tag $name "$context" > /dev/null
docker network create $name > /dev/null
docker volume create $name > /dev/null

serve() {
  servers+=("$name-$1")
  docker run --detach --name "$name-$1" --network "$3" --volume $name:/run/bench $name serve "$2" > /dev/null
}
serve tcp tcp:0.0.0.0:7411 $name
serve unix unix:/run/bench/unix none
serve shm-sleep shm-sleep:/run/bench/shm-sleep none
serve shm shm:/run/bench/shm none

for ((run = 1; run <= ${1:-1}; run++)); do
  docker run --rm --network $name --volume $name:/run/bench $name measure \
    "tcp=tcp:$name-tcp:7411" unix=unix:/run/bench/unix shm-sleep=shm-sleep:/run/bench/shm-sleep shm=shm:/run/bench/shm
done
