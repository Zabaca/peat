#!/bin/bash
# A lab, not a release: pgvector on a real Peat compute (Postgres 19) in a throwaway kind cluster, with the compute image
# (and, when CONTROL_IMAGE is set, the control image) built locally and never pushed. Derived from control/examples/try-it.sh.
#   lab.sh up                         the kind cluster, MinIO, Peat of $RELEASE with $IMAGE as the Postgres 19 compute image; with
#                                     CONTROL_IMAGE=<tag>, the control image is built from this checkout and the operator, control layer and
#                                     gateways run it (the operator's install file is made from the checkout too)
#   lab.sh run <local image> <db>     load that image under $IMAGE's name, make a database, check pgvector, put the database to sleep
#                                     (its compute's pod ends), wake it by a connection, check again
#   lab.sh shm <local image> <db> [shm]  make a database (with spec.shm when given, and an autoscale range from AUTOSCALE_MIN to 8Gi when
#                                     that is set), print the compute's /dev/shm, and build a parallel HNSW index of 100000 rows with
#                                     maintenance_work_mem $MWM (256MB) over ROWS rows (100000): what the container's 64 MiB /dev/shm failed
#   lab.sh down                       delete the cluster
# Needs docker, kind, kubectl, bun, psql. Settings: RELEASE, CLUSTER, IMAGE (the name the platform's compute image has), CONTROL_IMAGE.
set -euo pipefail
RELEASE=${RELEASE:-release-2026-12-17}
CLUSTER=${CLUSTER:-pgv-lab}
IMAGE=${IMAGE:-peat-lab/compute-pg19:lab}
CONTROL_IMAGE=${CONTROL_IMAGE:-}
export KUBECONFIG=${TMPDIR:-/tmp}/$CLUSTER.kubeconfig
node_image=${NODE_IMAGE:-kindest/node:v1.34.11@sha256:44e222ee2132dab25ff87301682f89eb82c7880ea3a1bf543bfe9708fd08d67d}
ca_file=${TMPDIR:-/tmp}/$CLUSTER-ca.crt
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
control=$repo/control
started=$(date +%s)
k() { kubectl --context "kind-$CLUSTER" "$@"; }
peat() { bun "$control/src/cli/peat.ts" --context "kind-$CLUSTER" "$@"; }
say() { echo "== $* ($(( $(date +%s) - started )) s)"; }

up() {
  say "a cluster"
  kind create cluster --name "$CLUSTER" --image "$node_image" --wait 180s
  k label node "$CLUSTER-control-plane" peat.zabaca.com/machine=true --overwrite
  say "a store: MinIO"
  k apply -f "$control/examples/minio.yaml"
  k -n minio rollout status deployment/minio --timeout=300s
  if [ -n "$CONTROL_IMAGE" ]; then
    say "the control image $CONTROL_IMAGE, built from this checkout"
    docker build -q --build-arg REVISION="$(git -C "$repo" rev-parse HEAD)" -f "$repo/.github/peat/control.Dockerfile" -t "$CONTROL_IMAGE" "$control"
    kind load docker-image "$CONTROL_IMAGE" --name "$CLUSTER"
    say "Peat's install file from this checkout"
    bun "$control/src/install/install.ts" --image "$CONTROL_IMAGE" | k apply --server-side -f -
  else
    say "Peat's install file of $RELEASE"
    curl -fsSL "https://github.com/Zabaca/peat/releases/download/$RELEASE/peat.yaml" | k apply --server-side -f -
  fi
  k -n peat-system rollout status deployment/peat-operator --timeout=300s
  k -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID=peat-try --from-literal=AWS_SECRET_ACCESS_KEY=peat-try-secret
  sed "s/release-2026-12-17/$RELEASE/" "$control/examples/trial.yaml" \
    | sed "/^  release:/a\\
  images:\\
${CONTROL_IMAGE:+    control: $CONTROL_IMAGE\\
}    compute:\\
      \"19\": $IMAGE" | k apply -f -
  phase=
  for _ in $(seq 1 120); do
    phase=$(k get platform peat -o jsonpath='{.status.phase}' 2>/dev/null || true)
    echo "  ${phase:-waiting}: $(k get platform peat -o jsonpath='{.status.message}' 2>/dev/null | cut -c1-160)"
    [ "$phase" = Ready ] && break
    sleep 10
  done
  [ "$phase" = Ready ] || { echo "platform not Ready" >&2; exit 1; }
  say "platform Ready"
}

# connect <db>: a tunnel to the front door and psqlx, psql as the database's login (pass and host are the caller's too: psqlx reads them)
connect() {
  local db=$1
  k get configmap peat-ca -o jsonpath='{.data.ca\.crt}' > "$ca_file"
  pass=$(k get secret "$db-login" -o jsonpath='{.data.password}' | base64 -d)
  host=$(k get secret "$db-login" -o jsonpath='{.data.host}' | base64 -d)
  # the loop that keeps the tunnel up ends with this script (it checks that the script's own process is there), and the traps end it at once
  local me=$$
  ( while kill -0 "$me" 2>/dev/null; do k -n peat-gateway port-forward svc/pg-front 15432:5432 >/dev/null 2>&1 || true; sleep 1; done ) >/dev/null 2>&1 &
  PF=$!
  trap 'disconnect' EXIT INT TERM
  psqlx() { PGPASSWORD="$pass" psql "host=$host hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$ca_file connect_timeout=120" -X -v ON_ERROR_STOP=1 "$@"; }
  local t0; t0=$(date +%s)
  until psqlx -Atqc 'select 1' >/dev/null 2>&1; do
    [ $(( $(date +%s) - t0 )) -lt 300 ] || { echo "no answer in 5 minutes" >&2; return 1; }
    sleep 3
  done
}
disconnect() { [ -z "${PF:-}" ] || { pkill -P "$PF" 2>/dev/null || true; kill "$PF" 2>/dev/null || true; PF=; }; }

load() { docker tag "$1" "$IMAGE"; kind load docker-image "$IMAGE" --name "$CLUSTER"; }

run() {
  local local_image=$1 db=$2
  say "loading $local_image as $IMAGE"
  load "$local_image"
  say "a database ($db, Postgres 19)"
  peat make "$db" --pg 19
  connect "$db"
  local t0
  say "compute up: $(psqlx -Atqc 'select version()')"
  say "its /dev/shm: $(k -n peat-compute exec "deploy/compute-$db" -- df -m /dev/shm | tail -1 | tr -s ' ')"
  say "phase A: make the data and both indexes (the big index with maintenance_work_mem 256MB)"
  psqlx -f "$here/a-make.sql" 2>&1 | grep -E 'RESULT|ERROR|parallel|FATAL' || true
  psqlx -v label=A -f "$here/check.sql" 2>&1 | grep -E 'RESULT|ERROR'
  say "phase B: more rows, deletes, vacuum"
  psqlx -f "$here/b-change.sql" 2>&1 | grep -E 'ERROR' || true
  psqlx -v label=B -f "$here/check.sql" 2>&1 | grep -E 'RESULT|ERROR'
  say "restart: put the database to sleep and wait until its compute's pod is gone"
  peat stop "$db"
  t0=$(date +%s)
  until [ -z "$(k -n peat-compute get pods -l compute="$db" -o name)" ]; do
    [ $(( $(date +%s) - t0 )) -lt 120 ] || { echo "pod did not end" >&2; return 1; }
    sleep 1
  done
  t0=$(date +%s)
  psqlx -Atqc 'select 1' >/dev/null
  say "a connection woke it in $(( $(date +%s) - t0 )) s (new pod: $(k -n peat-compute get pods -l compute="$db" -o name))"
  say "phase C: the same checks on the new compute"
  psqlx -v label=C -f "$here/check.sql" 2>&1 | grep -E 'RESULT|ERROR|FATAL' || true
  say "phase D: writes through the HNSW index on the new compute"
  psqlx -Atqc "insert into items select 6000 + g, (select array_agg(random()::real) from generate_series(1, 32) where g > 0)::vector(32) from generate_series(1, 100) g; select 'RESULT D inserted 100 rows through the HNSW index; each is its own nearest neighbour: ' || count(*) filter (where (select id from items i order by i.v <-> n.v limit 1) = n.id) from items n where id > 6000" 2>&1 | grep -E 'RESULT|ERROR'
}

# a parallel HNSW build whose maintenance_work_mem is above the container's 64 MiB /dev/shm
shm() {
  local local_image=$1 db=$2 setting=${3:-}
  load "$local_image"
  peat make "$db" --pg 19
  [ -z "$setting" ] || k patch database "$db" --type merge -p "{\"spec\":{\"shm\":\"$setting\"}}"
  [ -z "${AUTOSCALE_MIN:-}" ] || k patch database "$db" --type merge -p "{\"spec\":{\"autoscale\":{\"min\":\"$AUTOSCALE_MIN\",\"max\":\"8Gi\"}}}"
  connect "$db"
  say "$db (spec.shm ${setting:-unset}): pod's /dev/shm $(k -n peat-compute exec "deploy/compute-$db" -- df -m /dev/shm | tail -1 | tr -s ' ')"
  say "volume in the pod: $(k -n peat-compute get pod -l compute="$db" -o jsonpath='{.items[0].spec.volumes[?(@.name=="shm")].emptyDir}')"
  psqlx -Atq <<SQL 2>&1 | grep -E 'RESULT|ERROR|Time|psql:|FATAL|terminated' || true
create extension if not exists vector;
select setseed(0.9);
create table items_big as select g id, (select array_agg(random()::real) from generate_series(1, 32) where g > 0)::vector(32) v from generate_series(1, ${ROWS:-100000}) g;
set maintenance_work_mem = '${MWM:-256MB}';
set max_parallel_maintenance_workers = 2;
\timing on
create index items_big_hnsw on items_big using hnsw (v vector_l2_ops) with (m = 16, ef_construction = 64);
\timing off
select 'RESULT built: index bytes', pg_relation_size('items_big_hnsw');
SQL
}

down() { kind delete cluster --name "$CLUSTER"; rm -f "$KUBECONFIG" "$ca_file"; }

case ${1:-} in
  up) up ;;
  run) run "$2" "$3" ;;
  shm) shm "$2" "$3" "${4:-}" ;;
  down) down ;;
  *) sed -n 2,13p "$0"; exit 2 ;;
esac
