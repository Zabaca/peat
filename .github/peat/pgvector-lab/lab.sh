#!/bin/bash
# A lab, not a release: pgvector on a real Peat compute (Postgres 19) in a throwaway kind cluster,
# with the compute image built locally (never pushed). Derived from control/examples/try-it.sh.
#   lab.sh up                         the kind cluster, MinIO, Peat of $RELEASE with $IMAGE as the Postgres 19 compute image
#   lab.sh run <local image> <db>     load that image under $IMAGE's name, make a database, check pgvector, put the
#                                     database to sleep (its compute's pod ends), wake it by a connection, check again
#   lab.sh down                       delete the cluster
# Needs docker, kind, kubectl, bun, psql. Settings: RELEASE, CLUSTER, IMAGE (the name the platform's compute image has).
set -euo pipefail
RELEASE=${RELEASE:-release-2026-12-17}
CLUSTER=${CLUSTER:-pgv-lab}
IMAGE=${IMAGE:-peat-lab/compute-pg19:lab}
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
  say "Peat's install file of $RELEASE"
  curl -fsSL "https://github.com/Zabaca/peat/releases/download/$RELEASE/peat.yaml" | k apply --server-side -f -
  k -n peat-system rollout status deployment/peat-operator --timeout=300s
  k -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID=peat-try --from-literal=AWS_SECRET_ACCESS_KEY=peat-try-secret
  sed "s/release-2026-12-17/$RELEASE/" "$control/examples/trial.yaml" \
    | sed "/^  release:/a\\
  images:\\
    compute:\\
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

run() {
  local local_image=$1 db=$2
  say "loading $local_image as $IMAGE"
  docker tag "$local_image" "$IMAGE"
  kind load docker-image "$IMAGE" --name "$CLUSTER"
  say "a database ($db, Postgres 19)"
  peat make "$db" --pg 19
  k get configmap peat-ca -o jsonpath='{.data.ca\.crt}' > "$ca_file"
  local pass host pf
  pass=$(k get secret "$db-login" -o jsonpath='{.data.password}' | base64 -d)
  host=$(k get secret "$db-login" -o jsonpath='{.data.host}' | base64 -d)
  ( while :; do k -n peat-gateway port-forward svc/pg-front 15432:5432 >/dev/null 2>&1 || true; sleep 1; done ) >/dev/null 2>&1 &
  pf=$!
  trap 'pkill -P '"$pf"' 2>/dev/null; kill '"$pf"' 2>/dev/null; true' RETURN
  psqlx() { PGPASSWORD="$pass" psql "host=$host hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$ca_file connect_timeout=120" -X -v ON_ERROR_STOP=1 "$@"; }
  local t0; t0=$(date +%s)
  until psqlx -Atqc 'select 1' >/dev/null 2>&1; do
    [ $(( $(date +%s) - t0 )) -lt 300 ] || { echo "no answer in 5 minutes" >&2; return 1; }
    sleep 3
  done
  say "compute up: $(psqlx -Atqc 'select version()')"
  say "phase A: make the data and both indexes"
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

down() { kind delete cluster --name "$CLUSTER"; rm -f "$KUBECONFIG" "$ca_file"; }

case ${1:-} in
  up) up ;;
  run) run "$2" "$3" ;;
  down) down ;;
  *) sed -n 2,9p "$0"; exit 2 ;;
esac
