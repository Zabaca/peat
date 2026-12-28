#!/bin/bash
# The install test: a whole platform installed from the install file and one Platform object on a throwaway Kubernetes cluster (kind), as a
# user installs it, then a database made, written, read back through the front door with sslmode=verify-full against the platform's own
# authority, put to sleep and woken by a connection, and read again.
#
#   .github/peat/install-test.sh <storage image> <compute 18 image> <compute 19 image> <control image>
#
# The control image must be in the local Docker (it is loaded into the cluster); the others are pulled by the cluster, or loaded from the
# local Docker when LOAD_IMAGES names them. The store is a MinIO
# in the cluster. The storage controller's records are the default, Kubernetes objects with their copy in the store (records
# kubernetes); RECORDS=postgres keeps them in a Postgres in the cluster instead, for an UPGRADE_FROM release whose controller predates
# the Kubernetes records. The platform is a one-machine trial (spread none) on the cluster's one node. Needs kind, kubectl, docker,
# bun and psql on the PATH (KIND names another kind). KEEP=1 keeps the cluster afterwards; it is deleted otherwise, pass or fail.
# UPGRADE_FROM=<a release in the registry> installs that release first (its storage and compute images, this control image) and, after
# the databases' checks, upgrades the platform to the images given, with a writer and a reader running throughout.
# ISSUER=1 is the leg for a platform whose certificates come from an issuer: cert-manager is installed first, with a ClusterIssuer of a
# throwaway authority, and the Platform names it (certificates.issuer, with keys.caSecret holding the authority's certificate alone).
# The run ends after the first database's direct and pooled addresses have each been used with sslmode=verify-full against that
# authority: the pooled name's certificate is the issuer's, and the pooler checks the compute against the issuer's certificate.
# CONTROL_OUTSIDE=1 is the leg for a control layer on machines outside the platform's (control.outside): the cluster has three nodes, the platform's
# machine is one worker and the control layer's two pods are on the control-plane node (which carries its taint, tolerated by the Platform) and the
# other worker. The run ends after the first database has been used and the acting control layer pod has been deleted: the Role the operator writes
# for the control layer (patch on pods, which the install file must give the operator) is accepted by the API server, one pod carries the acting
# label and is the Service's only endpoint, and the other takes the lease and the label within the time the guide says.
set -euo pipefail
storage=${1:?storage image}; compute18=${2:?compute 18 image}; compute19=${3:?compute 19 image}; control=${4:?control image}
here=$(cd "$(dirname "$0")" && pwd); root=$(cd "$here/../.." && pwd)
kind=${KIND:-kind}
cluster=${CLUSTER:-peat-install}
node_image='kindest/node:v1.34.11@sha256:44e222ee2132dab25ff87301682f89eb82c7880ea3a1bf543bfe9708fd08d67d'
minio_image='docker.io/bitnamilegacy/minio:2025.7.23-debian-12-r5@sha256:6dabb4a2088c9a79908de3bc05f4586c23ad2182c8908e7e3acbf61c1467fb20'
postgres_image='docker.io/library/postgres:17-alpine@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73'
work=$(mktemp -d)
# a kubeconfig of the test's own: kind writes its context there, and the user's own kubeconfig (and its current context) is never touched
export KUBECONFIG="$work/kubeconfig"
k() { kubectl --context "kind-$cluster" "$@"; }
started=$(date +%s)
since() { echo "$(( $(date +%s) - $1 ))"; }
# the name of a pod that is ready and not on its way out: a deleted pod is replaced at once (a Deployment's Recreate holds only for a
# rollout), and the old one can still read ready beside the new one
ready_pod() { # ready_pod <namespace> <label selector>
  k -n "$1" get pods -l "$2" -o jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{.metadata.name}{" "}{.metadata.deletionTimestamp}{"\n"}{end}' 2>/dev/null | awk 'NF == 1 { print $1; exit }'
}
pids=()
# A move's own compute is removed as soon as its move ends, and its log goes with it: each one's is followed from its start, into
# $work/move-<pod>.log, so that a failure can be read after the move has cleaned up.
follow_move_computes() {
  local seen=' ' p
  while :; do
    for p in $(k -n peat-compute get pods -l peat-move=target -o jsonpath='{range .items[?(@.status.containerStatuses[0].state.running)]}{.metadata.name}{"\n"}{end}' 2>/dev/null); do
      case "$seen" in *" $p "*) continue;; esac
      seen="$seen$p "
      k -n peat-compute logs -f "$p" -c compute > "$work/move-$p.log" 2>&1 &
    done
    sleep 1
  done
}
finish() {
  rc=$?
  for p in ${pids[@]+"${pids[@]}"}; do pkill -P "$p" 2>/dev/null || true; kill "$p" 2>/dev/null || true; done
  if [ "$rc" != 0 ]; then
    echo "::group::the cluster as the test left it"
    k get platform -o yaml 2>/dev/null | sed -n '/^  status:/,$p' || true
    k get pods -A -o wide 2>/dev/null || true
    k get events -A --sort-by=.lastTimestamp 2>/dev/null | tail -60 || true
    for ns in peat-system peat peat-gateway peat-compute; do
      for p in $(k -n "$ns" get pods -o name 2>/dev/null); do echo "--- $ns $p"; k -n "$ns" logs "$p" --all-containers --tail=80 2>/dev/null || true; done
    done
    for f in "$work"/tunnel-*.log; do [ -f "$f" ] && { echo "--- $(basename "$f")"; tail -40 "$f"; }; done
    for f in "$work"/move-*.log; do [ -f "$f" ] && { echo "--- $(basename "$f")"; tail -200 "$f"; }; done
    echo "::endgroup::"
  fi
  [ "${KEEP:-}" = 1 ] || "$kind" delete cluster --name "$cluster" >/dev/null 2>&1 || true
  rm -rf "$work"
  exit "$rc"
}
trap finish EXIT
fail() { echo "INSTALL TEST FAILED: $*" >&2; exit 1; }

echo "== a throwaway cluster"
if [ -n "${CONTROL_OUTSIDE:-}" ]; then
  # a control-plane node (tainted, as in any cluster with workers) and two workers: the platform on one worker, the control layer on the other and the control-plane node
  cat > "$work/kind.yaml" <<'KIND_YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
KIND_YAML
  "$kind" create cluster --name "$cluster" --image "$node_image" --config "$work/kind.yaml" --wait 180s
else
  "$kind" create cluster --name "$cluster" --image "$node_image" --wait 180s
fi
follow_move_computes & pids+=($!)
"$kind" load docker-image "$control" --name "$cluster"
# images already in the local Docker (a CI run's own), loaded rather than pulled
for image in ${LOAD_IMAGES:-}; do "$kind" load docker-image "$image" --name "$cluster"; done
node="$cluster-control-plane"
# with CONTROL_OUTSIDE the platform's one machine is a worker; the control layer's machines are the control-plane node (preferred to act) and the other worker
pull_on=("$node"); control_machines=()
if [ -n "${CONTROL_OUTSIDE:-}" ]; then node="$cluster-worker"; pull_on=("$cluster-worker" "$cluster-worker2"); control_machines=("$cluster-control-plane" "$cluster-worker2"); fi
# The store's image comes from Docker Hub, the one image here no run of ours built. Its pull by
# the kubelet stalled a release's run once, so it is pulled into the node first, each try cut
# off at two minutes and tried five times; the pod then finds it by its digest.
for pull_node in "${pull_on[@]}"; do
  for try in 1 2 3 4 5; do
    timeout 120 docker exec "$pull_node" ctr --namespace k8s.io images pull "$minio_image" >/dev/null && break
    [ "$try" = 5 ] && fail "the store's image could not be pulled in five tries"
    echo "pull of the store's image failed or stalled (try $try); again"; sleep 5
  done
done
k label node "$node" peat.zabaca.com/machine=true --overwrite

echo "== the store (and, with RECORDS=postgres, the records' database), throwaways of their own"
k create namespace store
k -n store apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: { name: minio }
spec:
  selector: { matchLabels: { app: minio } }
  template:
    metadata: { labels: { app: minio } }
    spec:
      containers:
        - name: minio
          image: $minio_image
          env:
            - { name: MINIO_ROOT_USER, value: peat-test }
            - { name: MINIO_ROOT_PASSWORD, value: peat-test-secret }
            - { name: MINIO_DEFAULT_BUCKETS, value: peat }
          ports: [ { containerPort: 9000 } ]
          readinessProbe: { httpGet: { path: /minio/health/ready, port: 9000 } }
---
apiVersion: v1
kind: Service
metadata: { name: minio }
spec: { selector: { app: minio }, ports: [ { port: 9000 } ] }
EOF
records=${RECORDS:-kubernetes}
[ "$records" = postgres ] && k -n store apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: { name: records-db }
spec:
  selector: { matchLabels: { app: records-db } }
  template:
    metadata: { labels: { app: records-db } }
    spec:
      containers:
        - name: postgres
          image: $postgres_image
          env:
            - { name: POSTGRES_PASSWORD, value: peat-test }
            - { name: POSTGRES_DB, value: storage_controller }
          ports: [ { containerPort: 5432 } ]
          readinessProbe: { exec: { command: [ pg_isready, -U, postgres ] } }
---
apiVersion: v1
kind: Service
metadata: { name: records-db }
spec: { selector: { app: records-db }, ports: [ { port: 5432 } ] }
EOF

echo "== the install file"
# With the storage and compute images on a registry (no LOAD_IMAGES, no UPGRADE_FROM), the install file is made as the publish job makes a
# release's: from an image map of their digests (image-map.sh), and the Platform pins only the control image, so every other piece runs
# by digest from the map the operator is handed. The variables then name the images by digest, as everything after checks them.
map=''
if [ -z "${LOAD_IMAGES:-}" ] && [ -z "${UPGRADE_FROM:-}" ] && [[ $storage == */storage:* ]]; then
  registry=${storage%/storage:*}
  by_digest() { local d; d=$(docker buildx imagetools inspect --format '{{json .Manifest}}' "$1" | jq -r .digest); [[ $d =~ ^sha256:[0-9a-f]{64}$ ]] || fail "no digest for $1 on its registry ('$d')"; echo "$1@$d"; }
  storage=$(by_digest "$storage"); compute18=$(by_digest "$compute18"); compute19=$(by_digest "$compute19")
  map=$work/images.json
  jq -n --arg registry "$registry" --arg storage "$storage" --arg c18 "$compute18" --arg c19 "$compute19" \
    '{release: "ci", registry: $registry, storage: $storage, compute: {"18": $c18, "19": $c19}}' > "$map"
  echo "  the image map: $(jq -c . "$map")"
fi
(cd "$root/control" && bun src/install/install.ts --image "$control" ${map:+--images "$map"}) > "$work/peat.yaml"
k apply --server-side -f "$work/peat.yaml"
k -n peat-system rollout status deployment/peat-operator --timeout=180s

echo "== the platform: its namespace and the store's Secret first, then one Platform"
k get namespace peat >/dev/null 2>&1 || k create namespace peat  # the install file makes it
if [ -n "${ISSUER:-}" ]; then
  echo "== an issuer: cert-manager (a pinned release), and a ClusterIssuer of a throwaway authority"
  cert_manager=https://github.com/cert-manager/cert-manager/releases/download/v1.18.2/cert-manager.yaml
  curl -fsSLo "$work/cert-manager.yaml" "$cert_manager"
  echo "0546b64bc806237885ccc80e345bce1585eb2ec2f476a7af593f030abdb3a16f  $work/cert-manager.yaml" | sha256sum -c -
  k apply -f "$work/cert-manager.yaml" >/dev/null
  for d in cert-manager cert-manager-cainjector cert-manager-webhook; do k -n cert-manager rollout status "deployment/$d" --timeout=300s; done
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 -subj '/CN=peat issuer test' \
    -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' -keyout "$work/issuer.key" -out "$work/issuer.crt" 2>/dev/null
  k -n cert-manager create secret tls issuer-ca-keypair --cert="$work/issuer.crt" --key="$work/issuer.key"
  # the Secret the Platform names: the authority's certificate alone, its key is never given to the platform
  k -n peat create secret generic issuer-ca --from-file=ca.crt="$work/issuer.crt"
  # the webhook takes a moment after its pod is ready: the issuer is made until it is accepted
  t0=$(date +%s)
  until k apply -f - >/dev/null 2>&1 <<ISSUER_YAML
apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata: { name: ca-issuer }
spec: { ca: { secretName: issuer-ca-keypair } }
ISSUER_YAML
  do [ "$(since "$t0")" -lt 120 ] || fail 'the issuer was not accepted in 2 minutes'; sleep 3; done
  k wait --for=condition=Ready clusterissuer/ca-issuer --timeout=120s
fi
store_secret() { k -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID=peat-test --from-literal=AWS_SECRET_ACCESS_KEY=peat-test-secret; }
# a fresh install (no UPGRADE_FROM) meets what a newcomer can get wrong first: the Platform is applied before the store's Secret, and
# names a bucket the store does not have; each is said in its status with what to do, then put right
newcomer=''; first_bucket=peat
if [ -z "${UPGRADE_FROM:-}" ]; then newcomer=1; first_bucket=no-such-bucket; fi
[ -n "$newcomer" ] || store_secret
k -n store rollout status deployment/minio --timeout=180s
if [ "$records" = postgres ]; then
  k -n peat create secret generic records-db --from-literal=uri='postgresql://postgres:peat-test@records-db.store.svc:5432/storage_controller'
  k -n store rollout status deployment/records-db --timeout=180s
fi
k apply -f - <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Platform
metadata: { name: peat }
spec:
  release: ${UPGRADE_FROM:-ci}
  images: $(if [ -n "${UPGRADE_FROM:-}" ] || [ -n "$map" ]; then echo "{ control: \"$control\" }"; else echo "{ storage: \"$storage\", control: \"$control\", compute: { \"18\": \"$compute18\", \"19\": \"$compute19\" } }"; fi)
  spread: none
  objectStore: { endpoint: "http://minio.store.svc:9000", region: us-east-1, bucket: $first_bucket, credentialsSecret: peat-store }
  pageservers: { count: 1, storage: { hostPath: { path: /var/lib/peat/pageserver, create: true } } }
  safekeepers: { storage: { hostPath: { path: /var/lib/peat/safekeeper, create: true } } }
  controller: $(if [ "$records" = postgres ]; then echo '{ records: postgres, postgres: { urlSecret: records-db } }'; else echo '{ records: kubernetes }'; fi)
  gateways: { count: 1 }
  control: $(if [ -n "${CONTROL_OUTSIDE:-}" ]; then echo "{ replicas: 2, outside: { machines: [ ${control_machines[0]}, ${control_machines[1]} ], tolerations: [ { key: node-role.kubernetes.io/control-plane, operator: Exists, effect: NoSchedule } ] } }"; else echo '{ replicas: 1 }'; fi)
  computes: { idleAfter: 1m }
  databases: { deleteHold: 1h }$(if [ -n "${ISSUER:-}" ]; then printf '\n  certificates: { issuer: { name: ca-issuer, kind: ClusterIssuer } }\n  keys: { caSecret: issuer-ca }'; fi)
EOF
if [ -n "$newcomer" ]; then
  echo "== what a first install needs, said with what to do: the store's Secret, then the bucket"
  says() {  # <what> <text the status message must hold>
    local t0 m; t0=$(date +%s)
    until m=$(k get platform peat -o jsonpath='{.status.phase}: {.status.message}' 2>/dev/null) && grep -qF -- "$2" <<< "$m"; do
      [ "$(since "$t0")" -lt 90 ] || fail "the Platform did not say $1: $m"
      sleep 2
    done
    echo "  $(cut -c1-220 <<< "$m")"
  }
  says 'the store Secret is missing' "Failed: the store's Secret peat/peat-store is missing: make it with kubectl -n peat create secret generic peat-store --from-literal=AWS_ACCESS_KEY_ID="
  [ -z "$(k -n peat get deploy,sts -o name 2>/dev/null)" ] || fail 'pieces were made before the store Secret was there'
  store_secret >/dev/null
  says 'the bucket is not there' "Failed: the store at http://minio.store.svc:9000 answered for the bucket no-such-bucket (with the Secret peat/peat-store): NoSuchBucket"
  k get platform peat -o jsonpath='{.status.message}' | grep -q 'peat-test-secret' && fail 'the status shows the store secret key'
  k patch platform peat --type merge -p '{"spec":{"objectStore":{"bucket":"peat"}}}' >/dev/null
fi

echo "== every piece Ready"
t0=$(date +%s); phase=''
until [ "$phase" = Ready ]; do
  [ "$(since "$t0")" -lt 900 ] || fail "the platform was not Ready in 15 minutes: $(k get platform peat -o jsonpath='{.status.message}')"
  sleep 10
  phase=$(k get platform peat -o jsonpath='{.status.phase}' 2>/dev/null || true)
  echo "  $(since "$t0") s: ${phase:-none}: $(k get platform peat -o jsonpath='{.status.message}' 2>/dev/null | cut -c1-200)"
done
ready_s=$(since "$t0")
echo "  Ready $ready_s s after the Platform was applied; survives: $(k get platform peat -o jsonpath='{.status.survives}')"
k get platform peat -o jsonpath='{range .status.pieces[*]}{.kind} {.name} {.release} {.ready}{"\n"}{end}'

if [ -n "$map" ]; then
  echo "== the image map: the pieces the Platform does not pin run by digest"
  [ -n "$(k -n peat-system get deployment peat-operator -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="PEAT_RELEASE_IMAGES")].value}')" ] || fail 'the operator was not handed the image map'
  got=$(k -n peat get deployment storage-controller -o jsonpath='{.spec.template.spec.containers[0].image}')
  [ "$got" = "$storage" ] || fail "the storage controller runs $got, not the map's $storage"
  got=$(k -n peat get statefulset pageserver-w1 -o jsonpath='{.spec.template.spec.containers[0].image}')
  [ "$got" = "$storage" ] || fail "the pageserver runs $got, not the map's $storage"
  control_env() { k -n peat get deployment peat-control -o jsonpath="{.spec.template.spec.containers[0].env[?(@.name==\"$1\")].value}"; }
  [ "$(control_env STORAGE_IMAGE)" = "$storage" ] && [ "$(control_env COMPUTE_IMAGE)" = "$compute18" ] && [ "$(control_env COMPUTE_IMAGE_PG19)" = "$compute19" ] \
    || fail "the control layer is not told the map's images: storage $(control_env STORAGE_IMAGE), 18 $(control_env COMPUTE_IMAGE), 19 $(control_env COMPUTE_IMAGE_PG19)"
  [ "$(k get platform peat -o jsonpath='{.status.images.storage}')" = "$storage" ] || fail "the status records $(k get platform peat -o jsonpath='{.status.images.storage}'), not the map's storage image"
  echo "  the storage pieces, the control layer's settings and the status name the storage and compute images by digest"
fi

echo "== the ways out to the cluster itself, the operator's namespace closed, and the front door's way in"
api_ip=$(k -n default get endpointslice kubernetes -o jsonpath='{.endpoints[0].addresses[0]}')
api_port=$(k -n default get endpointslice kubernetes -o jsonpath='{.ports[0].port}')
node_ip=$(k get node "$node" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')
rule_to() {  # rule_to <namespace> <policy> <port> <cidr>: the policy's way out on that port names that range
  k -n "$1" get networkpolicy "$2" -o json | jq -e --argjson p "$3" --arg c "$4" '[.spec.egress[] | select(any(.ports[]?; .port == $p)) | .to[]?.ipBlock.cidr] | index($c) != null' >/dev/null
}
# the storage controller reaches the API server only with records kubernetes (with records postgres it reaches its database instead)
api_pieces=peat-control; [ "$records" = kubernetes ] && api_pieces="peat-control storage-controller"
for pol in $api_pieces; do
  rule_to peat "$pol" "$api_port" "$api_ip/32" || fail "$pol's way out to the API server does not name its endpoint $api_ip:$api_port: $(k -n peat get networkpolicy "$pol" -o json | jq -c '.spec.egress')"
  if rule_to peat "$pol" "$api_port" 0.0.0.0/0; then fail "$pol may still reach any address on $api_port"; fi
done
rule_to peat peat-control 10250 "$node_ip/32" || fail "the control layer's kubelet probe does not name the machine $node_ip"
if rule_to peat peat-control 10250 0.0.0.0/0; then fail 'the control layer may still reach any address on 10250'; fi
k -n peat-system get networkpolicy default-deny peat-operator peat-operator-store >/dev/null || fail "the operator's namespace is not closed by its rules"
door_from() { k -n peat-gateway get networkpolicy peat-gateway -o json | jq -c '[.spec.ingress[] | select(any(.ports[]?; .port == 5432)) | .from[] | .ipBlock.cidr // "pods"]'; }
[ "$(door_from)" = '["pods","0.0.0.0/0"]' ] || fail "the front door is not open to all by default: $(door_from)"
k patch platform peat --type merge -p '{"spec":{"gateways":{"allowFrom":["192.0.2.0/24"]}}}' >/dev/null
t0=$(date +%s); until [ "$(door_from)" = '["pods","192.0.2.0/24"]' ]; do [ "$(since "$t0")" -lt 60 ] || fail "gateways.allowFrom did not narrow the front door: $(door_from)"; sleep 2; done
k patch platform peat --type json -p '[{"op":"remove","path":"/spec/gateways/allowFrom"}]' >/dev/null
t0=$(date +%s); until [ "$(door_from)" = '["pods","0.0.0.0/0"]' ]; do [ "$(since "$t0")" -lt 60 ] || fail "the front door did not open to all again: $(door_from)"; sleep 2; done
echo "  $api_pieces reach the API server at $api_ip:$api_port only, the kubelet port at $node_ip only; peat-system closed; the front door narrowed by allowFrom and open again"

# each gateway reads its share of the places for a compute's closing connections from a file the operator keeps (gateways.count is 1: 10)
share=$(k -n peat-gateway exec deploy/peat-gateway -- cat /etc/peat-gateway/compute-close-limit) && [ "$share" = 10 ] || fail "a gateway is not told its share of a compute's closing connections: ${share:-nothing}"

echo "== steady: the operator writes nothing to a settled platform"
# the spec of every object it made (a generation where the kind has one, else the resourceVersion), read twice, three passes apart
sel='app.kubernetes.io/managed-by=peat-operator'
made_now() {
  k get deploy,sts,job,networkpolicy -A -l "$sel" -o jsonpath='{range .items[*]}{.kind}/{.metadata.namespace}/{.metadata.name} {.metadata.generation}{"\n"}{end}'
  k get validatingadmissionpolicy,validatingadmissionpolicybinding -l "$sel" -o jsonpath='{range .items[*]}{.kind}/{.metadata.name} {.metadata.generation}{"\n"}{end}'
  k get svc,configmap,secret,serviceaccount,role,rolebinding -A -l "$sel" -o jsonpath='{range .items[*]}{.kind}/{.metadata.namespace}/{.metadata.name} {.metadata.resourceVersion}{"\n"}{end}'
}
sleep 15; made_now | sort > "$work/steady-1"
sleep 35; made_now | sort > "$work/steady-2"
if ! diff -q "$work/steady-1" "$work/steady-2" >/dev/null; then diff "$work/steady-1" "$work/steady-2" | head -20; fail 'the operator changed objects of a settled platform'; fi
echo "  $(wc -l < "$work/steady-1" | tr -d ' ') objects of the operator's unchanged over three of its passes"

echo "== the guards, judged by the cluster's own API server, as the control layer's account"
as=(--as=system:serviceaccount:peat:peat-control)
refused() { # refused <words the refusal must hold> <kubectl arguments...>
  local want=$1; shift
  if out=$(k "${as[@]}" "$@" --dry-run=server 2>&1); then fail "the control layer's account was allowed: $*"; fi
  grep -q "$want" <<< "$out" || fail "refused for another reason than \"$want\": $out"
  echo "  refused: $* ($want)"
}
k "${as[@]}" taint node "$node" peat.zabaca.com/dead=true:NoSchedule --dry-run=server >/dev/null || fail 'the dead taint was refused on a platform machine'
echo '  allowed: the dead taint on a platform machine'
refused 'not its labels' label node "$node" example.com/extra=1
refused 'it may not cordon a node' patch node "$node" -p '{"spec":{"unschedulable":true}}'
refused 'not another taint' taint node "$node" example.com/other=true:NoSchedule
refused 'ClusterIP or ExternalName only' -n peat-db create service nodeport outside --tcp=5432:5432
refused "only of the platform's storage image" -n peat create -f - <<EOF
apiVersion: apps/v1
kind: StatefulSet
metadata: { name: not-a-safekeeper }
spec:
  serviceName: x
  selector: { matchLabels: { app: x } }
  template:
    metadata: { labels: { app: x } }
    spec: { containers: [ { name: x, image: docker.io/library/busybox:1.37 } ] }
EOF
# a compute of an image the guard does not list, as one made on the release before an upgrade is: it may be stopped, never moved to another such image
k -n peat-compute apply -f - >/dev/null <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: { name: guard-probe }
spec:
  replicas: 0
  selector: { matchLabels: { app: guard-probe } }
  template:
    metadata: { labels: { app: guard-probe } }
    spec: { automountServiceAccountToken: false, containers: [ { name: compute, image: docker.io/library/busybox:1.37 } ] }
EOF
k "${as[@]}" -n peat-compute patch deployment guard-probe --type merge -p '{"spec":{"replicas":1}}' --dry-run=server >/dev/null || fail "a change that keeps a compute's image was refused"
echo "  allowed: a change that keeps a compute's image, one the guard does not list"
refused "only of the platform's compute images" -n peat-compute patch deployment guard-probe --type json -p '[{"op":"replace","path":"/spec/template/spec/containers/0/image","value":"docker.io/library/busybox:1.36"}]'
k -n peat-compute delete deployment guard-probe --wait=false >/dev/null

echo "== the operator's own rights, as the API server grants them"
op=(--as=system:serviceaccount:peat-system:peat-operator)
can() { k "${op[@]}" auth can-i "$@" 2>/dev/null || true; }
expect_can() { [ "$(can "${@:2}")" = "$1" ] || fail "the operator's account: can-i ${*:2} is not $1"; }
expect_can no delete namespaces
expect_can no list secrets -A
expect_can yes get secrets -n shop
expect_can no delete secrets -n shop
expect_can yes delete secrets -n peat
expect_can yes list secrets -n peat-compute
# patch on pods: held in the platform namespace alone, for the one grant that needs it (the control layer's, with control.outside)
expect_can yes patch pods -n peat
expect_can no patch pods -n peat-compute
expect_can no patch pods -n kube-system
expect_can no create pods/x --subresource=exec -n kube-system
expect_can yes create pods/x --subresource=exec -n peat-compute
expect_can yes delete validatingadmissionpolicies/peat-control-keeps-to-peat-nodes
expect_can no delete validatingadmissionpolicies/someone-elses
echo "  no namespace deleted; Secrets everywhere read, made and patched only, the rest in the platform's namespaces; exec in the compute namespace only; its own admission policies only"

echo "== the kinds' rules, judged by the cluster's own API server"
kind_refused() { # kind_refused <words the refusal must hold>, the object on standard input
  local want=$1 out
  if out=$(k apply --dry-run=server -f - 2>&1); then fail "the API server admitted an object its kind refuses ($want)"; fi
  grep -q "$want" <<< "$out" || fail "refused for another reason than \"$want\": $out"
  echo "  refused: $want"
}
kind_refused 'at is the moment of a parent' <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata: { name: rule-at, namespace: peat-db }
spec: { at: "2026-12-01T00:00:00Z" }
EOF
# a throwaway database is never mixed with the history it does not keep, and is not rolled warm
kind_refused 'a throwaway database keeps no history' <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata: { name: rule-throwaway-at, namespace: peat-db }
spec: { parent: rule-parent, at: "2026-12-01T00:00:00Z", throwaway: true }
EOF
kind_refused 'a throwaway database keeps no history' <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata: { name: rule-throwaway-replica, namespace: peat-db }
spec: { replicaOf: rule-parent, throwaway: true }
EOF
kind_refused 'a throwaway database is not rolled warm' <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata: { name: rule-throwaway-rollover, namespace: peat-db }
spec: { throwaway: true, requests: { rollover: now } }
EOF
kind_refused 'the namespaces cannot change' <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Platform
metadata: { name: peat }
spec:
  release: ci
  namespaces: { platform: elsewhere }
  objectStore: { endpoint: "http://minio.store.svc:9000", bucket: peat, credentialsSecret: peat-store }
EOF
kind_refused 'adopt is not in this release' <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Platform
metadata: { name: peat }
spec:
  release: ${UPGRADE_FROM:-ci}
  objectStore: { endpoint: "http://minio.store.svc:9000", bucket: peat, credentialsSecret: peat-store }
  adopt: [{ kind: Deployment, namespace: peat, name: storage-broker }]
EOF

# The tunnels to the control layer and the front door. kubectl port-forward ends when its stream is lost (seen under a client that
# reconnects ten times a second), so each runs in a loop that starts it again, its errors kept for the failure dump, and every step
# from here on first checks that both answer.
tunnel() { # tunnel <name> <namespace> <service> <ports>
  # (|| true: under set -e an ended kubectl would end the loop with it)
  ( while :; do k -n "$2" port-forward "svc/$3" "$4" >>"$work/tunnel-$1.log" 2>&1 || true; echo "$(date -u +%H:%M:%S) ended; started again" >>"$work/tunnel-$1.log"; sleep 1; done ) &
  pids+=($!)
  eval "tunnel_$1=$!"
}
# a port-forward is held to the one pod it picked: after that pod goes (a rollout), its kubectl is ended so the loop starts it on a new one
retunnel() { # retunnel <name> <port>
  local pid; eval "pid=\$tunnel_$1"
  pkill -P "$pid" 2>/dev/null || true
  sleep 2; tunnel_up "$2"
}
tunnel_up() { # tunnel_up <port>: it accepts a connection within 30 s
  local t0; t0=$(date +%s)
  until (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; do [ "$(since "$t0")" -lt 30 ] || fail "the tunnel to port $1 does not answer"; sleep 1; done
}
step() { echo "== $*"; tunnel_up 18080; tunnel_up 15432; }
# Every psql to the front door goes through the tunnel above, and the tunnel is down for a second or two each time kubectl ends it (a
# connection the front door resets ends the whole forward: "lost connection to pod", seen 2026-12-13 and 2026-12-14), so a psql that
# comes in that gap is refused at the local port. Nothing else listens on 15432, so that refusal says the tunnel is being started again
# and never anything about the database: this psql tries again for up to 30 s, the tunnel loop's own restart. Any other failure (a
# timeout, a closed connection, an error from the server, a refusal that lasts) is returned as it came, so a database that never
# answers still fails its step, and its retry loop's own limit still holds.
psql() {
  local t0 rc errf; t0=$(date +%s); errf=$(mktemp "$work/psql-error.XXXXXX")
  while :; do
    rc=0; command psql "$@" 2>"$errf" || rc=$?
    if [ "$rc" != 0 ] && grep -q 'connection to server at "127.0.0.1", port 15432 failed: Connection refused' "$errf" && [ "$(since "$t0")" -lt 30 ]; then sleep 1; continue; fi
    cat "$errf" >&2; rm -f "$errf"; return "$rc"
  done
}
# The same for a call to the control layer's or the storage controller's tunnel (curl's exit 7: nothing accepted the connection at the
# local port, which is the tunnel being started again); a call to any other address, and any answer of the server, is returned as it came.
curl() {
  local t0 rc; t0=$(date +%s)
  while :; do
    rc=0; command curl "$@" || rc=$?
    if [ "$rc" = 7 ] && case " $* " in *' localhost:18080/'*|*' localhost:21234/'*) true;; *) false;; esac && [ "$(since "$t0")" -lt 30 ]; then sleep 1; continue; fi
    return "$rc"
  done
}

echo "== a database, through the control layer"
tunnel control peat peat-control 18080:8080
tunnel front peat-gateway pg-front 15432:5432
tunnel_up 18080; tunnel_up 15432
made=$(curl -fsS -X POST localhost:18080/db -H 'content-type: application/json' -d '{"name":"first"}') || fail "the control layer did not make a database"
echo "  $made" | cut -c1-300
k -n peat-db get configmap peat-ca -o jsonpath='{.data.ca\.crt}' > "$work/ca.crt"
password=$(k -n peat get secret db-first-login -o jsonpath='{.data.password}' | base64 -d)
conn="host=first.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/ca.crt connect_timeout=30"
sql() { PGPASSWORD="$password" psql "$conn" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }

t0=$(date +%s); until sql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 300 ] || fail 'the new database did not answer in 5 minutes'; sleep 3; done
first_s=$(since "$t0")
sql 'create table t (id int primary key, payload text)'
sql "insert into t select g, md5(g::text) from generate_series(1, 100000) g"
[ "$(sql 'select count(*) from t')" = 100000 ] || fail 'the rows written were not read back'
echo "  first answer $first_s s after the make; 100000 rows written and read back with verify-full"
# whether a database is throwaway is said when it is made: a database that keeps its history cannot be changed into one
kind_refused 'throwaway cannot change' <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata: { name: first, namespace: peat-db }
spec: { throwaway: true }
EOF
# the pooled address: the same database by its second name (the pooler in each gateway, TLS ended at the front door with the platform's own certificate for that name): one connection made, a row written and read back,
# and the row seen by the direct address too
pooled_sql() { PGPASSWORD="$password" psql "host=first-pooled.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until pooled_sql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail "the pooled address of the first database did not answer in 3 minutes: $(pooled_sql 'select 1' 2>&1 | tail -2)"; sleep 3; done
# its own table: the steps after this one count the rows of `t`
pooled_sql 'create table pooled_t (payload text)'
pooled_sql "insert into pooled_t values ('through the pooler')"
[ "$(pooled_sql 'select payload from pooled_t')" = 'through the pooler' ] || fail 'the row written through the pooled address was not read back through it'
[ "$(sql 'select payload from pooled_t')" = 'through the pooler' ] || fail 'the row written through the pooled address was not seen through the direct one'
echo "  the pooled address: a connection made, a row written and read back through it, and seen on the direct address"
if [ -n "${CONTROL_OUTSIDE:-}" ]; then
  echo "== the control layer on machines outside the platform's: one pod on each, one acting and the Service's only endpoint, and a handover"
  control_pods() { k -n peat get pods -l app=peat-control -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.nodeName}{" "}{.metadata.deletionTimestamp}{"\n"}{end}'; }
  acting() { k -n peat get pods -l app=peat-control,peat.zabaca.com/acting=true -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'; }
  endpoints() { k -n peat get endpointslice -l kubernetes.io/service-name=peat-control -o jsonpath='{range .items[*].endpoints[?(@.conditions.ready==true)]}{.targetRef.name}{"\n"}{end}'; }
  on=$(control_pods | awk 'NF == 2 { print $2 }' | sort | tr '\n' ' ')
  want=$(printf '%s\n' "${control_machines[@]}" | sort | tr '\n' ' ')
  [ "$on" = "$want" ] || fail "the control layer's pods are on '$on', not one on each of '$want'"
  # the Role the operator wrote for the control layer was accepted (the install file gives the operator patch on pods): the control layer may label its own pod
  [ "$(k auth can-i patch pods -n peat --as=system:serviceaccount:peat:peat-control)" = yes ] || fail 'the control layer may not patch pods in its namespace'
  [ "$(k auth can-i patch pods -n peat-compute --as=system:serviceaccount:peat:peat-control)" = no ] || fail 'the control layer may patch pods in the compute namespace'
  one_acting() { # one_acting <seconds>: exactly one pod carries the label, and it is the Service's one endpoint
    local t0 a; t0=$(date +%s)
    until a=$(acting) && [ -n "$a" ] && [ "$(wc -l <<< "$a" | tr -d ' ')" = 1 ] && [ "$(endpoints)" = "$a" ]; do
      [ "$(since "$t0")" -lt "$1" ] || fail "not exactly one control layer pod is the acting one and the Service's endpoint (acting: $(acting | tr '\n' ' '); endpoints: $(endpoints | tr '\n' ' '))"
      sleep 1
    done
    echo "$a"
  }
  first_acting=$(one_acting 60)
  echo "  two pods, on $on; $first_acting is the acting one and the Service's only endpoint"
  # a handover as a drain makes it: the acting pod is deleted (SIGTERM: it gives the lease up) and the other pod takes the lease and the label
  t0=$(date +%s.%N)
  k -n peat delete pod "$first_acting" --wait=false >/dev/null
  t1=$(date +%s)
  until a=$(acting | grep -vx "$first_acting" | head -1) && [ -n "$a" ] && [ "$(endpoints | grep -vx "$first_acting" | head -1)" = "$a" ]; do
    [ "$(since "$t1")" -lt 60 ] || fail "the other control layer pod did not become the acting one in 60 s after $first_acting was deleted (acting: $(acting | tr '\n' ' '); endpoints: $(endpoints | tr '\n' ' '))"
    sleep 0.5
  done
  gap=$(awk -v now="$(date +%s.%N)" -v then="$t0" 'BEGIN { printf "%.1f", now - then }')
  echo "  $a took the lease and the label ${gap} s after the acting pod was deleted"
  # under the ten seconds of the lease: a lease that was run out (not given up as the pod stopped) cannot be taken sooner
  awk -v g="$gap" 'BEGIN { exit !(g < 10) }' || fail "the other control layer pod took ${gap} s to act after the acting pod was deleted: the lease was run out, not given up (it lasts 10 s)"
  k -n peat get lease peat-control-leader -o jsonpath='{.spec.holderIdentity}' | grep -qx "$a" || fail "the lease is held by $(k -n peat get lease peat-control-leader -o jsonpath='{.spec.holderIdentity}'), not by $a"
  # the Deployment makes the pod again, on the machine that was left; it is not acting, and the Service still has the one endpoint
  t1=$(date +%s); until [ "$(control_pods | awk 'NF == 2' | wc -l | tr -d ' ')" = 2 ] && [ "$(k -n peat get pods -l app=peat-control -o jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{.metadata.name}{" "}{.metadata.deletionTimestamp}{"\n"}{end}' | awk 'NF == 1' | wc -l | tr -d ' ')" = 2 ]; do
    [ "$(since "$t1")" -lt 180 ] || fail 'the control layer did not have two ready pods again in 180 s'; sleep 2
  done
  [ "$(one_acting 30)" = "$a" ] || fail 'the acting pod changed when the replacement came up'
  # the control layer still answers through its Service, and the database is still there
  retunnel control 18080
  curl -fsS localhost:18080/dbs | grep -q first || fail 'the control layer does not list the first database through its Service after the handover'
  echo "  the pod is made again on its machine; $a is still the one acting; the control layer answers through the Service; the run ends here"
  exit 0
fi
if [ -n "${ISSUER:-}" ]; then
  # the issuer's platform: the pooled name's certificate is one the issuer made (not the platform's own authority's), and peat-ca is the issuer's certificate
  [ "$(k -n peat-compute get certificate pooled-tls-first -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" = True ] || fail "the issuer did not make the pooled name's certificate"
  [ "$(k -n peat-compute get certificate pooled-tls-first -o jsonpath='{.spec.issuerRef.name}')" = ca-issuer ] || fail "the pooled name's certificate is not the issuer's"
  [ "$(cat "$work/ca.crt")" = "$(cat "$work/issuer.crt")" ] || fail "peat-ca does not carry the issuer's certificate"
  echo "  the issuer's platform: both addresses verified (sslmode=verify-full) against the issuer's own certificate; the run ends here"
  exit 0
fi
if [ -n "$map" ]; then
  got=$(k -n peat-compute get pods -l compute=first -o jsonpath='{.items[0].spec.containers[0].image}')
  [ "$got" = "$compute18" ] || [ "$got" = "$compute19" ] || fail "the first database's compute runs $got, not one of the map's compute images"
fi
first_host=$(k get database -A -o jsonpath='{range .items[?(@.metadata.name=="first")]}{.status.host}{end}')
[ "$first_host" = first.peat-db.svc ] || fail "kubectl get database shows Host '$first_host' for first, not first.peat-db.svc"

if [ "$records" = kubernetes ]; then
  step "the storage controller's pod deleted and made again: the new one leads at its own address, the copy current, a new database attached"
  old_ctl=$(k -n peat get pods -l app=storage-controller -o jsonpath='{.items[0].metadata.name}')
  k -n peat delete pod "$old_ctl" --wait=false >/dev/null
  t0=$(date +%s); until new_ctl=$(ready_pod peat app=storage-controller) && [ -n "$new_ctl" ] && [ "$new_ctl" != "$old_ctl" ]; do [ "$(since "$t0")" -lt 180 ] || fail 'no new storage controller was ready in 180 s'; sleep 2; done
  new_ip=$(k -n peat get pod "$new_ctl" -o jsonpath='{.status.podIP}')
  # the Leader record names the new pod by its own address, not the Service's
  t0=$(date +%s); until case "$(k -n peat get leaders.storagecontroller.peat.zabaca.com leader -o jsonpath='{.spec.address}' 2>/dev/null)" in "http://$new_ip:1234"*) true;; *) false;; esac; do
    [ "$(since "$t0")" -lt 60 ] || fail "the Leader record does not name the new controller ($new_ip): $(k -n peat get leaders.storagecontroller.peat.zabaca.com leader -o jsonpath='{.spec.address}' 2>&1)"
    sleep 2
  done
  # the copy in the store is written by the new leader: nothing behind (the pod's own port, so no network rule stands between)
  k -n peat port-forward "pod/$new_ctl" 21234:1234 >>"$work/tunnel-controller.log" 2>&1 &
  pids+=($!); ctl_tunnel=$!
  tunnel_up 21234
  t0=$(date +%s); until [ "$(curl -fsS localhost:21234/metrics 2>/dev/null | awk '/^storage_controller_records_copy_behind_seconds /{print $2}')" = 0 ]; do
    [ "$(since "$t0")" -lt 60 ] || fail "the new leader's copy of the records is behind: $(curl -fsS localhost:21234/metrics 2>&1 | grep records_copy_behind | head -3)"
    sleep 2
  done
  kill "$ctl_tunnel" 2>/dev/null || true
  sleep 30
  curl -fsS -X POST localhost:18080/db -H 'content-type: application/json' -d '{"name":"handover"}' >/dev/null || fail 'no database was made after the controller was replaced'
  ho_password=$(k -n peat get secret db-handover-login -o jsonpath='{.data.password}' | base64 -d)
  t0=$(date +%s); until [ "$(PGPASSWORD="$ho_password" psql "host=handover.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/ca.crt connect_timeout=30" -XAtqc 'select 1' 2>/dev/null)" = 1 ]; do [ "$(since "$t0")" -lt 300 ] || fail 'the database made after the controller was replaced did not answer'; sleep 3; done
  echo "  $new_ctl leads at $new_ip, its copy current; a database made 30 s after it answers"
fi

step "a pageserver's folder wiped under it: it restarts by itself, makes the folder again, and the database answers"
restarts() { k -n peat get pod pageserver-w1-0 -o jsonpath='{.status.containerStatuses[0].restartCount}'; }
before_restarts=$(restarts)
k -n peat exec pageserver-w1-0 -c pageserver -- rm -rf /vol/neon
t0=$(date +%s); until [ "$(restarts)" -gt "$before_restarts" ] && [ "$(k -n peat get pod pageserver-w1-0 -o jsonpath='{.status.containerStatuses[0].ready}')" = true ]; do
  [ "$(since "$t0")" -lt 180 ] || fail "the pageserver whose folder was wiped did not restart and come back by itself in 180 s"
  sleep 2
done
heal_s=$(since "$t0")
k -n peat exec pageserver-w1-0 -c pageserver -- test -f /vol/neon/identity.toml || fail 'the restarted pageserver did not make its folder again'
t0=$(date +%s); until [ "$(sql 'select count(*) from t' 2>/dev/null)" = 100000 ]; do [ "$(since "$t0")" -lt 300 ] || fail 'the database did not answer with its rows after the pageserver came back'; sleep 3; done
echo "  restarted by itself and Ready in $heal_s s with its folder made again; first reads its 100000 rows"

step "asleep, then woken by a connection"
curl -fsS -X POST localhost:18080/db/first/stop >/dev/null || fail 'the stop was refused'
t0=$(date +%s); while k -n peat-compute get pods -l compute=first -o name 2>/dev/null | grep -q .; do [ "$(since "$t0")" -lt 120 ] || fail 'the compute did not go'; sleep 2; done
t0=$(date +%s)
count=$(sql 'select count(*) from t') || fail 'the sleeping database did not wake for a connection'
wake_s=$(since "$t0")
[ "$count" = 100000 ] || fail "after the wake the count was $count"
echo "  woken in $wake_s s by a connection; the rows are all there"

step "a database as an object, in a namespace of its own"
k create namespace shop
dbobj() { k apply -f - <<EOF
apiVersion: peat.zabaca.com/v1alpha1
kind: Database
metadata: { name: $1, namespace: shop }
spec: { $2 }
EOF
}
phase_is() { # phase_is <db> <phase> <seconds>
  local t0; t0=$(date +%s)
  until [ "$(k -n shop get database "$1" -o jsonpath='{.status.phase}' 2>/dev/null)" = "$2" ]; do
    [ "$(since "$t0")" -lt "$3" ] || fail "$1 was not $2 in $3 s: $(k -n shop get database "$1" -o jsonpath='{.status.message}' 2>/dev/null)"
    sleep 2
  done
}
dbobj orders ''
phase_is orders Ready 120
t0=$(date +%s); until k -n shop get secret orders-login >/dev/null 2>&1 && k -n shop get configmap peat-ca >/dev/null 2>&1; do [ "$(since "$t0")" -lt 60 ] || fail 'the login and the certificate were not published beside the Database'; sleep 2; done
t0=$(date +%s); until [ "$(k -n shop get database orders -o jsonpath='{.status.loginSecret}/{.status.caConfigMap}')" = 'orders-login/peat-ca' ]; do [ "$(since "$t0")" -lt 60 ] || fail 'the status does not name the login and the certificate'; sleep 2; done
k -n shop get configmap peat-ca -o jsonpath='{.data.ca\.crt}' > "$work/shop-ca.crt"
shop_password=$(k -n shop get secret orders-login -o jsonpath='{.data.password}' | base64 -d)
shop_host=$(k -n shop get secret orders-login -o jsonpath='{.data.host}' | base64 -d)
shop() { PGPASSWORD="$shop_password" psql "host=$2 hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/shop-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until shop 'select 1' "$shop_host" >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'orders did not answer'; sleep 3; done
shop 'create table items (id int primary key)' "$shop_host"
shop 'insert into items select generate_series(1, 1000)' "$shop_host"
sleep 2; moment=$(date -u +%Y-%m-%dT%H:%M:%SZ); sleep 2
shop 'insert into items select generate_series(1001, 3000)' "$shop_host"
echo "  orders: made as an object, its login and the authority's certificate published in shop, 3000 rows (1000 before $moment)"

step "a branch and a restore to a moment"
dbobj orders-dev 'parent: orders'
dbobj orders-then "parent: orders, at: \"$moment\""
phase_is orders-dev Ready 120
phase_is orders-then Ready 120
t0=$(date +%s); until shop 'select 1' orders-dev.peat-db.svc >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'orders-dev did not answer'; sleep 3; done
[ "$(shop 'select count(*) from items' orders-dev.peat-db.svc)" = 3000 ] || fail "the branch does not read its parent's rows"
t0=$(date +%s); until shop 'select 1' orders-then.peat-db.svc >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'orders-then did not answer'; sleep 3; done
then_count=$(shop 'select count(*) from items' orders-then.peat-db.svc)
[ "$then_count" = 1000 ] || fail "the restore to $moment reads $then_count rows, not the 1000 of that moment"
[ "$(shop 'select count(*) from items' "$shop_host")" = 3000 ] || fail 'the parent changed'
echo "  the branch reads 3000 rows; the restore to $moment reads 1000; orders still 3000"

step "an existing child reset from its parent, and a database restored in place to a time and an LSN"
dbobj orders-reset 'parent: orders'
phase_is orders-reset Ready 120
t0=$(date +%s); until shop 'select 1' orders-reset.peat-db.svc >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'orders-reset did not answer'; sleep 3; done
shop 'insert into items values (4000)' orders-reset.peat-db.svc
identity=$(k -n shop get database orders-reset -o jsonpath='{.metadata.name}/{.status.host}/{.status.port}/{.status.loginSecret}')
old_timeline=$(k -n shop get database orders-reset -o jsonpath='{.status.timeline}')
reset_id=$(date -u +%Y-%m-%dT%H:%M:%SZ)
k -n shop patch database orders-reset --type merge -p "{\"spec\":{\"requests\":{\"reset\":\"$reset_id\"}}}" >/dev/null
t0=$(date +%s); until [ "$(k -n shop get database orders-reset -o jsonpath='{.status.repoint.state}')" = switching ]; do [ "$(since "$t0")" -lt 60 ] || fail "orders-reset did not reach the switch: $(k -n shop get database orders-reset -o jsonpath='{.status.message}')"; sleep 0.25; done
k -n peat delete pod -l app=peat-control --wait=false >/dev/null
k -n peat rollout status deployment/peat-control --timeout=120s >/dev/null
t0=$(date +%s); until [ "$(k -n shop get database orders-reset -o jsonpath='{.status.answered.reset}')" = "$reset_id" ]; do [ "$(since "$t0")" -lt 180 ] || fail "orders-reset did not answer reset: $(k -n shop get database orders-reset -o yaml | sed -n '/^status:/,$p')"; sleep 2; done
[ "$(k -n shop get database orders-reset -o jsonpath='{.status.repoint.state}')" = done ] || fail "orders-reset refused or failed: $(k -n shop get database orders-reset -o jsonpath='{.status.message}')"
[ "$(k -n shop get database orders-reset -o jsonpath='{.metadata.name}/{.status.host}/{.status.port}/{.status.loginSecret}')" = "$identity" ] || fail "reset changed orders-reset's connection identity"
[ "$(k -n shop get database orders-reset -o jsonpath='{.status.timeline}')" != "$old_timeline" ] || fail 'reset did not switch orders-reset to a new timeline'
t0=$(date +%s); until [ "$(shop 'select count(*) from items' orders-reset.peat-db.svc 2>/dev/null)" = 3000 ]; do [ "$(since "$t0")" -lt 180 ] || fail 'the reset child did not return to its parent state'; sleep 3; done
k -n shop delete database orders-reset --timeout=120s >/dev/null

dbobj orders-in-place ''
phase_is orders-in-place Ready 120
in_place_host=orders-in-place.peat-db.svc
# the login is published by the operator, after the control layer has made the database: Ready does not say it is there yet
t0=$(date +%s); until k -n shop get secret orders-in-place-login >/dev/null 2>&1; do [ "$(since "$t0")" -lt 60 ] || fail 'orders-in-place has no login'; sleep 2; done
in_place_password=$(k -n shop get secret orders-in-place-login -o jsonpath='{.data.password}' | base64 -d)
in_place() { PGPASSWORD="$in_place_password" psql "host=$2 hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/shop-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until in_place 'select 1' "$in_place_host" >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'orders-in-place did not answer'; sleep 3; done
in_place 'create table points (id int primary key)' "$in_place_host"
in_place 'insert into points values (1)' "$in_place_host"
sleep 2; restore_at=$(date -u +%Y-%m-%dT%H:%M:%SZ); sleep 2
in_place 'insert into points values (2)' "$in_place_host"
identity=$(k -n shop get database orders-in-place -o jsonpath='{.metadata.name}/{.status.host}/{.status.port}/{.status.loginSecret}')
restore_id=$(date -u +%Y-%m-%dT%H:%M:%SZ)
k -n shop patch database orders-in-place --type merge -p "{\"spec\":{\"requests\":{\"restore\":{\"id\":\"$restore_id\",\"source\":\"orders-in-place\",\"at\":\"$restore_at\"}}}}" >/dev/null
t0=$(date +%s); until [ "$(k -n shop get database orders-in-place -o jsonpath='{.status.answered.restore}')" = "$restore_id" ]; do [ "$(since "$t0")" -lt 180 ] || fail "orders-in-place did not answer timestamp restore: $(k -n shop get database orders-in-place -o yaml | sed -n '/^status:/,$p')"; sleep 2; done
[ "$(k -n shop get database orders-in-place -o jsonpath='{.metadata.name}/{.status.host}/{.status.port}/{.status.loginSecret}')" = "$identity" ] || fail "timestamp restore changed orders-in-place's connection identity"
t0=$(date +%s); until [ "$(in_place 'select count(*) from points' "$in_place_host" 2>/dev/null)" = 1 ]; do [ "$(since "$t0")" -lt 180 ] || fail "timestamp restore did not return to the point ($restore_at)"; sleep 3; done
in_place 'insert into points values (3)' "$in_place_host"
restore_lsn=$(in_place 'select pg_current_wal_lsn()' "$in_place_host")
sleep 2
in_place 'insert into points values (4)' "$in_place_host"
restore_id=$(date -u +%Y-%m-%dT%H:%M:%SZ)
k -n shop patch database orders-in-place --type merge -p "{\"spec\":{\"requests\":{\"restore\":{\"id\":\"$restore_id\",\"source\":\"orders-in-place\",\"at\":\"$restore_lsn\"}}}}" >/dev/null
t0=$(date +%s); until [ "$(k -n shop get database orders-in-place -o jsonpath='{.status.answered.restore}')" = "$restore_id" ]; do [ "$(since "$t0")" -lt 180 ] || fail "orders-in-place did not answer LSN restore: $(k -n shop get database orders-in-place -o yaml | sed -n '/^status:/,$p')"; sleep 2; done
t0=$(date +%s); until [ "$(in_place 'select count(*) from points' "$in_place_host" 2>/dev/null)" = 2 ]; do [ "$(since "$t0")" -lt 180 ] || fail "LSN restore did not return to $restore_lsn (wanted rows 1 and 3)"; sleep 3; done
echo "  reset discarded its child-only row; in-place restore reached a timestamp and LSN, with the name, host, port and login unchanged"

step "a restore in place that keeps what it replaces as a database, and the way back to it"
# the rows are 1 and 3; 5 and 6 are written, the restore goes back to just after 5, and 6 is what the kept copy holds
in_place 'insert into points values (5)' "$in_place_host"
sleep 2; keep_at=$(date -u +%Y-%m-%dT%H:%M:%SZ); sleep 2
in_place 'insert into points values (6)' "$in_place_host"
identity=$(k -n shop get database orders-in-place -o jsonpath='{.metadata.name}/{.status.host}/{.status.port}/{.status.loginSecret}')
keep_id=$(date -u +%Y-%m-%dT%H:%M:%SZ)
k -n shop patch database orders-in-place --type merge -p "{\"spec\":{\"requests\":{\"restore\":{\"id\":\"$keep_id\",\"source\":\"orders-in-place\",\"at\":\"$keep_at\",\"preserveAs\":\"orders-in-place-before\"}}}}" >/dev/null
t0=$(date +%s); until [ "$(k -n shop get database orders-in-place -o jsonpath='{.status.answered.restore}')" = "$keep_id" ]; do [ "$(since "$t0")" -lt 180 ] || fail "orders-in-place did not answer the restore that keeps a copy: $(k -n shop get database orders-in-place -o yaml | sed -n '/^status:/,$p')"; sleep 2; done
[ "$(k -n shop get database orders-in-place -o jsonpath='{.status.repoint.state}')" = done ] || fail "the restore that keeps a copy was refused or failed: $(k -n shop get database orders-in-place -o jsonpath='{.status.message}')"
[ "$(k -n shop get database orders-in-place -o jsonpath='{.status.repoint.preservedAs}')" = orders-in-place-before ] || fail "the restore did not say where it kept what it replaced: $(k -n shop get database orders-in-place -o jsonpath='{.status.repoint}')"
[ "$(k -n shop get database orders-in-place -o jsonpath='{.metadata.name}/{.status.host}/{.status.port}/{.status.loginSecret}')" = "$identity" ] || fail "the restore that keeps a copy changed orders-in-place's connection identity"
t0=$(date +%s); until [ "$(in_place 'select count(*) from points' "$in_place_host" 2>/dev/null)" = 3 ]; do [ "$(since "$t0")" -lt 180 ] || fail "the restore that keeps a copy did not return to $keep_at (wanted rows 1, 3 and 5)"; sleep 3; done
kept_host=orders-in-place-before.peat-db.svc
[ "$(k -n shop get database orders-in-place-before -o jsonpath='{.status.timeline}')" != "$(k -n shop get database orders-in-place -o jsonpath='{.status.timeline}')" ] || fail 'the kept copy names the restored timeline'
t0=$(date +%s); until [ "$(in_place 'select count(*) from points' "$kept_host" 2>/dev/null)" = 4 ]; do [ "$(since "$t0")" -lt 180 ] || fail "the kept copy does not hold the four rows orders-in-place held when it was restored: $(in_place 'select count(*) from points' "$kept_host" 2>&1 | tail -1)"; sleep 3; done
# the way back: the copy as it stands (the merge patch takes the moment and the name of the request before it away)
back_id=$(date -u +%Y-%m-%dT%H:%M:%SZ)
k -n shop patch database orders-in-place --type merge -p "{\"spec\":{\"requests\":{\"restore\":{\"id\":\"$back_id\",\"source\":\"orders-in-place-before\",\"at\":null,\"preserveAs\":null}}}}" >/dev/null
t0=$(date +%s); until [ "$(k -n shop get database orders-in-place -o jsonpath='{.status.answered.restore}')" = "$back_id" ]; do [ "$(since "$t0")" -lt 180 ] || fail "orders-in-place did not answer the way back: $(k -n shop get database orders-in-place -o yaml | sed -n '/^status:/,$p')"; sleep 2; done
[ "$(k -n shop get database orders-in-place -o jsonpath='{.status.repoint.state}')" = done ] || fail "the way back was refused or failed: $(k -n shop get database orders-in-place -o jsonpath='{.status.message}')"
[ "$(k -n shop get database orders-in-place -o jsonpath='{.metadata.name}/{.status.host}/{.status.port}/{.status.loginSecret}')" = "$identity" ] || fail "the way back changed orders-in-place's connection identity"
t0=$(date +%s); until [ "$(in_place 'select count(*) from points' "$in_place_host" 2>/dev/null)" = 4 ]; do [ "$(since "$t0")" -lt 180 ] || fail 'the way back did not return orders-in-place to the four rows its kept copy holds'; sleep 3; done
[ "$(in_place 'select count(*) from points where id = 6' "$in_place_host")" = 1 ] || fail 'the row written after the restore point did not come back'
echo "  the restore kept what it replaced as orders-in-place-before (4 rows, its own address); the way back put orders-in-place on them again, its connection details unchanged"

step "a read replica: through the front door by its own name, its primary's rows, writes refused, asleep and woken"
ro=orders-ro.peat-db.svc
dbobj orders-ro 'replicaOf: orders'
phase_is orders-ro Ready 120
[ "$(k -n shop get database orders-ro -o jsonpath='{.status.serviceHost}')" = "$ro" ] || fail "orders-ro does not name its host: $(k -n shop get database orders-ro -o jsonpath='{.status}')"
[ -n "$(k -n shop get database orders-ro -o jsonpath='{.status.record.port}')" ] && [ "$(k -n shop get database orders-ro -o jsonpath='{.status.record.port}')" != 0 ] || fail 'orders-ro has no route port'
t0=$(date +%s); until shop 'select 1' "$ro" >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail "orders-ro did not answer through the front door: $(shop 'select 1' "$ro" 2>&1 | tail -1)"; sleep 3; done
ro_first_s=$(since "$t0")
[ "$(shop 'select count(*) from items' "$ro")" = 3000 ] || fail "the replica does not read its primary's rows"
[ "$(shop 'select pg_is_in_recovery()' "$ro")" = t ] || fail 'orders-ro is not a standby'
shop 'insert into items values (3001)' "$shop_host"
t0=$(date +%s); until [ "$(shop 'select count(*) from items where id = 3001' "$ro" 2>/dev/null)" = 1 ]; do [ "$(since "$t0")" -lt 30 ] || fail 'a row written on the primary was not on the replica in 30 s'; sleep 0.5; done
ro_lag_s=$(since "$t0")
if ro_write=$(shop 'insert into items values (3002)' "$ro" 2>&1); then fail 'a write on the replica was taken'; fi
grep -q 'read-only transaction' <<< "$ro_write" || fail "a write on the replica was refused, but not as read only: $ro_write"
echo "  orders-ro answered through the front door ${ro_first_s} s after it was Ready; a row written on orders was on it within ${ro_lag_s} s; a write refused: $(tail -1 <<< "$ro_write" | cut -c1-120)"
# asleep, a row written on its primary, then woken by a connection: its first read sees that row (it is Ready only once it has replayed
# up to the safekeepers' position at the wake)
ro_stop() { curl -fsS -X POST "localhost:18080/db/$1/stop" >/dev/null || fail "$1 was not stopped"; t0=$(date +%s); while k -n peat-compute get pods -l "compute=$1" -o name 2>/dev/null | grep -q .; do [ "$(since "$t0")" -lt 120 ] || fail "$1 did not stop"; sleep 2; done; }
ro_stop orders-ro
# asleep is written by the control layer once it has seen the pods gone (its next look, half a second apart): the status is waited for, not read the moment the pods are gone
t0=$(date +%s); until [ "$(k -n shop get database orders-ro -o jsonpath='{.status.awake}')" = false ]; do [ "$(since "$t0")" -lt 30 ] || fail 'a stopped replica reads awake 30 s after its pods were gone'; sleep 0.5; done
shop 'insert into items values (3002)' "$shop_host"
t0=$(date +%s)
[ "$(shop 'select count(*) from items where id = 3002' "$ro")" = 1 ] || fail "the replica's first read after a wake does not see a row its primary wrote while it slept"
ro_wake_s=$(since "$t0")
wake_lsn=$(k -n peat-compute get secret compute-orders-ro -o json | jq -r '.data["wake-lsn"] // ""' | base64 -d)
[ -n "$wake_lsn" ] && [ "$wake_lsn" != 0/0 ] || fail "the replica's wake did not record the safekeepers' position ($wake_lsn)"
[ "$ro_wake_s" -lt 20 ] || fail "the replica was Ready only at the bound (${ro_wake_s} s): it did not catch up to $wake_lsn"
sleep 3
k -n shop get database orders-ro -o jsonpath='{.status.message}' | grep -q 'answered before it had replayed' && fail "the replica's status says it was not caught up: $(k -n shop get database orders-ro -o jsonpath='{.status.message}')"
echo "  asleep, a row written on orders, then woken by its first read in ${ro_wake_s} s: the row there (caught up to $wake_lsn)"
# with its primary asleep too, woken: what the primary last wrote, and the primary left asleep
ro_stop orders-ro
ro_stop orders
t0=$(date +%s)
[ "$(shop 'select count(*) from items' "$ro")" = 3002 ] || fail 'the replica, woken with its primary asleep, does not read the rows its primary last wrote'
ro_wake2_s=$(since "$t0")
if k -n peat-compute get pods -l compute=orders -o name 2>/dev/null | grep -q .; then fail "waking the replica woke its primary"; fi
echo "  woken with its primary asleep in ${ro_wake2_s} s: 3002 rows, its primary left asleep"
# a branch of a replica is refused, naming the primary
dbobj orders-ro-dev 'parent: orders-ro'
t0=$(date +%s); until k -n shop get database orders-ro-dev -o jsonpath='{.status.message}' 2>/dev/null | grep -q 'is a replica of orders: make a branch of orders instead'; do [ "$(since "$t0")" -lt 60 ] || fail "a branch of the replica was not refused: $(k -n shop get database orders-ro-dev -o jsonpath='{.status.message}')"; sleep 2; done
k -n shop delete database orders-ro-dev orders-ro --timeout=120s >/dev/null
shop 'delete from items where id > 3000' "$shop_host"  # orders back to its 3000 rows, as the steps after this read them
echo "  a branch of the replica refused, naming orders; both deleted"

step "a database's own idleAfter wins over the Platform's (1m), and a change to it reaches an awake database"
dbobj orders-idle 'parent: orders, idleAfter: 2m'
phase_is orders-idle Ready 120
idle_row() { curl -fsS localhost:18080/cluster/orders-idle | jq -r '.metadata.annotations["xata.io/scale-to-zero-inactivity-minutes"]'; }
[ "$(idle_row)" = 2 ] || fail "the gateways are not told orders-idle's own idle time: $(idle_row)"
t0=$(date +%s); until shop 'select 1' orders-idle.peat-db.svc >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'orders-idle did not answer'; sleep 3; done
t_idle=$(date +%s)
# past the Platform's minute (and a gateway's look) it is still awake: its own two minutes hold
while [ "$(since "$t_idle")" -lt 85 ]; do sleep 5; done
k -n peat-compute get pods -l compute=orders-idle -o name 2>/dev/null | grep -q . || fail "orders-idle slept at the Platform's idle time, not its own"
# its idle time shortened to a minute while awake (and idle for longer): it sleeps at the gateways' next looks
k -n shop patch database orders-idle --type merge -p '{"spec":{"idleAfter":"1m"}}' >/dev/null
t0=$(date +%s); until [ "$(idle_row)" = 1 ]; do [ "$(since "$t0")" -lt 30 ] || fail "the changed idle time did not reach the row: $(idle_row)"; sleep 1; done
t0=$(date +%s); while k -n peat-compute get pods -l compute=orders-idle -o name 2>/dev/null | grep -q .; do [ "$(since "$t0")" -lt 90 ] || fail 'orders-idle did not sleep after its idle time was shortened'; sleep 2; done
echo "  orders-idle (a branch, idleAfter 2m) awake 85 s after its last session, past the Platform's 1m; shortened to 1m while awake, asleep $(since "$t0") s later"
k -n shop delete database orders-idle --timeout=120s >/dev/null

step "its status wiped, then written again from the platform's record"
before=$(k -n shop get database orders -o jsonpath='{.status.tenant}/{.status.timeline}/{.status.record.port}')
k -n shop patch database orders --subresource=status --type merge -p '{"status":null}'
phase_is orders Ready 60
after=$(k -n shop get database orders -o jsonpath='{.status.tenant}/{.status.timeline}/{.status.record.port}')
[ "$after" = "$before" ] || fail "the status was not written again from the record: $before became $after"
# while its status had no record the gateways had no route for it: a client is refused until the next pass writes it again
t0=$(date +%s); until [ "$(shop 'select count(*) from items' "$shop_host" 2>/dev/null)" = 3000 ]; do [ "$(since "$t0")" -lt 60 ] || fail 'after the status was written again, orders does not read its rows'; sleep 2; done
echo "  the same tenant, timeline and port, and the 3000 rows, $(since "$t0") s later"

step "closed with a client reconnecting, then opened"
# a pooled client: a connection every 100 ms, so one arrives the moment the close ends the sessions
( while :; do shop 'select 1' "$shop_host" >/dev/null 2>&1 || true; sleep 0.1; done ) &
pool=$!
sleep 3
k -n shop patch database orders --type merge -p '{"spec":{"closed":true}}'
phase_is orders Closed 60
sleep 10
kill "$pool" 2>/dev/null || true; wait "$pool" 2>/dev/null || true
tunnel_up 15432
[ "$(k -n peat-compute get deployment compute-orders -o jsonpath='{.spec.replicas}')" = 0 ] || fail 'a client reconnecting as the database closed woke it'
if k -n peat-compute get pods -l compute=orders -o name 2>/dev/null | grep -q .; then fail 'a closed database still runs a compute'; fi
[ "$(k -n shop get database orders -o jsonpath='{.status.awake}')" = false ] || fail 'a closed database reads awake'
if shop 'select 1' "$shop_host" >/dev/null 2>&1; then fail 'a closed database admitted a connection'; fi
k -n shop patch database orders --type merge -p '{"spec":{"closed":false}}'
phase_is orders Ready 60
t0=$(date +%s); until shop 'select count(*) from items' "$shop_host" >/dev/null 2>&1; do [ "$(since "$t0")" -lt 120 ] || fail 'an opened database did not admit a connection'; sleep 3; done
echo "  the compute stopped and stayed stopped with a client reconnecting; a connection refused while closed, admitted once opened"

step "deleted: the compute at once, the data held"
k -n shop delete database orders-then --timeout=120s
if k -n peat-compute get deployment compute-orders-then >/dev/null 2>&1; then fail 'the compute of a deleted database is still there'; fi
held=$(k -n peat get configmap -l peat-held=true -o jsonpath='{range .items[?(@.data.name=="orders-then")]}{.data.deleteAfter}{end}')
[ -n "$held" ] || fail 'no hold was recorded for the deleted data'
echo "  orders-then deleted: its compute gone, its data held until $held"

step "the peat command, through the test's own login"
# the one-file program, as users get it: compiled here for this machine, and every step below drives that file
(cd "$root/control" && bun build src/cli/peat.ts --compile --outfile "$work/peat" >/dev/null) || fail 'the peat command did not compile'
peatc() { "$work/peat" "$@"; }
peatc make cli-made -n shop --timeout 120 || fail 'peat make failed'
peatc list -n shop | grep -q '^shop/cli-made  Ready' || fail 'peat list does not show the database it made'
cli_url=$(peatc url cli-made -n shop) || fail 'peat url failed'
peatc ca cli-made -n shop > "$work/cli-ca.crt"
cli_password=$(sed -E 's|^postgresql://app:([^@]*)@.*$|\1|' <<< "$cli_url")
cli() { PGPASSWORD="$cli_password" psql "host=$2 hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/cli-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until cli 'select 1' cli-made.peat-db.svc >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'the database peat made did not answer'; sleep 3; done
cli 'create table n (i int)' cli-made.peat-db.svc
cli 'insert into n select generate_series(1, 10)' cli-made.peat-db.svc
sleep 2; cli_moment=$(date -u +%Y-%m-%dT%H:%M:%SZ); sleep 2
cli 'insert into n select generate_series(11, 30)' cli-made.peat-db.svc
peatc branch cli-made cli-dev -n shop --timeout 120 || fail 'peat branch failed'
peatc restore cli-made cli-then --at "$cli_moment" -n shop --timeout 120 || fail 'peat restore failed'
t0=$(date +%s); until [ "$(cli 'select count(*) from n' cli-dev.peat-db.svc 2>/dev/null)" = 30 ]; do [ "$(since "$t0")" -lt 180 ] || fail 'the branch peat made does not read its parent'\''s 30 rows'; sleep 3; done
t0=$(date +%s); until [ "$(cli 'select count(*) from n' cli-then.peat-db.svc 2>/dev/null)" = 10 ]; do [ "$(since "$t0")" -lt 180 ] || fail "the restore peat made does not read the 10 rows of $cli_moment"; sleep 3; done
# a running compute's memory changed where it runs: the same pod, the same Postgres (its start time), no restart, and the limit the
# kernel holds it to is the new one
rs_pod=$(ready_pod peat-compute compute=cli-made); [ -n "$rs_pod" ] || fail 'cli-made has no ready pod to resize'
rs_start=$(cli 'select pg_postmaster_start_time()' cli-made.peat-db.svc) || fail 'cli-made did not answer before the resize'
rs_said=$(peatc resize cli-made --memory 2Gi --request 768Mi -n shop --timeout 120) || fail 'peat resize failed'
grep -q 'resized without a restart: it may use 2Gi and asks for 768Mi' <<< "$rs_said" || fail "peat resize said: $rs_said"
[ "$(k -n peat-compute exec "$rs_pod" -c compute -- cat /sys/fs/cgroup/memory.max)" = 2147483648 ] || fail "the resized compute's limit is not 2 GiB: $(k -n peat-compute exec "$rs_pod" -c compute -- cat /sys/fs/cgroup/memory.max 2>&1)"
[ "$(cli 'select pg_postmaster_start_time()' cli-made.peat-db.svc)" = "$rs_start" ] || fail 'Postgres was restarted by the resize'
[ "$(k -n peat-compute get pod "$rs_pod" -o jsonpath='{.status.containerStatuses[0].restartCount}')" = 0 ] || fail 'the compute restarted during the resize'
echo "  resized where it runs: $rs_said"
# a connection right after a stop is never handed to the compute that is ending: ten rounds of peat stop, then a query at once; each meets a
# fresh Postgres (a new start time) and no query is cut
prev=$(cli 'select pg_postmaster_start_time()' cli-made.peat-db.svc) || fail 'cli-made did not answer before the stop rounds'
waked=''
for round in 1 2 3 4 5 6 7 8 9 10; do
  peatc stop cli-made -n shop >/dev/null || fail "peat stop failed (round $round)"
  [ "$(k -n shop get database cli-made -o jsonpath='{.status.awake}')" = false ] || fail "peat stop returned with cli-made reading awake (round $round)"
  [ -z "$(k -n peat-compute get pods -l compute=cli-made -o name 2>/dev/null)" ] || fail "peat stop returned with the compute still there (round $round): $(k -n peat-compute get pods -l compute=cli-made 2>&1 | tail -1)"
  t0=$(date +%s)
  got=$(cli 'select pg_postmaster_start_time(), count(*) from n' cli-made.peat-db.svc 2>&1) || fail "round $round: the query right after the stop failed: $got"
  start=${got%%|*}
  [ "$start" != "$prev" ] || fail "round $round: the query reached the compute that was stopped (its start time $start)"
  [ "${got##*|}" = 30 ] || fail "round $round: the query read ${got##*|} rows, not 30"
  prev=$start; waked="$waked $(since "$t0")"
done
[ "$(k -n peat-compute get pods -l compute=cli-made -o jsonpath='{.items[0].spec.containers[0].resources.limits.memory}')" = 2Gi ] || fail "a woken compute does not start with its database's own memory: $(k -n peat-compute get pods -l compute=cli-made -o jsonpath='{.items[0].spec.containers[0].resources}')"
echo "  ten rounds of peat stop, then a query at once: each a fresh Postgres, none cut; woken in (s):$waked"
# two stops at once (a gateway's sleep and a person's peat stop) with a query between: the second joins the first and stops nothing, so the fresh
# compute the query woke once the first ended is not stopped under it (a query of 8 s, longer than a door, runs to its end)
curl -fsS -X POST localhost:18080/db/cli-made/stop >/dev/null || fail 'the first of two stops was refused'
peatc stop cli-made -n shop --no-wait >/dev/null || fail 'the second of two stops was refused'
sleep 1
got=$(cli 'select pg_postmaster_start_time(), pg_sleep(8), count(*) from n' cli-made.peat-db.svc 2>&1) || fail "a query between two stops at once was cut: $got"
[ "${got%%|*}" != "$prev" ] || fail 'the query between two stops reached the compute that was stopped'
[ "${got##*|}" = 30 ] || fail "the query between two stops read ${got##*|} rows, not 30"
t0=$(date +%s); until [ -n "$(k -n shop get database cli-made -o jsonpath='{.status.answered.stop}')" ] && [ "$(k -n shop get database cli-made -o jsonpath='{.status.answered.stop}')" = "$(k -n shop get database cli-made -o jsonpath='{.spec.requests.stop}')" ]; do [ "$(since "$t0")" -lt 60 ] || fail 'the person'\''s stop that met the gateway'\''s was not answered'; sleep 1; done
prev=${got%%|*}
echo "  two stops at once with a query between: the query met a fresh Postgres and ran its 8 s to the end; both stops answered"
peatc stop cli-made -n shop || fail 'peat stop failed'
peatc close cli-made -n shop || fail 'peat close failed'
peatc open cli-made -n shop || fail 'peat open failed'
peatc delete cli-dev -n shop --yes || fail 'peat delete failed'
peatc delete cli-then -n shop --yes || fail 'peat delete failed'
peatc delete cli-made -n shop --yes || fail 'peat delete failed'
peatc status | grep -q '^peat: Ready' || fail 'peat status does not say Ready'
echo "  the compiled command: make, list, url, ca, branch (30 rows), restore to a moment (10 rows), stop, close, open, delete and status, each through the kubeconfig"

upgrade_s=''; max_gap=''
step "the exec guard, judged by the API server, as the control layer's account"
as_control=(--as=system:serviceaccount:peat:peat-control)
# a compute awake to try against (first, woken now: the computes sleep after a minute)
curl -fsS -X POST localhost:18080/db/first/start >/dev/null || fail 'first was not woken for the guard checks'
t0=$(date +%s); until guard_pod=$(k -n peat-compute get pods -l compute=first --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null) && [ -n "$guard_pod" ]; do [ "$(since "$t0")" -lt 120 ] || fail 'no compute to try the exec guard on'; sleep 2; done
k -n peat-compute wait --for=condition=Ready "pod/$guard_pod" --timeout=120s >/dev/null
refused_exec() { # refused_exec <what> <expected message part> <exec args...>
  local what=$1 want=$2; shift 2
  local out; out=$(k "${as_control[@]}" -n peat-compute exec "$@" 2>&1) && fail "the exec guard let through: $what"
  grep -qF "$want" <<< "$out" || fail "the exec guard refused $what, but not as expected: $out"
  echo "  refused: $what"
}
# no move under way: the control layer's account holds no exec (RBAC refuses it before the guard sees it)
refused_exec 'an exec with no move under way (no grant)' 'is forbidden' "$guard_pod" -c compute -- psql -h 127.0.0.1 -U cloud_admin -d postgres -Atc 'select 1'
# the shape rule, with exec granted on the pod by hand (as the operator grants a move's pods)
k -n peat-compute create role probe-exec --verb=create,get --resource=pods/exec --resource-name="$guard_pod" >/dev/null
k -n peat-compute create rolebinding probe-exec --role=probe-exec --serviceaccount=peat:peat-control >/dev/null
t0=$(date +%s); until [ "$(k "${as_control[@]}" auth can-i create pods/"$guard_pod" --subresource=exec -n peat-compute 2>/dev/null)" = yes ]; do [ "$(since "$t0")" -lt 30 ] || fail 'the hand-made grant did not take'; sleep 1; done
refused_exec 'a command other than psql or the move script, in a granted pod' 'may run psql or bash /move/copy.sh only' "$guard_pod" -c compute -- ls /
refused_exec 'bash with a script of its own, in a granted pod' 'may run psql or bash /move/copy.sh only' "$guard_pod" -c compute -- bash -c id
[ "$(k "${as_control[@]}" -n peat-compute exec "$guard_pod" -c compute -- psql -h 127.0.0.1 -U cloud_admin -d postgres -Atc 'select 1')" = 1 ] || fail 'the exec guard refused psql in a granted pod'
echo "  allowed: psql in a granted pod"
# the operator holds exec only to grant it: its own rule refuses it any
if out=$(k --as=system:serviceaccount:peat-system:peat-operator -n peat-compute exec "$guard_pod" -c compute -- psql -h 127.0.0.1 -U cloud_admin -d postgres -Atc 'select 1' 2>&1); then fail "the operator's account was let exec"; fi
grep -qF "runs no exec" <<< "$out" || fail "the operator's exec was refused, but not by its rule: $out"
echo "  refused: an exec by the operator's account"
k -n peat-compute delete rolebinding probe-exec >/dev/null
k -n peat-compute delete role probe-exec >/dev/null
# the guard touches no account but the control layer's: the cluster's admin execs into a pod outside the platform's namespaces
[ "$(k -n store exec deploy/minio -- echo reached)" = reached ] || fail "the cluster's admin could not exec into a pod outside the platform"
echo "  allowed: an exec by the cluster's admin outside the platform"

step "a database moved from Postgres 18 to 19 under its own name (P2), with a second database and a second role of its own"
dbobj mv18 'pgVersion: 18'
phase_is mv18 Ready 120
t0=$(date +%s); until k -n shop get secret mv18-login >/dev/null 2>&1; do [ "$(since "$t0")" -lt 60 ] || fail 'mv18 has no login'; sleep 2; done
mv_password=$(k -n shop get secret mv18-login -o jsonpath='{.data.password}' | base64 -d)
mvsql() { PGPASSWORD="${3:-$mv_password}" psql "host=mv18.peat-db.svc hostaddr=127.0.0.1 port=15432 user=${4:-app} dbname=${2:-app} sslmode=verify-full sslrootcert=$work/shop-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until mvsql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'mv18 did not answer'; sleep 3; done
case "$(mvsql 'show server_version_num')" in 18*) ;; *) fail 'mv18 is not on Postgres 18';; esac
mvsql 'create table items (id int primary key, note text)'
mvsql "insert into items select g, md5(g::text) from generate_series(1, 500) g"
mvsql "create role reporter login password 'reporter-pw'"
mvsql 'grant reporter to app'
mvsql 'create database reports owner reporter'
mvsql 'create table r (i int)' reports reporter-pw reporter
mvsql 'insert into r select generate_series(1, 42)' reports reporter-pw reporter
mvsql 'create view r_view as select i from r where i > 40' reports reporter-pw reporter
# what a dump carries beside tables and the comparison reads on both sides: row-level security and a policy, a column's privilege, a
# rule, a publication, a sequence's parameters and a large object
mvsql 'alter table items enable row level security'
mvsql 'create policy items_own on items using (id > 0)'
mvsql 'grant select (note) on items to reporter'
mvsql 'create rule items_note as on delete to items do also notify items_gone'
mvsql 'create publication items_pub for table items' 2>/dev/null
mvsql 'create sequence items_seq increment by 5 minvalue 10 start with 10 cycle'
mvsql "select lo_from_bytea(0, 'a large object'::bytea)" >/dev/null
# settings the dumps of the compute's own databases leave out: a database's, the platform login's, a role's in a database of its own
mvsql 'alter database app set search_path = myapp, public'
mvsql "alter role app set statement_timeout = '5min'"
mvsql "alter role reporter in database reports set work_mem = '16MB'"
settings_kept() { # settings_kept <when>
  [ "$(mvsql 'show search_path')/$(mvsql 'show statement_timeout')/$(mvsql 'show work_mem' reports reporter-pw reporter)" = 'myapp, public/5min/16MB' ] || fail "the settings of app, its login or reporter in reports were lost $1"
}
move_done() { # move_done <seconds>: the move's state once it ends
  local t0 state; t0=$(date +%s)
  until state=$(k -n shop get database mv18 -o jsonpath='{.status.move.state}') && case "$state" in done|failed|refused) true;; *) false;; esac; do
    [ "$(since "$t0")" -lt "$1" ] || fail "mv18's move did not end in $1 s: $(k -n shop get database mv18 -o jsonpath='{.status.move.state}: {.status.move.message}')"
    sleep 3
  done
  echo "$state"
}
k -n shop patch database mv18 --type merge -p '{"spec":{"requests":{"rehearseMove":"19@r1"}}}' >/dev/null
t0=$(date +%s); until [ "$(k -n shop get database mv18 -o jsonpath='{.status.move.request}')" = '19@r1' ]; do [ "$(since "$t0")" -lt 60 ] || fail 'the rehearsal was not taken up'; sleep 2; done
[ "$(move_done 600)" = 'done' ] || fail "the rehearsal failed: $(k -n shop get database mv18 -o jsonpath='{.status.move.message}')"
[ "$(k -n shop get database mv18 -o jsonpath='{.status.move.equal}/{.status.pgVersion}')" = 'true/18' ] || fail 'the rehearsal did not compare equal, or switched'
echo "  the rehearsal: $(k -n shop get database mv18 -o jsonpath='{.status.move.message}')"
t0=$(date +%s)
k -n shop patch database mv18 --type merge -p '{"spec":{"pgVersion":19}}' >/dev/null
t1=$(date +%s); until [ "$(k -n shop get database mv18 -o jsonpath='{.status.move.rehearsal}')" != true ]; do [ "$(since "$t1")" -lt 60 ] || fail 'the move was not taken up'; sleep 2; done
[ "$(move_done 900)" = 'done' ] || fail "the move failed: $(k -n shop get database mv18 -o jsonpath='{.status.move.message}')"
move_s=$(since "$t0")
[ "$(k -n shop get database mv18 -o jsonpath='{.status.pgVersion}/{.status.phase}')" = '19/Ready' ] || fail "mv18 is not Ready on 19: $(k -n shop get database mv18 -o jsonpath='{.status.pgVersion}/{.status.phase}: {.status.message}')"
[ "$(k -n shop get secret mv18-login -o jsonpath='{.data.password}' | base64 -d)" = "$mv_password" ] || fail 'the move changed the login'
t0=$(date +%s); until mvsql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 240 ] || fail 'mv18 did not answer after the move'; sleep 3; done
case "$(mvsql 'show server_version_num')" in 19*) ;; *) fail 'mv18 answers, but not on Postgres 19';; esac
[ "$(mvsql 'select count(*) from items')" = 500 ] || fail 'the rows of app are not all on 19'
[ "$(mvsql 'select count(*) from r_view' reports reporter-pw reporter)" = 2 ] || fail 'the second role, its password or its database did not come with the move'
settings_kept 'in the move'
[ "$(k -n shop get database mv18 -o jsonpath='{.status.move.verify}')" = counts ] || fail "a real move did not check by row counts, the default: $(k -n shop get database mv18 -o jsonpath='{.status.move.verify}')"
[ "$(k -n shop get database mv18-pg18 -o jsonpath='{.status.pgVersion}')" = 18 ] || fail 'the old copy mv18-pg18 was not kept'
t0=$(date +%s); while k -n peat-compute get role peat-move-mv18 >/dev/null 2>&1; do [ "$(since "$t0")" -lt 30 ] || fail "the move's exec grant was left after it ended"; sleep 1; done
[ -z "$(k -n shop get database mv18 -o jsonpath='{.status.move.pods}')" ] || fail 'the move left pods asked for exec'
echo "  moved in $move_s s, under its own name, address and login: 500 rows in app, reporter's database and view, the settings, its old copy mv18-pg18 kept on 18"
echo "  $(k -n peat logs -l app=peat-control --tail=-1 2>/dev/null | grep -o 'mv18: the old version stopped [0-9]* ms after the last look at it' | tail -1)"
echo "  the grants of its exec: $(k -n peat logs -l app=peat-control --tail=-1 2>/dev/null | grep -o 'mv18: exec on [^ ]* *[^ ]* granted in [0-9]* ms' | sed 's/.*granted in //' | tr '\n' ' ')"

step "the way back: a return to the frozen copy, what was written since kept in the version it leaves, the control layer restarted in the middle"
# a row written on 19 after the move
mvsql 'insert into items values (501, $$written on 19$$)'
execs() { k -n peat logs "pod/$(ready_pod peat app=peat-control)" --tail=-1 2>/dev/null | grep -c 'move shop/mv18: exec on' || true; }
# The restart made certain, not raced: a rule of the test's own refuses the control layer's making of a copy of mv18 (mv18-pg19), so the way back stops at
# that step with its state going-back and says it goes on later; then its pod is killed, the new one is up, and the rule goes. Only the
# new pod can finish it (a way back takes under 2 s, so a pod killed in the middle of one otherwise finishes it before the kubelet ends it).
k apply -f - >/dev/null <<EOF
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata: { name: test-hold-the-way-back }
spec:
  failurePolicy: Fail
  matchConstraints: { resourceRules: [ { apiGroups: [peat.zabaca.com], apiVersions: ["*"], operations: [CREATE], resources: [databases] } ] }
  matchConditions: [ { name: control, expression: "request.userInfo.username == 'system:serviceaccount:peat:peat-control'" } ]
  validations: [ { expression: "!has(object.spec.parent) || object.spec.parent != 'mv18'", message: "held by the install test" } ]
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata: { name: test-hold-the-way-back }
spec: { policyName: test-hold-the-way-back, validationActions: [Deny] }
EOF
# in force once the API server refuses it (a policy takes a moment to reach it)
held_probe() { printf 'apiVersion: peat.zabaca.com/v1alpha1\nkind: Database\nmetadata: { name: mv18-pg19, namespace: shop }\nspec: { pgVersion: 19, parent: mv18 }\n' | k "${as[@]}" create --dry-run=server -f - 2>&1; }
# (its answer read first: under pipefail a refused kubectl would fail the pipe even when the grep matches)
t0=$(date +%s); until grep -q 'held by the install test' <<< "$(held_probe)"; do [ "$(since "$t0")" -lt 60 ] || fail "the test's rule holding the way back did not take: $(held_probe)"; sleep 1; done
t0=$(date +%s)
k -n shop patch database mv18 --type merge -p '{"spec":{"requests":{"moveBack":"b1"}}}' >/dev/null
t1=$(date +%s); until [ "$(k -n shop get database mv18 -o jsonpath='{.status.move.state}')" = going-back ] && k -n shop get database mv18 -o jsonpath='{.status.message}' | grep -q 'not finished (goes on at the next pass)'; do
  [ "$(since "$t1")" -lt 120 ] || fail "the way back did not stop at the held step: $(k -n shop get database mv18 -o jsonpath='{.status.move.state}: {.status.message}')"
  sleep 1
done
old_ctl=$(ready_pod peat app=peat-control)
k -n peat delete pod "$old_ctl" --grace-period=0 --force --wait=false >/dev/null 2>&1
t1=$(date +%s); until new_ctl=$(ready_pod peat app=peat-control) && [ -n "$new_ctl" ] && [ "$new_ctl" != "$old_ctl" ] && ! k -n peat get pod "$old_ctl" >/dev/null 2>&1; do [ "$(since "$t1")" -lt 180 ] || fail 'no new control layer pod after the kill'; sleep 1; done
# the hold is lifted only once the new pod acts: a killed pod's container can outlive its object by a moment, and with the hold gone it would
# finish the way back itself, leaving the new pod nothing to go on from
t1=$(date +%s); until k -n peat logs "pod/$new_ctl" --tail=-1 2>/dev/null | grep -q 'is now the acting control layer'; do [ "$(since "$t1")" -lt 120 ] || fail "the new control layer pod did not take the lead: $(k -n peat logs "pod/$new_ctl" --tail=20 2>&1)"; sleep 1; done
echo "  the way back held at its step (going-back), its control layer pod killed, a new one up and acting"
k delete validatingadmissionpolicybinding test-hold-the-way-back >/dev/null
k delete validatingadmissionpolicy test-hold-the-way-back >/dev/null
t1=$(date +%s); until [ "$(k -n shop get database mv18 -o jsonpath='{.status.move.state}')" = back ]; do
  [ "$(since "$t1")" -lt 300 ] || fail "the way back did not end in 300 s: $(k -n shop get database mv18 -o jsonpath='{.status.phase}: {.status.message}'); the control layer: $(k -n peat logs -l app=peat-control --tail=40 2>&1)"
  sleep 1
done
back_s=$(since "$t0")
retunnel control 18080
[ "$(k -n shop get database mv18 -o jsonpath='{.status.pgVersion}/{.status.phase}')" = '18/Ready' ] || fail "mv18 is not back on 18: $(k -n shop get database mv18 -o jsonpath='{.status.pgVersion}/{.status.phase}: {.status.message}')"
if k -n shop get database mv18-pg18 >/dev/null 2>&1; then fail 'the old copy is still there after the way back'; fi
[ "$(k -n shop get database mv18 -o jsonpath='{.status.move.newerDatabase}')" = mv18-pg19 ] || fail 'the way back did not name the version it left as kept'
case "$(k -n shop get database mv18 -o jsonpath='{.status.message}')" in 'back on Postgres 18 as of the move ('*'); what was written since is in mv18-pg19 until '*) ;; *) fail "the way back does not say where what was written since is: $(k -n shop get database mv18 -o jsonpath='{.status.message}')";; esac
# it reads nothing (no exec asked of either compute) and takes seconds, not a read of the data
# (the control layer's pod that finished it has logged nothing of mv18 but the way back)
[ "$(execs)" = 0 ] || fail 'the way back asked for exec into a compute'
[ "$back_s" -lt 240 ] || fail "the way back took $back_s s"
t0=$(date +%s); until mvsql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 240 ] || fail 'mv18 did not answer after the way back'; sleep 3; done
case "$(mvsql 'show server_version_num')" in 18*) ;; *) fail 'mv18 answers, but not on Postgres 18';; esac
[ "$(mvsql 'select count(*) from items')" = 500 ] || fail 'mv18 is not the copy frozen at the move'
[ "$(mvsql 'select count(*) from items where id = 501')" = 0 ] || fail 'a row written after the move is on mv18 after the way back'
[ "$(mvsql 'select count(*) from r_view' reports reporter-pw reporter)" = 2 ] || fail 'reporter or its database did not come back'
# what was written since, in the version it left, kept as a database of its own (the root's login)
newsql() { PGPASSWORD="$mv_password" psql "host=mv18-pg19.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/shop-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until newsql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 240 ] || fail 'the kept newer copy mv18-pg19 did not answer'; sleep 3; done
case "$(newsql 'show server_version_num')" in 19*) ;; *) fail 'mv18-pg19 is not on Postgres 19';; esac
[ "$(newsql 'select note from items where id = 501')" = 'written on 19' ] || fail 'the row written after the move is not in the kept newer copy mv18-pg19'
# finished by the control layer's new pod: it went on from the state going-back
k -n peat logs "pod/$new_ctl" --tail=-1 2>/dev/null | grep -q 'move back shop/mv18: back on Postgres 18' || fail "the way back was not finished by the restarted control layer: $(k -n peat logs "pod/$new_ctl" --tail=40 2>&1)"
echo "  back on 18, finished by the control layer restarted in it (its last pass $(k -n shop get database mv18 -o jsonpath='{.status.move.seconds}') s, $back_s s in all with the hold), as frozen at the move (500 rows); the row written on 19 since is in the kept copy mv18-pg19"

step "a move resumed after the control layer restarts mid-move"
# asked again by the command as a person would after a way back (its spec still names 19): it asks a retry, never waits on nothing
peatc move mv18 -n shop --pg 19 --no-wait >/dev/null || fail 'peat move --pg 19 after the way back failed'
r1=$(k -n shop get database mv18 -o jsonpath='{.spec.requests.retryMove}')
[ -n "$r1" ] || fail 'peat move --pg 19 after the way back did not ask the move again (requests.retryMove)'
t0=$(date +%s); until case "$(k -n shop get database mv18 -o jsonpath='{.status.move.request}/{.status.move.state}')" in "$r1"/preparing|"$r1"/copying) true;; *) false;; esac; do
  [ "$(since "$t0")" -lt 120 ] || fail "the retried move did not start: $(k -n shop get database mv18 -o jsonpath='{.status.move.state}: {.status.move.message}')"
  sleep 1
done
cut_at=$(k -n shop get database mv18 -o jsonpath='{.status.move.state}')
k -n peat delete pod -l app=peat-control --wait=false >/dev/null
echo "  the control layer's pod deleted while the move was $cut_at"
[ "$(move_done 900)" = 'done' ] || fail "the resumed move did not end done: $(k -n shop get database mv18 -o jsonpath='{.status.move.message}')"
[ "$(k -n shop get database mv18 -o jsonpath='{.status.pgVersion}/{.status.phase}')" = '19/Ready' ] || fail 'the resumed move did not leave mv18 Ready on 19'
retunnel control 18080
t0=$(date +%s); until mvsql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 240 ] || fail 'mv18 did not answer after the resumed move'; sleep 3; done
case "$(mvsql 'show server_version_num')" in 19*) ;; *) fail 'mv18 answers, but not on Postgres 19';; esac
[ "$(mvsql 'select count(*) from items')" = 500 ] || fail 'the rows of app are not all on 19 after the resumed move'
settings_kept 'in the resumed move'
computes_now=$(k -n peat-compute get pods -l app=peat-compute -o name | wc -l | tr -d ' ')
if k -n peat-compute get deployments -o name | grep -q 'compute-mv-'; then fail "the move left its own compute behind"; fi
echo "  resumed and done on 19 (computes now: $computes_now)"

step "a second way back (moved, back, forward again, back again): the version it leaves kept under the next free name, each copy deleted at its own time"
mvsql 'insert into items values (502, $$written on 19 again$$)'
# a person's Database of the next name, not made (its parent is not there): it has no record, but the name is theirs and is passed over
printf 'apiVersion: peat.zabaca.com/v1alpha1\nkind: Database\nmetadata: { name: mv18-pg19-2, namespace: shop }\nspec: { parent: not-made-yet }\n' | k apply -f - >/dev/null
t0=$(date +%s); until k -n shop get database mv18-pg19-2 -o jsonpath='{.status.message}' 2>/dev/null | grep -q 'no database not-made-yet'; do [ "$(since "$t0")" -lt 60 ] || fail "the person's mv18-pg19-2 was not left waiting: $(k -n shop get database mv18-pg19-2 -o jsonpath='{.status.message}')"; sleep 2; done
back2=$(peatc move mv18 -n shop --back 2>&1) || fail "the second way back failed: $back2"
echo "  $(tail -1 <<< "$back2" | cut -c1-200)"
[ "$(k -n shop get database mv18 -o jsonpath='{.status.move.state}/{.status.pgVersion}/{.status.move.newerDatabase}')" = 'back/18/mv18-pg19-3' ] || fail "the second way back is not back on 18 with mv18-pg19-3 kept (mv18-pg19-2 is a person's): $(k -n shop get database mv18 -o jsonpath='{.status.move.state}/{.status.pgVersion}/{.status.move.newerDatabase}: {.status.message}')"
first_kept=$(k -n shop get database mv18-pg19 -o json 2>/dev/null | jq -r '.metadata.annotations["peat.zabaca.com/delete-after"] // ""')
[ -n "$first_kept" ] || fail 'the first way back copy mv18-pg19 is gone, or does not carry its own delete time'
t0=$(date +%s); until mvsql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 240 ] || fail 'mv18 did not answer after the second way back'; sleep 3; done
case "$(mvsql 'show server_version_num')" in 18*) ;; *) fail 'mv18 answers, but not on Postgres 18, after the second way back';; esac
[ "$(mvsql 'select count(*) from items where id > 500')" = 0 ] || fail 'a row written on 19 is on mv18 after the second way back'
[ -z "$(k -n shop get database mv18-pg19-2 -o jsonpath='{.status.tenant}')" ] && [ "$(k -n shop get database mv18-pg19-2 -o jsonpath='{.spec.parent}')" = not-made-yet ] || fail "the person's mv18-pg19-2 was made into the copy"
new2sql() { PGPASSWORD="$mv_password" psql "host=mv18-pg19-3.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/shop-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until new2sql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 240 ] || fail 'the second kept copy mv18-pg19-3 did not answer'; sleep 3; done
[ "$(new2sql 'select note from items where id = 502')" = 'written on 19 again' ] || fail 'the row written on 19 again is not in mv18-pg19-3'
echo "  back on 18 again, past a person's unmade mv18-pg19-2; the row written on 19 since is in mv18-pg19-3, and mv18-pg19 is kept until $first_kept"
k -n shop delete database mv18-pg19-2 --wait=false >/dev/null
# the first copy is no longer named in mv18's status: its own time deletes it
k -n shop annotate database mv18-pg19 --overwrite peat.zabaca.com/delete-after=2026-01-01T00:00:00Z >/dev/null
t0=$(date +%s); while k -n shop get database mv18-pg19 >/dev/null 2>&1; do [ "$(since "$t0")" -lt 120 ] || fail 'the first way back copy was not deleted at its own delete time'; sleep 3; done
k -n shop get database mv18-pg19-3 >/dev/null 2>&1 || fail 'the second way back copy went with the first'
echo "  mv18-pg19 deleted at its own time; mv18-pg19-3 kept"

step "forward a third time, then its old copy deleted when keepOldFor ends"
k -n shop patch database mv18 --type merge -p '{"spec":{"keepOldFor":"30s"}}' >/dev/null
peatc move mv18 -n shop --pg 19 >/dev/null 2>&1 || fail "the third move failed: $(k -n shop get database mv18 -o jsonpath='{.status.move.state}: {.status.move.message}')"
[ "$(k -n shop get database mv18 -o jsonpath='{.status.pgVersion}/{.status.phase}')" = '19/Ready' ] || fail 'the third move did not leave mv18 Ready on 19'
echo "  on 19 again; waiting for keepOldFor (30 s) to delete mv18-pg18"
t0=$(date +%s); while k -n shop get database mv18-pg18 >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'the old copy was not deleted after its keepOldFor'; sleep 5; done
held_old=$(k -n peat get configmap -l peat-held=true -o jsonpath='{range .items[?(@.data.name=="mv18-pg18")]}{.data.deleteAfter}{end}')
[ -n "$held_old" ] || fail "the old copy's data was not held as a deleted database's"
echo "  mv18-pg18 deleted after its keepOldFor; its data held until $held_old"

step "a session that got in after a move's door shut (as through a gateway whose route is out of date) is ended, and what it wrote is never lost"
dbobj ss18 'pgVersion: 18'
phase_is ss18 Ready 120
t0=$(date +%s); until k -n shop get secret ss18-login >/dev/null 2>&1; do [ "$(since "$t0")" -lt 60 ] || fail 'ss18 has no login'; sleep 2; done
ss_password=$(k -n shop get secret ss18-login -o jsonpath='{.data.password}' | base64 -d)
sssql() { PGPASSWORD="$ss_password" psql "host=ss18.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/shop-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until sssql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'ss18 did not answer'; sleep 3; done
sssql 'create table w (id int primary key)'
# stopped first, so the first compute of ss18 that is ready after the version is raised is its source, started again for the copy
curl -fsS -X POST localhost:18080/db/ss18/stop >/dev/null || fail 'ss18 was not stopped'
t0=$(date +%s); while k -n peat-compute get pods -l compute=ss18 -o name 2>/dev/null | grep -q .; do [ "$(since "$t0")" -lt 120 ] || fail 'ss18 did not stop'; sleep 2; done
# another database's compute, held awake by a session of its own, to be named in the move's ask below
sql 'select pg_sleep(900)' >/dev/null 2>&1 &
pids+=($!); first_held=$!
t0=$(date +%s); until [ -n "$(ready_pod peat-compute compute=first)" ]; do [ "$(since "$t0")" -lt 120 ] || fail 'first did not wake'; sleep 1; done
k -n shop patch database ss18 --type merge -p '{"spec":{"pgVersion":19}}' >/dev/null
t0=$(date +%s); until ss_pod=$(ready_pod peat-compute compute=ss18) && [ -n "$ss_pod" ]; do [ "$(since "$t0")" -lt 180 ] || fail 'the source of the move was not started'; sleep 1; done
[ "$(k -n shop get database ss18 -o jsonpath='{.status.phase}')" = Moving ] || fail 'the source was started, but the door is not shut'
# straight to the source, a session that writes a row every 0.3 s and prints each one written (psql stops at the first error)
k -n peat-compute port-forward "pod/$ss_pod" 25432:5432 >>"$work/tunnel-ss.log" 2>&1 &
pids+=($!); ss_tunnel=$!
tunnel_up 25432
( i=0; while :; do i=$((i+1)); printf 'insert into w values (%d);\n\\echo ok %d\n' "$i" "$i"; sleep 0.3; done ) | psql "host=127.0.0.1 port=25432 user=app dbname=app sslmode=disable connect_timeout=10" -XAtq -v ON_ERROR_STOP=1 >"$work/ss-written" 2>"$work/ss-writer.err" &
pids+=($!); ss_writer=$!
# during the move: its grant names exactly its two pods, its source and its target; a pod of another database named in its ask (as a
# control layer that misbehaves would) is not granted
t0=$(date +%s); until grant=$(k -n peat-compute get role peat-move-ss18 -o jsonpath='{.rules[0].resourceNames}' 2>/dev/null) && case "$grant" in *'","'*) true;; *) false;; esac; do [ "$(since "$t0")" -lt 300 ] || fail 'the move ran with no exec grant of its two pods'; sleep 0.5; done
tgt_pod=$(k -n peat-compute get pods -l peat-move=target -o jsonpath='{.items[0].metadata.name}')
[ "$grant" = "[\"$ss_pod\",\"$tgt_pod\"]" ] || [ "$grant" = "[\"$tgt_pod\",\"$ss_pod\"]" ] || fail "the move's grant is not exactly its source $ss_pod and target $tgt_pod: $grant"
other_pod=$(ready_pod peat-compute compute=first)
[ -n "$other_pod" ] || fail "first, held awake to be named in ss18's ask, has no compute"
k "${as[@]}" -n shop patch database ss18 --subresource=status --type merge -p "{\"status\":{\"move\":{\"pods\":[\"$ss_pod\",\"$tgt_pod\",\"$other_pod\"]}}}" >/dev/null
sleep 2
case "$(k -n peat-compute get role peat-move-ss18 -o jsonpath='{.rules[0].resourceNames}' 2>/dev/null)" in *"$other_pod"*) fail "a pod of another database named in a move's ask was granted: $other_pod";; esac
[ "$(k "${as[@]}" auth can-i create pods/"$other_pod" --subresource=exec -n peat-compute 2>/dev/null)" = no ] || fail "the control layer may exec into another database's pod $other_pod"
echo "  the move's grant is its two pods; $other_pod, another database's, named in its ask, is not granted"
pkill -P "$first_held" 2>/dev/null || true; kill "$first_held" 2>/dev/null || true
t0=$(date +%s); until state=$(k -n shop get database ss18 -o jsonpath='{.status.move.state}') && case "$state" in done|failed|refused) true;; *) false;; esac; do
  [ "$(since "$t0")" -lt 900 ] || fail "ss18's move did not end in 900 s: $state"
  sleep 2
done
written=$(grep -c '^ok ' "$work/ss-written" || true)
writer_left=no; kill -0 "$ss_writer" 2>/dev/null && writer_left=yes
kill "$ss_writer" "$ss_tunnel" 2>/dev/null || true
[ "$written" -gt 0 ] || fail "the session never wrote to the source: $(cat "$work/ss-writer.err")"
[ "$writer_left" = no ] || fail "the session on the source was still open after the move ended ($state)"
case "$state" in
  done) want=19;;
  failed) want=18; phase_is ss18 Ready 120;;
  *) fail "ss18's move ended $state: $(k -n shop get database ss18 -o jsonpath='{.status.move.message}')";;
esac
t0=$(date +%s); until got=$(sssql "select count(*) from w where id <= $written") 2>/dev/null; do [ "$(since "$t0")" -lt 240 ] || fail 'ss18 did not answer after its move'; sleep 3; done
case "$(sssql 'show server_version_num')" in "$want"*) ;; *) fail "ss18's move ended $state, but it is not on Postgres $want";; esac
[ "$got" = "$written" ] || fail "the move ended $state and $((written - got)) of the $written rows the session wrote are lost"
echo "  the session wrote $written rows and was ended; the move $state, and every row is on Postgres $want: $(k -n shop get database ss18 -o jsonpath='{.status.move.message}' | cut -c1-200)"
k -n shop delete database ss18 --wait=false >/dev/null

step "a client that got in after a move's door shut, wrote one row and left during the comparison fails the move"
dbobj sw18 'pgVersion: 18'
phase_is sw18 Ready 120
t0=$(date +%s); until k -n shop get secret sw18-login >/dev/null 2>&1; do [ "$(since "$t0")" -lt 60 ] || fail 'sw18 has no login'; sleep 2; done
sw_password=$(k -n shop get secret sw18-login -o jsonpath='{.data.password}' | base64 -d)
swsql() { PGPASSWORD="$sw_password" psql "host=sw18.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=${2:-app} sslmode=verify-full sslrootcert=$work/shop-ca.crt connect_timeout=30" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
t0=$(date +%s); until swsql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'sw18 did not answer'; sleep 3; done
swsql 'create table w (id int primary key)'
# a database compared after app, large enough (3M rows) that the comparison lasts a while, with the local cache on too (at 1M a rerun was needed once, 2026-11-29) after app's own
swsql 'create database zbig'
swsql "create table big as select g as id, md5(g::text) as note from generate_series(1, 3000000) g" zbig
curl -fsS -X POST localhost:18080/db/sw18/stop >/dev/null || fail 'sw18 was not stopped'
t0=$(date +%s); while k -n peat-compute get pods -l compute=sw18 -o name 2>/dev/null | grep -q .; do [ "$(since "$t0")" -lt 120 ] || fail 'sw18 did not stop'; sleep 2; done
# moveVerify full: a comparison of every row (row counts take a moment), so the comparison lasts long enough to write during it
k -n shop patch database sw18 --type merge -p '{"spec":{"pgVersion":19,"moveVerify":"full"}}' >/dev/null
t0=$(date +%s); until sw_pod=$(ready_pod peat-compute compute=sw18) && [ -n "$sw_pod" ]; do [ "$(since "$t0")" -lt 180 ] || fail 'the source of the move was not started'; sleep 1; done
k -n peat-compute port-forward "pod/$sw_pod" 25433:5432 >>"$work/tunnel-sw.log" 2>&1 &
pids+=($!); sw_tunnel=$!
tunnel_up 25433
# the moment: the comparison, as the move's state says. A row written then is caught by the comparison of app (when it lands before app's
# own reading) or by the write counts (after it, while the other databases are read): either way the move must fail and the row stay
t0=$(date +%s); until state=$(k -n shop get database sw18 -o jsonpath='{.status.move.state}') && [ "$state" = comparing ]; do
  [ "$(since "$t0")" -lt 600 ] || fail "sw18's move did not reach its comparison: $(k -n shop get database sw18 -o jsonpath='{.status.move.state}: {.status.move.message}')"
  # a move that failed lands here too: its own message is the fault, so it is said
  case "$state" in done|failed|refused|switching) fail "sw18's move went past its comparison before it was seen ($state): $(k -n shop get database sw18 -o jsonpath='{.status.move.message}')";; esac
  sleep 0.1
done
# one session: in, one row, out. The move marks itself comparing and then ends every session that got in, so a session that arrives in
# between is ended as the product means it to be (seen twice on 2026-11-29): the client tries again, as a client does, and the row it
# then writes lands during the comparison
sw_wrote=''
for sw_try in 1 2 3 4 5 6 7 8; do
  # the ended session can take the tunnel with it (kubectl's port-forward exits when a connection it carries is reset, seen 2026-12-11:
  # every later try was then refused at the port), so a tunnel that has gone is opened again before the try
  if ! kill -0 "$sw_tunnel" 2>/dev/null; then
    k -n peat-compute port-forward "pod/$sw_pod" 25433:5432 >>"$work/tunnel-sw.log" 2>&1 &
    pids+=($!); sw_tunnel=$!
    tunnel_up 25433
  fi
  if psql "host=127.0.0.1 port=25433 user=app dbname=app sslmode=disable connect_timeout=10" -XAtq -v ON_ERROR_STOP=1 -c 'insert into w values (1) on conflict do nothing' 2>>"$work/tunnel-sw.log"; then sw_wrote=$sw_try; break; fi
  sleep 0.3
done
[ -n "$sw_wrote" ] || fail "the client's row was not written during the comparison in 8 tries (the move was $(k -n shop get database sw18 -o jsonpath='{.status.move.state}'))"
kill "$sw_tunnel" 2>/dev/null || true
t0=$(date +%s); until state=$(k -n shop get database sw18 -o jsonpath='{.status.move.state}') && case "$state" in done|failed|refused) true;; *) false;; esac; do
  [ "$(since "$t0")" -lt 600 ] || fail "sw18's move did not end in 600 s: $state"
  sleep 2
done
sw_message=$(k -n shop get database sw18 -o jsonpath='{.status.move.message}')
[ "$state" = failed ] || fail "a row written during the comparison did not fail the move: it ended $state ($sw_message)"
case "$sw_message" in *'written during the comparison'*|*'the copy is not the same: app differs'*) ;; *) fail "the move failed, but on neither the write counts nor the comparison of app: $sw_message";; esac
phase_is sw18 Ready 120
t0=$(date +%s); while k -n peat-compute get role peat-move-sw18 >/dev/null 2>&1; do [ "$(since "$t0")" -lt 30 ] || fail "the failed move's exec grant was left"; sleep 1; done
[ "$(k "${as[@]}" auth can-i create pods/"$sw_pod" --subresource=exec -n peat-compute 2>/dev/null)" = no ] || fail 'the control layer may still exec into the source after the move'
echo "  after the move: its grant taken back"
t0=$(date +%s); until got=$(swsql 'select count(*) from w') 2>/dev/null; do [ "$(since "$t0")" -lt 240 ] || fail 'sw18 did not answer after its move'; sleep 3; done
case "$(swsql 'show server_version_num')" in 18*) ;; *) fail 'sw18 is not on Postgres 18 after its failed move';; esac
[ "$got" = 1 ] || fail "the row written during the comparison is not on sw18"
echo "  the move failed, the row on 18: $(cut -c1-220 <<< "$sw_message")"
k -n shop delete database sw18 --wait=false >/dev/null

if [ -n "${UPGRADE_FROM:-}" ]; then
  step "the upgrade from $UPGRADE_FROM to this run's images, a writer and a reader running throughout"
  curl -fsS -X POST localhost:18080/db -H 'content-type: application/json' -d '{"name":"upg"}' >/dev/null || fail 'the upgrade test database was not made'
  upg_password=$(k -n peat get secret db-upg-login -o jsonpath='{.data.password}' | base64 -d)
  upg() { PGPASSWORD="$upg_password" psql "host=upg.peat-db.svc hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=$work/ca.crt connect_timeout=5" -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
  t0=$(date +%s); until upg 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 180 ] || fail 'upg did not answer'; sleep 3; done
  upg 'create table w (id int primary key, at timestamptz default now())'
  # a table larger than the compute's cache, so every read asks the pageservers for pages (a count of a small table would be served from memory)
  upg "create table big as select g, repeat(md5(g::text), 8) as pad from generate_series(1, 400000) g"
  : > "$work/acked"; : > "$work/acked-at"; : > "$work/reads"
  ( i=0; while [ ! -f "$work/stop" ]; do i=$((i + 1)); if upg "insert into w (id) values ($i)" >/dev/null 2>&1; then echo "$i" >> "$work/acked"; date +%s >> "$work/acked-at"; fi; sleep 0.1; done ) & pids+=($!)
  ( while [ ! -f "$work/stop" ]; do if upg "select count(*), sum(length(pad)) from big where g % 97 = $((RANDOM % 97))" >/dev/null 2>&1; then date +%s >> "$work/reads"; fi; sleep 1; done ) & pids+=($!)
  sleep 10
  t0=$(date +%s)
  k patch platform peat --type merge -p "{\"spec\":{\"release\":\"ci\",\"images\":{\"storage\":\"$storage\",\"control\":\"$control\",\"compute\":{\"18\":\"$compute18\",\"19\":\"$compute19\"}}}}"
  last=''
  until [ "$(k get platform peat -o jsonpath='{.status.release}/{.status.phase}')" = 'ci/Ready' ]; do
    [ "$(since "$t0")" -lt 900 ] || fail "the upgrade did not finish in 15 minutes: $(k get platform peat -o jsonpath='{.status.message}')"
    msg=$(k get platform peat -o jsonpath='{.status.phase}: {.status.message}' 2>/dev/null | cut -c1-200)
    [ "$msg" = "$last" ] || echo "  $(since "$t0") s: $msg"; last=$msg
    case "$msg" in Halted*) fail "the upgrade halted: $msg";; esac
    sleep 3
  done
  upgrade_s=$(since "$t0")
  sleep 10; touch "$work/stop"; sleep 3
  acked=$(wc -l < "$work/acked" | tr -d ' ')
  stored=$(upg 'select count(*) from w')
  missing=$(upg "select count(*) from unnest(array[$(paste -sd, "$work/acked")]::int[]) a(id) where not exists (select 1 from w where w.id = a.id)")
  [ "$missing" = 0 ] || fail "$missing acknowledged inserts are missing after the upgrade ($acked acknowledged, $stored stored)"
  max_gap=$(awk 'NR > 1 && $1 - p > m { m = $1 - p } { p = $1 } END { print m + 0 }' "$work/reads")
  max_write_gap=$(awk 'NR > 1 && $1 - p > m { m = $1 - p } { p = $1 } END { print m + 0 }' "$work/acked-at")
  # the proof's bound (P3): no gap a reader or a writer sees passes 30 seconds
  [ "$max_gap" -le 30 ] || fail "a reader waited $max_gap s during the upgrade (the bound is 30)"
  [ "$max_write_gap" -le 30 ] || fail "a writer waited $max_write_gap s during the upgrade (the bound is 30)"
  k get platform peat -o jsonpath='{range .status.pieces[*]}  {.kind} {.name} {.release}{"\n"}{end}'
  # a database woken after the upgrade runs the new compute image (the control layer and the gateways rolled: their tunnels start again)
  retunnel control 18080; retunnel front 15432
  # a stale compute is rolled as soon as the platform sees it (computes.rollover.staleAfter is 0s), so upg's compute may be under its rollover onto the new image now,
  # and a stop asked meanwhile is refused (409) until the rollover ends: it is asked again
  t0=$(date +%s); until curl -fsS -X POST localhost:18080/db/upg/stop >/dev/null 2>&1; do [ "$(since "$t0")" -lt 300 ] || fail 'upg was not stopped'; sleep 3; done
  t0=$(date +%s); while k -n peat-compute get pods -l compute=upg -o name 2>/dev/null | grep -q .; do [ "$(since "$t0")" -lt 120 ] || fail 'upg did not go to sleep'; sleep 2; done
  # the first start on the new compute image may pull it first
  t0=$(date +%s); until upg 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 240 ] || fail 'upg did not wake after the upgrade'; sleep 3; done
  woke_on=$(k -n peat-compute get pods -l compute=upg -o jsonpath='{.items[0].spec.containers[0].image}')
  [ "$woke_on" = "$compute19" ] || fail "upg woke on $woke_on, not the new compute image $compute19"
  echo "  the upgrade took $upgrade_s s; $acked inserts acknowledged, none missing ($stored stored); the longest gaps: a reader's $max_gap s, a writer's $max_write_gap s; upg woke on the new compute image"

  step "the guards after the upgrade, judged by the API server: the control layer's account may put a compute back to the release before, and to no other image"
  # A rollover an upgrade came in the middle of is put back by the control layer, to the template the Deployment had: the image of the release before.
  # The policy named only the new release's images once the upgrade had finished, and refused it (HTTP 422); it names the last upgrade's two ends now.
  from_compute=$(k get platform peat -o jsonpath="{.status.upgrade.fromImages.compute['19']}")
  [ -n "$from_compute" ] && [ "$from_compute" != "$compute19" ] || fail "the finished upgrade does not record the release before's compute image (read \"$from_compute\", the new one is $compute19)"
  k -n peat-compute apply -f - >/dev/null <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: { name: guard-probe-upgrade }
spec:
  replicas: 0
  selector: { matchLabels: { app: guard-probe-upgrade } }
  template:
    metadata: { labels: { app: guard-probe-upgrade } }
    spec: { automountServiceAccountToken: false, containers: [ { name: compute, image: "$compute19" } ] }
EOF
  k "${as_control[@]}" -n peat-compute patch deployment guard-probe-upgrade --type json -p "[{\"op\":\"replace\",\"path\":\"/spec/template/spec/containers/0/image\",\"value\":\"$from_compute\"}]" --dry-run=server >/dev/null || fail "the control layer's account was refused a compute Deployment's image put back to the release before ($from_compute)"
  echo "  allowed: the compute image of the release before ($from_compute)"
  if out=$(k "${as_control[@]}" -n peat-compute patch deployment guard-probe-upgrade --type json -p '[{"op":"replace","path":"/spec/template/spec/containers/0/image","value":"docker.io/library/busybox:1.36"}]' --dry-run=server 2>&1); then fail 'the control layer was allowed a compute Deployment of an image the guard does not name after the upgrade'; fi
  grep -q "only of the platform's compute images" <<< "$out" || fail "refused for another reason than the compute images: $out"
  echo "  refused: an image of neither release"
  k -n peat-compute delete deployment guard-probe-upgrade --wait=false >/dev/null
fi

echo "== the Platform deleted: the platform keeps running as it is; only the operator's own way out to the store goes"
k delete platform peat --wait=true >/dev/null
t0=$(date +%s); while k -n peat-system get networkpolicy peat-operator-store >/dev/null 2>&1; do [ "$(since "$t0")" -lt 60 ] || fail "the operator's rule to the store stayed after the Platform was deleted"; sleep 2; done
k -n peat rollout status deployment/storage-controller --timeout=60s >/dev/null || fail 'the storage controller is not running after the Platform was deleted'
k -n peat-gateway rollout status deployment/peat-gateway --timeout=60s >/dev/null || fail 'the gateways are not running after the Platform was deleted'
retunnel front 15432
t0=$(date +%s); until sql 'select 1' >/dev/null 2>&1; do [ "$(since "$t0")" -lt 120 ] || fail 'first does not answer after the Platform was deleted'; sleep 3; done
echo "  peat-operator-store removed; the pieces still run and first still answers"

echo "== passed in $(since "$started") s: Ready in $ready_s s, a database's first answer in $first_s s, a wake in $wake_s s${upgrade_s:+, an upgrade in $upgrade_s s (the longest gaps: $max_gap s reading, $max_write_gap s writing)}"
