# shellcheck shell=sh
# Sourced by kiri-rhiza-e2e.sh; requires the isolated run context.
: "${evidence:?}" "${tmp:?}" "${ns:?}" "${root:?}" "${image:?}"
. "$root/scripts/kiri-rhiza-sandbox.sh"
if [ "$needs_chaos_mesh" = true ]; then
  curl -fsSL https://charts.chaos-mesh.org/chaos-mesh-2.8.9.tgz -o "$tmp/chaos.tgz"
  echo "b40bc7398bfdba48f7ba958c460aa3e82807abadf00b0c9f2fc38a0c82d64c0c  $tmp/chaos.tgz" | shasum -a 256 -c -
  tar -xzf "$tmp/chaos.tgz" -C "$tmp"
  k create -f "$tmp/chaos-mesh/crds" > "$evidence/chaos-crds.log"
  if [ "$COMPOS_TEST_RECOVERY" = OFF ]; then
    controllers='{podchaos}'
    k wait --for=condition=Established crd/podchaos.chaos-mesh.org --timeout=120s
  else
    controllers='{networkchaos,podnetworkchaos}'
    k wait --for=condition=Established crd/networkchaos.chaos-mesh.org crd/podnetworkchaos.chaos-mesh.org --timeout=120s
  fi
  # Keep the chart's privileged daemon (including NET_ADMIN) inside disposable k3s only.
  helm template "$ns" "$tmp/chaos-mesh" -n "$ns" --set clusterScoped=false \
    --set "controllerManager.targetNamespace=$ns" --set controllerManager.replicaCount=1 \
    --set "controllerManager.enabledControllers=$controllers" --set dashboard.create=false \
    --set-string controllerManager.env.GOMAXPROCS=1 --set-string chaosDaemon.env.GOMAXPROCS=1 \
    --set chaosDaemon.runtime=containerd --set chaosDaemon.socketPath=/run/k3s/containerd/containerd.sock \
    --set dnsServer.create=false > "$tmp/chaos-rendered.yaml"
  yq 'select(.kind != "MutatingWebhookConfiguration" and .kind != "ValidatingWebhookConfiguration")' "$tmp/chaos-rendered.yaml" > "$tmp/chaos.yaml"
  k create --validate=strict -f "$tmp/chaos.yaml" > "$evidence/chaos-create.log"
  k --request-timeout=310s rollout status deployment/chaos-controller-manager --timeout=300s
  k --request-timeout=310s rollout status daemonset/chaos-daemon --timeout=300s
fi
version=$(awk '$1=="github.com/mrchypark/rhiza" {print $2}' "$tmp/src/go.mod")
[ "$version" = v0.42.0 ]
chart="$evidence/rhiza-operator"
mkdir -p "$chart/templates" "$chart/crds"
base="https://raw.githubusercontent.com/mrchypark/rhiza/$version/deploy/helm/rhiza-operator"
echo "$base" > "$evidence/chart-source.txt"
for file in Chart.yaml values.yaml README.md templates/rbac.yaml templates/deployment.yaml crds/cluster-crd.yaml crds/crd.yaml; do
  curl -fsSL --retry 2 "$base/$file" -o "$chart/$file"
done
(cd "$chart" && shasum -a 256 ./*.* templates/* crds/*) > "$evidence/chart.sha256"
[ "$(yq -r .appVersion "$chart/Chart.yaml")" = "$version" ]
operator=ghcr.io/mrchypark/rhiza-operator@sha256:9bd976284b827b1f0936fd530de37df9c6df350e21dfbbe6664705e2ff1a5888
k create -f "$chart/crds"
helm template "$ns" "$chart" -n "$ns" | sed "s|ghcr.io/mrchypark/rhiza-operator:$version|$operator|g" > "$evidence/operator.yaml"
grep -F "$operator" "$evidence/operator.yaml"
k create -f "$evidence/operator.yaml"
curl -fsSL "$base/../../operator/guard-only-rbac.yaml" -o "$tmp/rbac"
sed "s/namespace: rhiza$/namespace: $ns/; s/\[rhiza-sql\]/[compos-http]/" "$tmp/rbac" | yq 'del(.rules[]? | select(.resources[0] == "secrets"))' - | k create -f -
k rollout status deployment/rhiza-operator --timeout=300s
cat <<'EOF' | k create -f -
apiVersion: apps/v1
kind: Deployment
metadata: {name: floci}
spec:
  replicas: 1
  selector: {matchLabels: {app: floci}}
  template:
    metadata: {labels: {app: floci}}
    spec:
      enableServiceLinks: false
      containers:
      - name: floci
        image: floci/floci@sha256:a0fbf944d7f338cc0856f1ef83831ea749ff2be71956eb7a7fce08fc21458e19
        readinessProbe: {tcpSocket: {port: 4566}, periodSeconds: 2}
        ports: [{containerPort: 4566}]
---
apiVersion: v1
kind: Service
metadata: {name: floci}
spec:
  selector: {app: floci}
  ports: [{port: 4566, targetPort: 4566}]
EOF
k rollout status deployment/floci --timeout=300s
forward svc/floci "$tmp/floci-forward" 4566
floci_port=$(port_of "$tmp/floci-forward")
curl -fsS --aws-sigv4 'aws:amz:us-east-1:s3' --user 'compos-test:compos-test-secret' -X PUT "http://127.0.0.1:$floci_port/compos-test" > /dev/null
profile="$root/deploy/rhiza-managed/runtime.example.json"
jq -e --arg w "$writer" --arg prefix "$ns" --arg token "$(openssl rand -hex 32)" --arg op "$operator" '
 select(.InitImage==$op and .EmbeddedRuntime and .PeerPort==9090 and .GuardOnly.Version=="async-guard-v1" and .GuardOnly.Policy.allowDataLoss and .GuardOnly.SQLSecret==null and .Storage.objstore_durability=="async")
 | if env.COMPOS_TEST_RECOVERY == "OFF" then . else .GuardOnly.Policy.failureGraceSeconds=8 end
 | .GuardOnly.WriterImage=$w | .Storage += {admin_token:$token,objstore_endpoint:"floci:4566",objstore_bucket:"compos-test",objstore_prefix:$prefix,objstore_region:"us-east-1",objstore_access_key:"compos-test",objstore_secret_key:"compos-test-secret",objstore_insecure:true}' "$profile" > "$tmp/runtime.json"
k create secret generic compos-runtime --from-file="$tmp/runtime.json" --dry-run=client -o json | jq '.immutable=true' | k create -f -
NS="$ns" WRITER="$writer" yq '
 .metadata.namespace=strenv(NS) |
 .spec.automaticRecovery=strenv(COMPOS_TEST_RECOVERY) |
 .spec.workload.podTemplate.spec.containers[0].image=strenv(WRITER) |
 .spec.workload.podTemplate.spec.containers[0].env=[{"name":"COMPOS_BIND","value":":8080"},{"name":"GOMAXPROCS","value":"1"},{"name":"COMPOS_EXPERIMENTAL_UNSAFE_MANAGED_RHIZA","value":"true"}]' "$root/deploy/rhiza-managed/compos.example.yaml" > "$evidence/source.yaml"
k create -f "$evidence/source.yaml"
. "$root/scripts/kiri-rhiza-checks.sh"
. "$root/scripts/kiri-rhiza-cutover.sh"
