# shellcheck shell=sh
# Sourced by kiri-rhiza-e2e.sh; requires the isolated run context.
: "${evidence:?}" "${tmp:?}" "${ns:?}" "${root:?}" "${image:?}" "${needs_chaos_mesh:?}"
docker context inspect "$DOCKER_CONTEXT" --format "{{.Name}} {{.Endpoints.docker.Host}}" | tee "$evidence/context"
# Sourced by kiri-rhiza-e2e.sh. Never target the shared Kiri API.
export context=default
export KUBECONFIG="$tmp/k3s.yaml"
network_id=$(docker network create "$ns")
node_id=$(docker run -d -e GOMAXPROCS=2 --privileged --tmpfs /var/lib/rancher/k3s/server/db:rw,size=512m --name "$ns" --network "$network_id" -p 127.0.0.1::6443 rancher/k3s:v1.37.1-k3s1 server --node-name "$ns" --disable traefik,servicelb,metrics-server,local-storage)
port=$(docker port "$node_id" 6443/tcp | sed 's/^127.0.0.1://')
n=0
until docker exec "$node_id" cat /etc/rancher/k3s/k3s.yaml > "$tmp/config" 2>/dev/null; do
  n=$((n+1)); [ "$n" -lt 60 ] || exit 1; sleep 1
done
sed "s/127.0.0.1:6443/127.0.0.1:$port/" "$tmp/config" > "$KUBECONFIG"
grep -F "server: https://127.0.0.1:$port" "$KUBECONFIG"
n=0
until k --request-timeout=4s get --raw /readyz >/dev/null 2>&1; do
  n=$((n+1)); [ "$n" -lt 90 ] || exit 1; sleep 2
done
if [ "$needs_chaos_mesh" = true ]; then
  # Let the single k3s node finish bootstrapping before importing images and starting Chaos Mesh.
  k wait --for=create "node/$ns" --timeout=120s
  k wait --for=condition=Ready "node/$ns" --timeout=120s
fi
k create namespace "$ns"
docker save "$image" | docker exec -i "$node_id" ctr -n k8s.io images import - > "$evidence/import.log"
digest=$(docker exec "$node_id" ctr -n k8s.io images ls | awk -v ref="docker.io/library/$image" '$1==ref {print $3}')
echo "$digest" | grep -Eq '^sha256:[0-9a-f]{64}$'
writer="docker.io/library/${image%:*}@$digest"
docker exec "$node_id" ctr -n k8s.io images tag "docker.io/library/$image" "$writer"
