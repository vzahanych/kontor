cluster=kontor
node=k3d-$cluster-server-0
export KUBECONFIG="$HOME/.config/k3d/kubeconfig-$cluster.yaml"

cert_manager_chart=v1.21.3
cloudnative_pg_chart=0.30.0
strimzi_chart=1.4.0
keda_chart=2.21.1
vault_chart=0.35.0
flyway_image=docker.io/flyway/flyway:13.15.0

# node_program <name> [<folder> <argument>...] builds the Go program in a
# folder with the arguments for go build and copies it to /tmp/<name> on the
# cluster node. Without a folder it is the one named <name> beside this one. A
# program runs there because the node reaches the addresses of the Services.
# The client of Kafka is a C library, which the static link takes into the
# program, because the containers have no libraries. The tags keep the resolver
# and the user lookup of Go. The linker would warn that glibc may load further
# libraries for the lookup of names, which it does no longer since version 2.34.
node_program() {
  local name=$1 folder=${2:-$(dirname "${BASH_SOURCE[0]}")/../$1} build status=0
  shift $(($# < 2 ? 1 : 2))
  build=$(mktemp -d)
  (cd "$folder" && go build -tags netgo,osusergo -ldflags "-linkmode external -extldflags '-static -Wl,--no-warnings'" -o "$build/$name" "$@" . \
    && docker cp -q "$build/$name" "$node:/tmp/$name") || status=$?
  rm -rf "$build"
  return "$status"
}

service_address() {
  kubectl get service "$2" -n "$1" -o jsonpath='{.spec.clusterIP}'
}

kontor_ca() {
  kubectl get configmap kontor-ca -n kontor -o jsonpath='{.data.ca\.crt}'
}
