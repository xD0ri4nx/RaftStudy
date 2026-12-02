set positional-arguments

default:
    @just --list

build:
    mkdir -p bin
    go build -o bin/raft ./cmd/server

proto:
    protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. proto/raft.proto

test:
    go test -race ./...

lint:
    golangci-lint run
    helm lint charts/raft-cluster
    tofu -chdir=infra/tofu fmt -check

# Create Kind, then build and import the image for a manual OpenTofu plan.
prepare:
    bash scripts/lab.sh prepare

# Create the lab and install Raft, Grafana, Prometheus and Chaos Mesh.
up:
    bash scripts/lab.sh up

deploy:
    bash scripts/lab.sh deploy

# Run three local Raft processes and recover from a crash without Kubernetes.
drill: build
    bash scripts/local-drill.sh

status:
    bash scripts/kube.sh status

watch:
    bash scripts/kube.sh watch

load writes="80":
    bash scripts/kube.sh load "$1"

smoke:
    bash scripts/kube.sh smoke

chaos experiment:
    bash scripts/kube.sh "$1"

grafana:
    kubectl --kubeconfig .lab/kubeconfig -n monitoring port-forward svc/monitoring-grafana 3000:80

# Delete this lab's Kind cluster, namespaces and data volumes.
destroy:
    bash scripts/lab.sh destroy
