terraform {
  required_version = "~> 1.11"

  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "2.38.0"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "2.17.0"
    }
  }
}

locals {
  kubeconfig = abspath("${path.module}/../../.lab/kubeconfig")
  context    = "kind-raft-study"
  raft_chart = abspath("${path.module}/../../charts/raft-cluster")
  chart_files = [
    for file in sort(tolist(fileset(local.raft_chart, "**"))) :
    filesha256("${local.raft_chart}/${file}")
  ]
}

provider "kubernetes" {
  config_path    = local.kubeconfig
  config_context = local.context
}

provider "helm" {
  kubernetes {
    config_path    = local.kubeconfig
    config_context = local.context
  }
}

variable "image_tag" {
  description = "Tag of the local image already loaded into Kind."
  type        = string
  default     = "local"
}

variable "snapshot_threshold" {
  description = "Applied entries between Raft snapshots."
  type        = number
  default     = 64

  validation {
    condition     = var.snapshot_threshold >= 1 && floor(var.snapshot_threshold) == var.snapshot_threshold
    error_message = "The snapshot threshold must be a positive whole number."
  }
}

variable "enable_chaos_mesh" {
  description = "Install the Chaos Mesh controllers and containerd experiment daemon."
  type        = bool
  default     = true
}

resource "kubernetes_namespace" "lab" {
  for_each = toset(["raft-system", "monitoring", "chaos-testing"])
  metadata {
    name = each.key
  }
}

resource "kubernetes_config_map" "raft_dashboard" {
  metadata {
    name      = "raft-dashboard"
    namespace = kubernetes_namespace.lab["monitoring"].metadata[0].name
    labels    = { grafana_dashboard = "1" }
  }
  data = {
    "raft-dashboard.json" = file("${path.module}/../grafana/raft-dashboard.json")
  }
}

resource "helm_release" "monitoring" {
  name       = "monitoring"
  namespace  = kubernetes_namespace.lab["monitoring"].metadata[0].name
  repository = "oci://ghcr.io/prometheus-community/charts"
  chart      = "kube-prometheus-stack"
  version    = "94.3.0"
  atomic     = true
  timeout    = 600
  values = [yamlencode({
    alertmanager          = { enabled = false }
    nodeExporter          = { enabled = false }
    kubeEtcd              = { enabled = false }
    kubeScheduler         = { enabled = false }
    kubeControllerManager = { enabled = false }
    kubeProxy             = { enabled = false }
    defaultRules          = { create = false }
    grafana = {
      enabled                  = true
      defaultDashboardsEnabled = false
      sidecar = {
        dashboards  = { enabled = true }
        datasources = { defaultDatasourceEnabled = true, uid = "prometheus" }
      }
    }
    prometheus = {
      prometheusSpec = {
        retention      = "12h"
        scrapeInterval = "15s"
        resources = {
          requests = { cpu = "100m", memory = "256Mi" }
          limits   = { memory = "768Mi" }
        }
      }
    }
  })]
}

resource "helm_release" "raft" {
  name       = "raft"
  namespace  = kubernetes_namespace.lab["raft-system"].metadata[0].name
  chart      = local.raft_chart
  atomic     = true
  timeout    = 600
  depends_on = [helm_release.monitoring]

  values = [yamlencode({
    image             = { tag = var.image_tag }
    chartRevision     = sha256(join("", local.chart_files))
    snapshotThreshold = var.snapshot_threshold
  })]
}

resource "helm_release" "chaos_mesh" {
  count      = var.enable_chaos_mesh ? 1 : 0
  name       = "chaos-mesh"
  namespace  = kubernetes_namespace.lab["chaos-testing"].metadata[0].name
  repository = "https://charts.chaos-mesh.org"
  chart      = "chaos-mesh"
  version    = "2.8.9"
  atomic     = true
  timeout    = 600
  values = [yamlencode({
    dashboard         = { create = false }
    dnsServer         = { create = false }
    controllerManager = { replicaCount = 1 }
    chaosDaemon = {
      runtime    = "containerd"
      socketPath = "/run/containerd/containerd.sock"
      tolerations = [{
        key      = "node-role.kubernetes.io/control-plane"
        operator = "Exists"
        effect   = "NoSchedule"
      }]
    }
  })]
}
