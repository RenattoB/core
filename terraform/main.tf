
data "databricks_cluster" "multinode_engines" {
  cluster_name = "MULTINODE-ENGINES"
}

data "databricks_cluster" "cluster_confluent" {
  cluster_name = "CLUSTER-CONFLUENT"
}

data "databricks_cluster" "cluster_ingestion" {
  cluster_name = "CLUSTER-INGESTION"
  count = var.environment == "prd" ? 1 : 0
}

data "databricks_cluster" "node_region" {
  for_each     = toset(local.filtered_regions)
  cluster_name = "NODE-REGION-${each.key}"
}

data "databricks_cluster" "cluster_photon" {
  cluster_name = "CLUSTER-PHOTON"
}

locals {
  default_python_libraries = [
    "git+https://${var.github_path}@github.com/pycoritas.git@v0.1"
  ]
  notification = [
  ]
}


locals {
  country_to_cluster_map = var.environment == "prd" ? merge(
    { for country in var.region_cluster["gt"] : country => data.databricks_cluster.node_region["gt"].cluster_id },
    { for country in var.region_cluster["cas"] : country => data.databricks_cluster.node_region["cas"].cluster_id },
    { for country in var.region_cluster["sa"] : country => data.databricks_cluster.node_region["sa"].cluster_id }
  ) : {}
}
