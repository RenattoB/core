resource "databricks_job" "etl_master_royalties" {
  for_each = toset(flatten([for region, countries in var.region_cluster : countries]))
  name     = "etl_master_royalties_${each.key}"

  email_notifications {
    on_failure                             = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }

  health {
    rules {
      metric = "RUN_DURATION_SECONDS"
      op     = "GREATER_THAN"
      value  = 3600
    }
  }

  dynamic "webhook_notifications" {
    for_each = var.environment == "prd" ? [1] : []
    content {
      on_failure {
        id = var.webhook_notifications_id
      }
      on_duration_warning_threshold_exceeded {
        id = var.webhook_notifications_id
      }
    }
  }

  git_source {
    url      = var.common.git.source_url
    provider = var.common.git.source_provider
    branch   = var.git_source_branch
  }
  #Maestro de regalias
  task {
    task_key            = var.etl_master_royalties.tasks.bronze_to_silver.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_royalties.tasks.bronze_to_silver.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_royalties.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
      }
    }
    dynamic "library" {
      for_each = local.default_python_libraries
      content {
        pypi {
          package = library.value
        }
      }
    }
    library {
      pypi {
        package = var.common.libs.pycountry
      }
    }
  }

  #Creacion de vistas consolidadas
  task {
    task_key            = var.etl_master_royalties.tasks.views_creation.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    depends_on {
      task_key = var.etl_master_royalties.tasks.bronze_to_silver.name
    }
    notebook_task {
      notebook_path = var.etl_master_royalties.tasks.views_creation.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_royalties.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
      }
    }
    dynamic "library" {
      for_each = local.default_python_libraries
      content {
        pypi {
          package = library.value
        }
      }
    }
    library {
      pypi {
        package = var.common.libs.pycountry
      }
    }
  }

  tags = {
    use_case        = var.etl_master_royalties.tags.use_case
    business_impact = var.etl_master_royalties.tags.business_impact
    etl_type        = var.etl_master_royalties.tags.etl_type
    schedule        = var.etl_master_royalties.tags.schedule
    compute         = var.etl_master_royalties.tags.compute
    source          = var.common.tags.source
  }
}

resource "databricks_permissions" "etl_master_royalties_job_permission" {
  for_each = toset(var.common.countries)
  job_id   = databricks_job.etl_master_royalties[each.key].id

  access_control {
    group_name       = "users"
    permission_level = "CAN_VIEW"
  }
  access_control {
    group_name       = var.environment == "prd" ? "dtb-${var.environment}-digital" : "dtb-${var.environment}"
    permission_level = "CAN_MANAGE_RUN"
  }
  access_control {
    group_name       = "dtb-${var.environment}-adf"
    permission_level = "CAN_MANAGE_RUN"
  }
}
