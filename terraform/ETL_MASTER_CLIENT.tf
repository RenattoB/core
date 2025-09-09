resource "databricks_job" "ETL_MASTER_CLIENT" {
  #  for_each = toset(var.common.countries)
  for_each = toset(flatten([for region, countries in var.region_cluster : countries]))
  name     = "etl_master_client_${each.key}"

  schedule {
    quartz_cron_expression = var.etl_master_client.job_schedules[each.key]
    timezone_id            = var.etl_master_client.job_timezone[each.key]
    pause_status           = var.environment == "prd" ? var.etl_master_client.trigger_status[each.key] : "PAUSED"
  }

  email_notifications {
    on_failure                             = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }

  health {
    rules {
      metric = "RUN_DURATION_SECONDS"
      op     = "GREATER_THAN"
      value  = 1140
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

  task {
    task_key            = var.etl_master_client.tasks.bronze_to_silver.master_client_silver.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_client.tasks.bronze_to_silver.master_client_silver.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_client.job_parameters,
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
      maven {
        coordinates = var.common.libs.mongo_spark_connector
      }
    }
    library {
      pypi {
        package = var.common.libs.pymongo
      }
    }
    library {
      pypi {
        package = var.common.libs.azure_storage
      }
    }
    library {
      pypi {
        package = var.common.libs.azure_identity
      }
    }
    library {
      pypi {
        package = var.common.libs.msgraph_core
      }
    }
    library {
      pypi {
        package = var.common.libs.pymsteams
      }
    }
    library {
      pypi {
        package = var.common.libs.pycountry
      }
    }
  }

  task {
    depends_on {
      task_key = var.etl_master_client.tasks.bronze_to_silver.master_client_silver.name
    }
    task_key            = var.etl_master_client.tasks.mongo_etl.master_client_mongo.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)

    notebook_task {
      notebook_path = var.etl_master_client.tasks.mongo_etl.master_client_mongo.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_client.job_parameters,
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
      maven {
        coordinates = var.common.libs.mongo_spark_connector
      }
    }

    library {
      pypi {
        package = var.common.libs.pymongo
      }
    }
    library {
      pypi {
        package = var.common.libs.azure_storage
      }
    }
  }
  tags = {
    use_case        = var.etl_master_client.tags.use_case
    business_impact = var.etl_master_client.tags.business_impact
    etl_type        = var.etl_master_client.tags.etl_type
    schedule        = var.etl_master_client.tags.schedule
    compute         = var.etl_master_client.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }

}

resource "databricks_permissions" "etl_master_client_job_permission" {
  for_each = toset(var.common.countries)
  job_id   = databricks_job.ETL_MASTER_CLIENT[each.key].id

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
