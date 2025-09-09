resource "databricks_job" "etl_invoice" {
  for_each = toset(var.common.countries)
  name     = "etl_invoice_status_sync_${each.key}"

  schedule {
    quartz_cron_expression = var.etl_invoice.job_schedules[each.key]
    timezone_id            = var.etl_invoice.job_timezone[each.key]
    pause_status           = var.environment == "prd" ? var.etl_invoice.trigger_status[each.key] : "PAUSED"
  }

  email_notifications {
    on_failure                             = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }

  health {
    rules {
      metric = "RUN_DURATION_SECONDS"
      op     = "GREATER_THAN"
      value  = 1020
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
    task_key            = var.etl_invoice.tasks.bronze_to_silver.invoice_base.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_invoice.tasks.bronze_to_silver.invoice_base.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_invoice.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
      }
    }
    dynamic "library" {
      for_each = var.common.default_libs.pypi
      content {
        pypi {
          package = library.value
        }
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

    dynamic "library" {
      for_each = var.common.default_libs.maven
      content {
        maven {
          coordinates = library.value
        }
      }
    }
  }

  task {
    depends_on {
      task_key = var.etl_invoice.tasks.bronze_to_silver.invoice_base.name
    }
    task_key            = var.etl_invoice.tasks.bronze_to_silver.invoice_core.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_invoice.tasks.bronze_to_silver.invoice_core.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_invoice.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
      }
    }
    dynamic "library" {
      for_each = var.common.default_libs.pypi
      content {
        pypi {
          package = library.value
        }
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

    dynamic "library" {
      for_each = var.common.default_libs.maven
      content {
        maven {
          coordinates = library.value
        }
      }
    }
  }

  task {
    depends_on {
      task_key = var.etl_invoice.tasks.bronze_to_silver.invoice_core.name
    }
    task_key            = var.etl_invoice.tasks.mongo_etl.invoice_mongo.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_invoice.tasks.mongo_etl.invoice_mongo.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_invoice.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
      }
    }
    dynamic "library" {
      for_each = var.common.default_libs.pypi
      content {
        pypi {
          package = library.value
        }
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

    dynamic "library" {
      for_each = var.common.default_libs.maven
      content {
        maven {
          coordinates = library.value
        }
      }
    }
  }

  task {
    depends_on {
      task_key = var.etl_invoice.tasks.bronze_to_silver.invoice_core.name
    }
    depends_on {
      task_key = var.etl_invoice.tasks.mongo_etl.invoice_mongo.name
    }
    task_key            = var.etl_invoice.tasks.silver_to_kafka.invoice_kafka.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_invoice.tasks.silver_to_kafka.invoice_kafka.notebook
      source        = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_invoice.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
      }
    }
    dynamic "library" {
      for_each = var.common.default_libs.pypi
      content {
        pypi {
          package = library.value
        }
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

    dynamic "library" {
      for_each = var.common.default_libs.maven
      content {
        maven {
          coordinates = library.value
        }
      }
    }
  }

  tags = {
    use_case        = var.etl_invoice.tags.use_case
    business_impact = var.etl_invoice.tags.business_impact
    etl_type        = var.etl_invoice.tags.etl_type
    schedule        = var.etl_invoice.tags.schedule
    compute         = var.etl_invoice.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }

}

resource "databricks_permissions" "etl_invoice_job_permission" {
  for_each = toset(var.common.countries)
  job_id   = databricks_job.etl_invoice[each.key].id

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
