resource "databricks_job" "etl_tasa_cambio_divisa" {
  name = "etl_tasa_cambio_divisa"

  timeout_seconds = 10800

  schedule {
    quartz_cron_expression = var.etl_tasa_cambio_divisa.job_schedule # Every day 4:45 am
    timezone_id            = var.etl_tasa_cambio_divisa.job_timezone
    pause_status           = var.environment == "prd" ? "UNPAUSED" : "PAUSED"
  }

  email_notifications {
    on_failure                             = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }

  health {
    rules {
      metric = "RUN_DURATION_SECONDS"
      op     = "GREATER_THAN"
      value  = 600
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
    task_key    = var.etl_tasa_cambio_divisa.tasks.data_ingestion.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_ingestion[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    description = "Tasa de cambio de divisas"

    notebook_task {
      notebook_path = var.etl_tasa_cambio_divisa.tasks.data_ingestion.notebook
      source        = var.etl_tasa_cambio_divisa.source
      base_parameters = {
        env    = var.environment
        params = "--env ${var.environment}"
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

  }

  tags = {
    use_case        = var.common.tags.use_case
    business_impact = var.etl_tasa_cambio_divisa.tags.business_impact
    etl_type        = var.etl_tasa_cambio_divisa.tags.etl_type
    schedule        = var.etl_tasa_cambio_divisa.tags.schedule
    compute         = var.etl_tasa_cambio_divisa.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }

}


resource "databricks_permissions" "etl_tasa_cambio_divisa" {
  job_id = databricks_job.etl_tasa_cambio_divisa.id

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

