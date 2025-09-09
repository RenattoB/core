resource "databricks_job" "etl_planes_objetivos" {
  name = "etl_planes_objetivos"

  schedule {
    quartz_cron_expression = var.etl_planes_objetivos.job_schedules
    timezone_id            = var.etl_planes_objetivos.job_timezone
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
      value  = 1200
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
    task_key            = var.etl_planes_objetivos.tasks.fill_tables.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_ingestion[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path   = var.etl_planes_objetivos.tasks.fill_tables.notebook
      source          =  var.etl_planes_objetivos.source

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
    business_impact = var.etl_planes_objetivos.tags.business_impact
    etl_type        = var.etl_planes_objetivos.tags.etl_type
    schedule        = var.etl_planes_objetivos.tags.schedule
    compute         = var.etl_planes_objetivos.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }
}

resource "databricks_permissions" "etl_planes_objetivos" {
  job_id = databricks_job.etl_planes_objetivos.id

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
