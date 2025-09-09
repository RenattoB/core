resource "databricks_job" "etl_rls_access_matrix" {
  name = "etl_rls_access_matrix"

    schedule {
    quartz_cron_expression = var.etl_rls_access_matrix.job_schedules
    timezone_id            = var.etl_rls_access_matrix.job_timezone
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
      value  = 780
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

  # == Task principal
  task {
    task_key            = var.etl_rls_access_matrix.tasks.rls_access_matrix.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_ingestion[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_rls_access_matrix.tasks.rls_access_matrix.notebook
      source        = "GIT"

      base_parameters = {
        env    = var.environment
        params = "--env ${var.environment}"
      }
    }

    dynamic "library" {
      for_each = local.default_python_libraries #Jose
      content {
        pypi {
          package = library.value
        }
      }
    }

    library {
      maven {
        coordinates = var.common.libs.crealytics_lib
      }
    }

  }

  tags = {
    use_case        = var.common.tags.use_case
    business_impact = var.etl_rls_access_matrix.tags.business_impact
    etl_type        = var.etl_rls_access_matrix.tags.etl_type
    schedule        = var.etl_rls_access_matrix.tags.schedule
    compute         = var.etl_rls_access_matrix.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
    }
}

# == Permisos para el job
resource "databricks_permissions" "etl_rls_access_matrix_job_permission" {
  job_id = databricks_job.etl_rls_access_matrix.id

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
