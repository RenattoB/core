resource "databricks_job" "etl_process_raw_amplitude" {
  name = "etl_process_raw_amplitude"
  schedule {
    quartz_cron_expression = var.etl_process_raw_amplitude.job_schedules
    timezone_id            = var.etl_process_raw_amplitude.job_timezone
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
      value  = 360 # Review to check for the hour of execution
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
    task_key            = var.etl_process_raw_amplitude.tasks.data_ingestion.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    notebook_task {
      notebook_path = var.etl_process_raw_amplitude.tasks.data_ingestion.notebook
      source        = var.etl_process_raw_amplitude.source
      base_parameters = {
        env = var.environment,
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

  task {
    task_key            = var.etl_process_raw_amplitude.tasks.bronze_promotion.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    depends_on {
      task_key = var.etl_process_raw_amplitude.tasks.data_ingestion.name
    }
    notebook_task {
      notebook_path = var.etl_process_raw_amplitude.tasks.bronze_promotion.notebook
      source        = var.etl_process_raw_amplitude.source
      base_parameters = {
        env = var.environment,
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
    business_impact = var.etl_process_raw_amplitude.tags.business_impact
    etl_type        = var.etl_process_raw_amplitude.tags.etl_type
    schedule        = var.etl_process_raw_amplitude.tags.schedule
    compute         = var.etl_process_raw_amplitude.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }

}

resource "databricks_permissions" "etl_process_raw_amplitude" {
  job_id = databricks_job.etl_process_raw_amplitude.id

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
