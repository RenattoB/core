resource "databricks_job" "etl_master_employees" {
  name = "etl_master_employees"

  schedule {
    quartz_cron_expression = var.etl_master_employees.job_schedules
    timezone_id            = var.etl_master_employees.job_timezone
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
      value  = 840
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
    task_key            = var.etl_master_employees.tasks.ruta_asignada_codigo_vendedor.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_ingestion[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_master_employees.tasks.ruta_asignada_codigo_vendedor.notebook
      source        = "GIT"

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

  task {
    task_key            = var.etl_master_employees.tasks.ejecutivo_de_ventas_nombre.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_ingestion[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_master_employees.tasks.ejecutivo_de_ventas_nombre.notebook
      source        = "GIT"

      base_parameters = {
        env    = var.environment
        params = "--env ${var.environment}"
      }
    }

    depends_on {
      task_key = var.etl_master_employees.tasks.ruta_asignada_codigo_vendedor.name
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
    task_key            = var.etl_master_employees.tasks.ejecutivo_de_ventas_nombre_latest.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_ingestion[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_master_employees.tasks.ejecutivo_de_ventas_nombre_latest.notebook
      source        = "GIT"

      base_parameters = {
        env    = var.environment
        params = "--env ${var.environment}"
      }
    }

    depends_on {
      task_key = var.etl_master_employees.tasks.ejecutivo_de_ventas_nombre.name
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
    task_key            = var.etl_master_employees.tasks.mongo_data_master_employees.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_ingestion[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_master_employees.tasks.mongo_data_master_employees.notebook
      source        = "GIT"

      base_parameters = {
        env    = var.environment
        params = "--env ${var.environment}"
      }
    }

    depends_on {
      task_key = var.etl_master_employees.tasks.ejecutivo_de_ventas_nombre.name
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
}

resource "databricks_permissions" "etl_master_employees" {
  job_id = databricks_job.etl_master_employees.id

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