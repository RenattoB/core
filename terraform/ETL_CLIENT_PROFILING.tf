resource "databricks_job" "ETL_CLIENT_PROFILING" {
  name = "ETL_CLIENT_PROFILING"

  schedule {
    quartz_cron_expression = "0 20 4 * * ?"
    timezone_id            = "America/Guatemala"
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
      value  = 300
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

  #######################################################
  # TAREA 1: data_master (bronze_to_silver)
  #######################################################
  task {
    task_key            = var.etl_client_profiling.tasks.bronze_to_silver.data_master.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_confluent[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_client_profiling.tasks.bronze_to_silver.data_master.script
      source        = var.etl_client_profiling.source

      # Ejemplo: mandar parámetros como un string
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in var.etl_client_profiling.job_parameters : ["--${k}", v]
        ]))
      }
    }

    timeout_seconds = 3600

    # Librerías (igual que en "battles")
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
  }

  #######################################################
  # TAREA 2: conditional_pending_process (bronze_to_silver)
  #######################################################
  task {
    depends_on {
      task_key = var.etl_client_profiling.tasks.bronze_to_silver.data_master.name
    }
    task_key    = var.etl_client_profiling.tasks.bronze_to_silver.conditional_pending_process.name
    description = "Trigger to process data if pending_validation is true"

    condition_task {
      op    = "EQUAL_TO"
      left  = "{{tasks.${var.etl_client_profiling.tasks.bronze_to_silver.data_master.name}.values.pending_validation}}"
      right = "true"
    }
  }

  #######################################################
  # TAREA 3: silver_gold (bronze_to_silver)
  #######################################################
  task {
    depends_on {
      task_key = var.etl_client_profiling.tasks.bronze_to_silver.conditional_pending_process.name
      outcome  = "true"
    }
    task_key            = var.etl_client_profiling.tasks.bronze_to_silver.silver_gold.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_confluent[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_client_profiling.tasks.bronze_to_silver.silver_gold.script
      source        = var.etl_client_profiling.source

      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in var.etl_client_profiling.job_parameters : ["--${k}", v]
        ]))
      }
    }
    timeout_seconds = 3600

    dynamic "library" {
      for_each = local.default_python_libraries
      content {
        pypi {
          package = library.value
        }
      }
    }
  }

  #######################################################
  # TAREA 4: mongo_app_etl (mongo_etl)
  #######################################################
  task {
    depends_on {
      task_key = var.etl_client_profiling.tasks.bronze_to_silver.silver_gold.name
    }
    task_key            = var.etl_client_profiling.tasks.mongo_etl.profiling.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_confluent[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_client_profiling.tasks.mongo_etl.profiling.script
      source        = var.etl_client_profiling.source
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in var.etl_client_profiling.job_parameters : ["--${k}", v]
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
  }

  tags = {
    use_case        = var.common.tags.use_case
    business_impact = var.etl_client_profiling.tags.business_impact
    etl_type        = var.etl_client_profiling.tags.etl_type
    schedule        = var.etl_client_profiling.tags.schedule
    compute         = var.etl_client_profiling.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }
}

resource "databricks_permissions" "etl_client_profiling_job_permission" {
  job_id = databricks_job.ETL_CLIENT_PROFILING.id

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