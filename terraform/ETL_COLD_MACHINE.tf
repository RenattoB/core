resource "databricks_job" "NT_COLD_MACHINE" {
  name = "ETL_COLD_MACHINE"
  schedule {
    quartz_cron_expression = "0 10 3 * * ?" # Every day 03:10
    timezone_id            = "America/Guatemala"
    pause_status           = var.environment == "prd" ? "UNPAUSED" : "PAUSED"
  }
  email_notifications {
    on_failure = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }
  health {
    rules {
        metric = "RUN_DURATION_SECONDS"
        op = "GREATER_THAN"
        value = 180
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
    task_key = var.etl_cold_machine.tasks.bronze_to_silver.cold_machine_core.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_confluent[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)
    notebook_task {
      notebook_path = var.etl_cold_machine.tasks.bronze_to_silver.cold_machine_core.notebook
      source = var.etl_cold_machine.source
      base_parameters = {
        env = var.environment        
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
        package = var.common.libs.pymongo
      }
    }
  }
  
  task {
    task_key = var.etl_cold_machine.tasks.mongo_etl.cold_machine.name
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_confluent[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)
    notebook_task {
      notebook_path = var.etl_cold_machine.tasks.mongo_etl.cold_machine.notebook
      source = var.etl_cold_machine.source
      base_parameters = {
        env = var.environment,
        mongo_uri = var.mongo_url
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
        package = var.common.libs.pymongo
      }
    }
  }


  tags = {
    use_case = var.etl_master_invoice.tags.use_case
    business_impact = var.etl_master_invoice.tags.business_impact
    etl_type = var.etl_master_invoice.tags.etl_type
    schedule = var.etl_master_invoice.tags.schedule
    compute = var.etl_master_invoice.tags.compute
    source = var.common.tags.source
  }
}

resource "databricks_permissions" "etl_cold_machine_job_permission" {
  job_id = databricks_job.NT_COLD_MACHINE.id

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