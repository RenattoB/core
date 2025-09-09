resource "databricks_job" "ETL_ORDER_TYPE" {
  name = "ETL_ORDER_TYPE"
  schedule {
    quartz_cron_expression = var.etl_order_type.job_schedules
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
        value = 360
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

 # -------------
 # Motivo Pedido
 # -------------
  task {
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    task_key            = var.etl_order_type.tasks.bronze_to_silver.motivo_pedido.name

    notebook_task {
      notebook_path = var.etl_order_type.tasks.bronze_to_silver.motivo_pedido.notebook
      source      = var.etl_order_type.source
      base_parameters = {
        env       = var.environment,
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

  task {
    depends_on {
      task_key = var.etl_order_type.tasks.bronze_to_silver.motivo_pedido.name
    }
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)

    task_key            = var.etl_order_type.tasks.mongo_etl.motivo_pedido.name

    notebook_task {
      notebook_path = var.etl_order_type.tasks.mongo_etl.motivo_pedido.notebook
      source      = var.etl_order_type.source
      base_parameters = {
        env       = var.environment,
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

 # ----------
 # Motivo MPT
 # ----------
  task {
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    task_key            = var.etl_order_type.tasks.bronze_to_silver.motivo_mpt.name

    notebook_task {
      notebook_path = var.etl_order_type.tasks.bronze_to_silver.motivo_mpt.notebook
      source      = var.etl_order_type.source
      base_parameters = {
        env       = var.environment,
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


#Silver_to_mongo_mpt

  task {
    depends_on {
      task_key = var.etl_order_type.tasks.bronze_to_silver.motivo_mpt.name
    }
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    task_key            = var.etl_order_type.tasks.mongo_etl.motivo_mpt.name
    notebook_task {
      notebook_path = var.etl_order_type.tasks.mongo_etl.motivo_mpt.notebook
      source      = var.etl_order_type.source
      base_parameters = {
        env       = var.environment,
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

  task {
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    task_key            = var.etl_order_type.tasks.mongo_etl.motivos.name
    notebook_task {
      notebook_path = var.etl_order_type.tasks.mongo_etl.motivos.notebook
      source      = var.etl_order_type.source
      base_parameters = {
        env       = var.environment,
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
    business_impact = var.etl_order_type.tags.business_impact
    etl_type        = var.etl_order_type.tags.etl_type
    schedule        = var.etl_order_type.tags.schedule
    compute         = var.etl_order_type.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }

}

resource "databricks_permissions" "etl_order_type_job_permission" {
  job_id = databricks_job.ETL_ORDER_TYPE.id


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
