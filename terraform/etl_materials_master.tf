resource "databricks_job" "etl_material_master" {
  name = "etl_material_master"
  schedule {
    quartz_cron_expression = var.etl_material_master.job_schedule
    timezone_id            = var.etl_material_master.job_timezone
    pause_status           = "PAUSED"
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
    task_key            = var.etl_material_master.tasks.bronze_to_silver.material_master_blockage_silver.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_material_master.tasks.bronze_to_silver.material_master_blockage_silver.notebook
      source        = "GIT"
      base_parameters = {
        env       = var.environment,
        mongo_uri = var.mongo_url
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
      task_key = var.etl_material_master.tasks.bronze_to_silver.material_master_blockage_silver.name
    }
    task_key            = var.etl_material_master.tasks.bronze_to_silver.material_master_silver.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_material_master.tasks.bronze_to_silver.material_master_silver.notebook
      source        = "GIT"
      base_parameters = {
        env       = var.environment,
        mongo_uri = var.mongo_url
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
      task_key = var.etl_material_master.tasks.bronze_to_silver.material_master_silver.name
    }
    task_key            = var.etl_material_master.tasks.mongo_etl.master_materials_mongo.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)

    notebook_task {
      notebook_path = var.etl_material_master.tasks.mongo_etl.master_materials_mongo.notebook
      source        = "GIT"
      base_parameters = {
        env       = var.environment,
        mongo_uri = var.mongo_url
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
      task_key = var.etl_material_master.tasks.mongo_etl.master_materials_mongo.name
    }
    task_key            = var.etl_material_master.tasks.rls_view.master_materials_rls.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_material_master.tasks.rls_view.master_materials_rls.notebook
      source = "GIT"
      base_parameters = {
        env = var.environment,
        mongo_uri = var.mongo_url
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
    task_key            = var.etl_material_master.tasks.material_impuestos_unidades.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id,0)

    notebook_task {
      notebook_path = var.etl_material_master.tasks.material_impuestos_unidades.notebook
      source        = "GIT"

      base_parameters = {
        env    = var.environment
        params = "--env ${var.environment}"
      }
    }
  }


  tags = {
    use_case        = var.etl_material_master.tags.use_case
    business_impact = var.etl_material_master.tags.business_impact
    etl_type        = var.etl_material_master.tags.etl_type
    schedule        = var.etl_material_master.tags.schedule
    compute         = var.etl_material_master.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }
}

resource "databricks_permissions" "etl_material_master_job_permission" {
  job_id = databricks_job.etl_material_master.id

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
