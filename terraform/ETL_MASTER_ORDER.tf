resource "databricks_job" "ETL_MASTER_ORDER" {
  name = "etl_master_order"
  schedule {
    quartz_cron_expression = var.etl_master_order.job_schedules
    timezone_id            = var.etl_master_order.job_timezone
    pause_status           = var.environment == "prd" ? var.etl_master_order.job_trigger : "PAUSED"
  }

  email_notifications {
    on_failure                             = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }

  health {
    rules {
      metric = "RUN_DURATION_SECONDS"
      op     = "GREATER_THAN"
      value  = 3600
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
  #Ingesta pedidos
  task {
    task_key            = var.etl_master_order.tasks.dependencias.ingestar_pedidos.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_order.tasks.dependencias.ingestar_pedidos.notebook
      source        = "GIT"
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
        package = var.common.libs.pycountry
      }
    }
  }

  task {
    task_key            = "debug_validation_task"
    description         = "Skips secuential workflows if you're using run parameters (because they won't work)"
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)

    depends_on {
      task_key = var.etl_master_order.tasks.dependencias.ingestar_pedidos.name
    }

    notebook_task {
      notebook_path = "src/utils/tf_parameter_task"
    }
  }
  task {
    task_key    = "debug_conditional_task"
    description = "Skips secuential workflows if you're using run parameters (because they won't work)"
    depends_on {
      task_key = "debug_validation_task"
    }
    condition_task {
      op    = "EQUAL_TO"
      left  = "{{tasks.debug_validation_task.values.run_jobs}}"
      right = "true"
    }
  }

  #Actualiza pedidos
  dynamic "task" {
    for_each = toset(var.common.orders_countries)
    content {
      task_key            = "${var.etl_master_order.tasks.dependencias.actualiza_pedidos.name}_${task.value}"
      existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
      depends_on {
        task_key = "debug_conditional_task"
        outcome  = "true"
      }
      notebook_task {
        notebook_path = var.etl_master_order.tasks.dependencias.actualiza_pedidos.notebook
        source        = "GIT"
        base_parameters = {
          env = var.environment,
          "params" = join(" ", flatten([
            for k, v in merge(
              var.etl_master_order.job_parameters,
              { "country_cd" : task.value } # adding country to default task params
            ) : ["--${k}", v]
          ]))
        }
      }
    }
  }

  #Composicion combos
  dynamic "task" {
    for_each = toset(var.common.orders_countries)
    content {
      task_key            = "${var.etl_master_order.tasks.dependencias.composicion_combos.name}_${task.value}"
      existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
      depends_on {
        task_key = "${var.etl_master_order.tasks.dependencias.actualiza_pedidos.name}_${task.value}"
      }
      notebook_task {
        notebook_path = var.etl_master_order.tasks.dependencias.composicion_combos.notebook
        source        = "GIT"
        base_parameters = {
          env = var.environment,
          "params" = join(" ", flatten([
            for k, v in merge(
              var.etl_master_order.job_parameters,
              { "country_cd" : task.value } # adding country to default task params
            ) : ["--${k}", v]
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
        pypi {
          package = var.common.libs.pycountry
        }
      }
    }
  }


  #Actualiza pedidos ampliado
  dynamic "task" {
    for_each = toset(var.common.orders_countries)
    content {
      task_key            = "${var.etl_master_order.tasks.dependencias.actualiza_pedidos_ampliado.name}_${task.value}"
      existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
      depends_on {
        task_key = "${var.etl_master_order.tasks.dependencias.composicion_combos.name}_${task.value}"
      }

      notebook_task {
        notebook_path = var.etl_master_order.tasks.dependencias.actualiza_pedidos_ampliado.notebook
        source        = "GIT"
        base_parameters = {
          env = var.environment,
          "params" = join(" ", flatten([
            for k, v in merge(
              var.etl_master_order.job_parameters,
              { "country_cd" : task.value } # adding country to default task params
            ) : ["--${k}", v]
          ]))
        }
      }
    }
  }

  #Ejecutar maestro de regalias
  dynamic "task" {
    for_each = toset(var.common.countries)
    content {
      task_key    = "etl_master_royalties_${task.value}_run_job_task"
      description = "Trigger master royalty ETL for ${task.value}"
      depends_on {
        task_key = "${var.etl_master_order.tasks.dependencias.actualiza_pedidos_ampliado.name}_${task.value}"
      }
      run_job_task {
        job_id = databricks_job.etl_master_royalties[task.value].id
        job_parameters = {
          "params" = join(" ", flatten([
            for k, v in merge(
              var.etl_master_royalties.job_parameters,
              { "country_cd" : task.value } # adding country to default task params
            ) : ["--${k}", v]
          ]))
        }
      }
    }
  }

  #Crea vista consolidada
  task {
    task_key            = var.etl_master_order.tasks.dependencias.views_consolidation.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    dynamic "depends_on" {
      for_each = toset(var.common.countries)
      content {
        task_key = "etl_master_royalties_${depends_on.value}_run_job_task"
      }
    }
    notebook_task {
      notebook_path = var.etl_master_order.tasks.dependencias.views_consolidation.notebook
      source        = "GIT"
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
        package = var.common.libs.pycountry
      }
    }
  }

  tags = {
    use_case        = var.etl_master_order.tags.use_case
    business_impact = var.etl_master_order.tags.business_impact
    etl_type        = var.etl_master_order.tags.etl_type
    schedule        = var.etl_master_order.tags.schedule
    compute         = var.etl_master_order.tags.compute
    source          = var.common.tags.source
  }
}

resource "databricks_permissions" "etl_master_order_job_permission" {
  job_id = databricks_job.ETL_MASTER_ORDER.id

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
