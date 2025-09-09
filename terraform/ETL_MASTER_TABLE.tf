resource "databricks_job" "ETL_MASTER_TABLE" {
  name = "etl_master_table"
  schedule {
    quartz_cron_expression = var.etl_master_table.job_schedules
    timezone_id            = var.etl_master_table.job_timezone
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
      value  = 4000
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

  # Dependencias tasks
  task {
    task_key            = var.etl_master_table.tasks.dependencias.facturacion.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.facturacion.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.regalias_volumen_desplazado.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.regalias_volumen_desplazado.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.fecha_primer_ultimo_pedido.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.fecha_primer_ultimo_pedido.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.frio_perfecto.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.frio_perfecto.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.lealtad.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.lealtad.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.trade_spen.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.trade_spen.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.pepsichat.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.pepsichat.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.facturacion_portafolio.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.facturacion_portafolio.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.derivaciones.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.derivaciones.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.pedido_sugerido.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.pedido_sugerido.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.dependencias.efectividad_atencion.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_master_table.tasks.dependencias.efectividad_atencion.notebook
      source        = var.etl_master_table.source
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

  # Maestro tasks
  task {
    task_key            = var.etl_master_table.tasks.maestro.maestro_indicadores_historico.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.facturacion.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.regalias_volumen_desplazado.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.fecha_primer_ultimo_pedido.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.frio_perfecto.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.lealtad.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.trade_spen.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.pepsichat.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.facturacion_portafolio.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.derivaciones.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.pedido_sugerido.name
    }
    depends_on {
      task_key = var.etl_master_table.tasks.dependencias.efectividad_atencion.name
    }
    notebook_task {
      notebook_path = var.etl_master_table.tasks.maestro.maestro_indicadores_historico.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.maestro.maestro_indicadores_diario.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    depends_on {
      task_key = var.etl_master_table.tasks.maestro.maestro_indicadores_historico.name
    }
    notebook_task {
      notebook_path = var.etl_master_table.tasks.maestro.maestro_indicadores_diario.notebook
      source        = var.etl_master_table.source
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
    task_key            = var.etl_master_table.tasks.maestro.maestro_indicadores_mes_actual.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
    depends_on {
      task_key = var.etl_master_table.tasks.maestro.maestro_indicadores_historico.name
    }
    notebook_task {
      notebook_path = var.etl_master_table.tasks.maestro.maestro_indicadores_mes_actual.notebook
      source        = var.etl_master_table.source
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
    business_impact = var.etl_master_table.tags.business_impact
    etl_type        = var.etl_master_table.tags.etl_type
    schedule        = var.etl_master_table.tags.schedule
    compute         = var.etl_master_table.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }

}

resource "databricks_permissions" "ETL_MASTER_TABLE" {
  job_id = databricks_job.ETL_MASTER_TABLE.id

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
