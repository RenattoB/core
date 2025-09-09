resource "databricks_job" "ETL_MASTER_INVOICE_PER_COUNTRY"{
#  for_each = toset(var.common.countries)
  for_each = toset(flatten([for region, countries in var.orders_region_cluster : countries]))
  name     = "etl_master_invoice_${each.key}"

  schedule {
     quartz_cron_expression = var.etl_master_invoice_per_country.job_schedules[each.key]
     timezone_id            = var.etl_master_invoice_per_country.job_timezone[each.key]
     pause_status           = var.environment == "prd" ? var.etl_master_invoice_per_country.trigger_status[each.key] : "PAUSED"
  }

  email_notifications {
    on_failure = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }

  health {
    rules {
        metric = "RUN_DURATION_SECONDS"
        op = "GREATER_THAN"
        value = 1800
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
    task_key            = var.etl_master_invoice_per_country.tasks.por_pais.actualizar_precios_agrupados.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id,0)    
    notebook_task {
      notebook_path = var.etl_master_invoice_per_country.tasks.por_pais.actualizar_precios_agrupados.notebook
      source = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_invoice_per_country.job_parameters,
            { "country_cd" : each.key }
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
  task {
    task_key            = var.etl_master_invoice_per_country.tasks.por_pais.enrich_facturas.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id,0)    
    notebook_task {
      notebook_path = var.etl_master_invoice_per_country.tasks.por_pais.enrich_facturas.notebook
      source = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_invoice_per_country.job_parameters,
            { "country_cd" : each.key }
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
  task {
    task_key            = var.etl_master_invoice_per_country.tasks.por_pais.explode_facturas.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id,0)
    depends_on {
      task_key = var.etl_master_invoice_per_country.tasks.por_pais.enrich_facturas.name
    }
    depends_on {
      task_key = var.etl_master_invoice_per_country.tasks.por_pais.actualizar_precios_agrupados.name
    }

    notebook_task {
      notebook_path = var.etl_master_invoice_per_country.tasks.por_pais.explode_facturas.notebook
      source = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_invoice_per_country.job_parameters,
            { "country_cd" : each.key }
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
  task {
    task_key            = var.etl_master_invoice_per_country.tasks.por_pais.actualiza_facturas.name
    existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id,0)
    depends_on {
      task_key = var.etl_master_invoice_per_country.tasks.por_pais.explode_facturas.name
    }
    notebook_task {
      notebook_path = var.etl_master_invoice_per_country.tasks.por_pais.actualiza_facturas.notebook
      source = "GIT"
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_master_invoice_per_country.job_parameters,
            { "country_cd" : each.key }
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

  dynamic "task" {
    for_each = each.key != "ar" ? [1] : []
    content {
      task_key            = var.etl_master_invoice_per_country.tasks.por_pais.rls_views.name
      existing_cluster_id = element(data.databricks_cluster.cluster_photon[*].id, 0)
      depends_on {
        task_key = var.etl_master_invoice_per_country.tasks.por_pais.actualiza_facturas.name
      }
      notebook_task {
        notebook_path = var.etl_master_invoice_per_country.tasks.por_pais.rls_views.notebook
        source        = "GIT"
        base_parameters = {
          "params" = join(" ", flatten([
            for k, v in merge(
              var.etl_master_invoice_per_country.job_parameters,
              { "country_cd" : each.key }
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

  tags = {
    use_case = var.etl_master_invoice.tags.use_case
    business_impact = var.etl_master_invoice.tags.business_impact
    etl_type = var.etl_master_invoice.tags.etl_type
    schedule = var.etl_master_invoice.tags.schedule
    compute = var.etl_master_invoice.tags.compute
    source = var.common.tags.source
  }
}

resource "databricks_permissions" "etl_master_invoice_per_country_job_permission" {
  for_each = toset(var.common.orders_countries)
  job_id = databricks_job.ETL_MASTER_INVOICE_PER_COUNTRY[each.key].id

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
