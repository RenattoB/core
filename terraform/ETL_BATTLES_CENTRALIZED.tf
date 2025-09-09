resource "databricks_job" "etl_battles_centralized" {
  for_each = toset(var.common.countries)
  name     = "etl_battles_centralized_${each.key}"

  # schedule {
  #   quartz_cron_expression = var.etl_cron_derivation.job_schedules[each.key]
  #   timezone_id            = var.etl_cron_derivation.job_timezone[each.key]
  #   pause_status           = var.environment == "prd" ? var.etl_cron_derivation.trigger_status[each.key] : "PAUSED"
  # }

  email_notifications {
    on_failure                       = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }

  health {
    rules {
      metric = "RUN_DURATION_SECONDS"
      op     = "GREATER_THAN"
      value  = 120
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
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_confluent[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)
    
    task_key            = var.etl_battles_centralized.tasks.data_ingestion.name
    notebook_task {
      notebook_path = var.etl_battles_centralized.tasks.data_ingestion.notebook
      source        = var.etl_battles_centralized.source
      base_parameters = {
        env = var.environment,
        mongo_uri = var.mongo_url,
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_battles_centralized.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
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
      task_key = var.etl_battles_centralized.tasks.data_ingestion.name
    }
    existing_cluster_id = var.environment == "prd" ? element(data.databricks_cluster.cluster_confluent[*].cluster_id,0) : element(data.databricks_cluster.multinode_engines[*].id,0)
    
    task_key            = var.etl_battles_centralized.tasks.mongo_etl.mongo_battles_assigned.name
    notebook_task {
      notebook_path = var.etl_battles_centralized.tasks.mongo_etl.mongo_battles_assigned.notebook
      source        = var.etl_battles_centralized.source
      base_parameters = {
        env = var.environment,
        mongo_uri = var.mongo_url,
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_battles_centralized.job_parameters,
            { "country_cd" : each.key }
          ) : ["--${k}", v]
        ]))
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
 
  tags = {
    use_case        = var.common.tags.use_case
    business_impact = var.etl_battles_centralized.tags.business_impact
    etl_type        = var.etl_battles_centralized.tags.etl_type
    schedule        = var.etl_battles_centralized.tags.schedule
    compute         = var.etl_battles_centralized.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
    country         = each.key
  }
}



resource "databricks_permissions" "etl_battles_centralized_job_permission" {
  for_each = toset(var.common.countries)
  job_id   = databricks_job.etl_battles_centralized[each.key].id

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