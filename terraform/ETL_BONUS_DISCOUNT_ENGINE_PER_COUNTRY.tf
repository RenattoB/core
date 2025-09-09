resource "databricks_job" "etl_bonus_discount_engine_per_country" {
  for_each = toset(flatten([for region, countries in var.region_cluster : countries]))
  name     = "etl_engine_bonus_discount_${each.key}"
  schedule {
    quartz_cron_expression = var.etl_bonus_discount_engine_per_country.job_schedules[each.key]
    timezone_id            = var.etl_bonus_discount_engine_per_country.job_timezone[each.key]
    pause_status           = var.environment == "prd" ? var.etl_bonus_discount_engine_per_country.trigger_status[each.key] : "PAUSED"
  }

  email_notifications {
    on_failure                             = local.notification
    on_duration_warning_threshold_exceeded = local.notification
  }
  health {
    rules {
      metric = "RUN_DURATION_SECONDS"
      op     = "GREATER_THAN"
      value  = 600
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
    task_key            = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_discount_engine.name
    existing_cluster_id = var.environment == "prd" ? local.country_to_cluster_map[each.key] : element(data.databricks_cluster.multinode_engines[*].id, 0)

    notebook_task {
      notebook_path = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_discount_engine.notebook
      source        = var.etl_bonus_discount_engine_per_country.source
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_bonus_discount_engine_per_country.job_parameters,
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
      task_key = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_discount_engine.name
    }
    task_key            = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_engine.name
    existing_cluster_id = var.environment == "prd" ? local.country_to_cluster_map[each.key] : element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_engine.notebook
      source        = var.etl_bonus_discount_engine_per_country.source
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_bonus_discount_engine_per_country.job_parameters,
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
      task_key = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_discount_engine.name
    }
    task_key            = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.discounts_engine.name
    existing_cluster_id = var.environment == "prd" ? local.country_to_cluster_map[each.key] : element(data.databricks_cluster.multinode_engines[*].id, 0)
    #existing_cluster_id = var.environment == "prd" ? local.country_to_cluster_map[each.key] : element(databricks_cluster.cluster_confluent[*].id, 0)
    notebook_task {
      notebook_path = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.discounts_engine.notebook
      source        = var.etl_bonus_discount_engine_per_country.source
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_bonus_discount_engine_per_country.job_parameters,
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
      task_key = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_engine.name
    }
    task_key            = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_per_channel.name
    existing_cluster_id = var.environment == "prd" ? local.country_to_cluster_map[each.key] : element(data.databricks_cluster.multinode_engines[*].id, 0)
    notebook_task {
      notebook_path = var.etl_bonus_discount_engine_per_country.tasks.bronze_to_silver.bonus_per_channel.notebook
      source        = var.etl_bonus_discount_engine_per_country.source
      base_parameters = {
        "params" = join(" ", flatten([
          for k, v in merge(
            var.etl_bonus_discount_engine_per_country.job_parameters,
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
    use_case        = var.etl_bonus_discount_engine_per_country.tags.use_case
    business_impact = var.etl_bonus_discount_engine_per_country.tags.business_impact
    etl_type        = var.etl_bonus_discount_engine_per_country.tags.etl_type
    schedule        = var.etl_bonus_discount_engine_per_country.tags.schedule
    compute         = var.etl_bonus_discount_engine_per_country.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }
}

resource "databricks_permissions" "etl_bonus_discount_engine_per_country_job_permission" {
  for_each = toset(var.common.countries)
  job_id   = databricks_job.etl_bonus_discount_engine_per_country[each.key].id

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