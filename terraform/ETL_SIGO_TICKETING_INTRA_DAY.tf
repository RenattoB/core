resource "databricks_job" "sigo_ticketing_intra_day" {
  name = "etl_sigo_ticketing_intra_day"

  schedule {
    quartz_cron_expression = var.etl_sigo_ticketing_intra_day.job_schedule
    timezone_id            = var.etl_sigo_ticketing_intra_day.job_timezone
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
      value  = 420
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

  dynamic "task" {
    for_each = var.etl_sigo_ticketing_intra_day.tasks
    content {
      task_key            = task.value.ingestion_task.name
      existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)
      notebook_task {
        notebook_path   = task.value.ingestion_task.notebook
        base_parameters = { env = var.environment, endpoint_key = task.key }
      }
    }
  }

  dynamic "task" {
    for_each = var.etl_sigo_ticketing_intra_day.tasks
    content {
      task_key            = task.value.transformation_task.name
      existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)

      depends_on {
        task_key = task.value.ingestion_task.name
      }

      # Dependencia condicional (solo para ticket_comments)
      dynamic "depends_on" {
        for_each = task.key == "ticket_comments" ? [var.etl_sigo_ticketing_intra_day.tasks.tickets.transformation_task.name] : []
        content {
          task_key = depends_on.value
        }
      }

      notebook_task {
        notebook_path   = task.value.transformation_task.notebook
        base_parameters = {
          env            = var.environment
          endpoint_key   = task.key
          upstream_task_name = task.value.ingestion_task.name
        }
      }
    }
  }

  task {
    task_key = var.etl_sigo_ticketing_intra_day.final_tasks.silver_to_mongo_tickets.name
    existing_cluster_id = element(data.databricks_cluster.multinode_engines[*].id, 0)

    depends_on {
      task_key = var.etl_sigo_ticketing_intra_day.tasks.tickets.transformation_task.name
    }
    depends_on {
      task_key = var.etl_sigo_ticketing_intra_day.tasks.ticket_comments.transformation_task.name
    }

    notebook_task {
      notebook_path = var.etl_sigo_ticketing_intra_day.final_tasks.silver_to_mongo_tickets.notebook
      base_parameters = {
        env       = var.environment,
        mongo_uri = var.mongo_url
      }
    }
  }

  tags = {
    use_case        = var.common.tags.use_case
    business_impact = var.etl_sigo_ticketing_intra_day.tags.business_impact
    etl_type        = var.etl_sigo_ticketing_intra_day.tags.etl_type
    schedule        = var.etl_sigo_ticketing_intra_day.tags.schedule
    compute         = var.etl_sigo_ticketing_intra_day.tags.compute
    source          = var.common.tags.source
    managed_by      = var.common.tags.managed_by
    environment     = var.environment
  }

}

resource "databricks_permissions" "sigo_ticketing_intra_day_permissions" {
  job_id = databricks_job.sigo_ticketing_intra_day.id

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