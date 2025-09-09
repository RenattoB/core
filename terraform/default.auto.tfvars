# ---------------------
#   COMMON (JOB PARAMS)
# ---------------------
common = {
  task = {
    max_retries               = 1
    min_retry_interval_millis = 120000
  }
  cluster = {
    spark_version      = "15.4.x-scala2.12"
    node_type_id       = "Standard_D16a_v4"
    num_workers        = 2
    data_security_mode = "SINGLE_USER"
  }
  default_libs = {
    maven = {
      crealytics_lib        = "com.crealytics:spark-excel_2.12:3.2.1_0.17.1"
      kafka_sql             = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
      mongo_spark_connector = "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0"
    }
    pypi = {
      azure_identity  = "azure-identity==1.15.0"
      azure_storage   = "azure-storage-blob"
      geopandas       = "geopandas==0.14.4"
      msgraph_core    = "msgraph-core==0.2.2"
      confluent_kafka = "confluent-kafka==2.6.1"
      pandas          = "pandas==1.5.3"
      pycountry       = "pycountry"
      pydantic        = "pydantic==2.9.2"
      pymongo         = "pymongo==4.7.0"
      pymsteams       = "pymsteams==0.2.2"
    }
  }
  libs = {
    azure_identity        = "azure-identity==1.15.0"
    msgraph_core          = "msgraph-core==0.2.2"
    pymongo               = "pymongo==4.7.0"
    mongo_spark_connector = "org.mongodb.spark:mongo-spark-connector_2.12:10.4.0"
    pymsteams             = "pymsteams==0.2.2"
    azure_storage         = "azure-storage-blob"
    pycountry             = "pycountry"
    crealytics_lib        = "com.crealytics:spark-excel_2.12:3.2.1_0.17.1"
    geopandas             = "geopandas==0.14.4"
    pandas                = "pandas==1.5.3"
    kafka_sql             = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    pydantic              = "pydantic==2.9.2"
  }
  libs_old = {
    azure_identity        = "azure-identity==1.12.0"
    msgraph_core          = "msgraph-core==0.2.2"
    pymongo               = "pymongo==4.3.3"
    mongo_spark_connector = "org.mongodb.spark:mongo-spark-connector_2.12:10.1.1"
    pymsteams             = "pymsteams==0.2.2"
    azure_storage         = "azure-storage-blob"
    pycountry             = "pycountry"
    crealytics_lib        = "com.crealytics:spark-excel_2.12:3.2.1_0.17.1"
  }

  git = {
    source_url      = "https://github.com/core-data-integration.git"
    source_provider = "gitHubEnterprise"
  }
  tags = {
    scope      = "data-digital"
    team_name  = "integration"
    managed_by = "terraform"
    source     = "core-data-integration"
    use_case   = "transversal"
  }
  custom_tags = {
    orc     = "orchestration"
    generic = "generic"
  }
  notification = {
    name     = "send_notification"
    notebook = "src/utils/notification_task"
    source   = "GIT"
  }

  countries = [
    "gt",
    "sv",
    "ec",
    "pe",
    "ni",
    "hn",
    "pr",
    "jm"
  ]

  orders_countries = [
    "gt",
    "sv",
    "ec",
    "pe",
    "ni",
    "hn",
    "pr",
    "jm",
    "ar"
  ]

  countries_b2c = ["gt"]

  countries_cold_machine = [
    "gt",
    "sv",
    "ec",
    "pe",
    "ni",
    "hn",    
  ]
}

# ---------------------
# Create clusters by regions
# ---------------------

region_cluster = {
  "gt"  = ["gt"]
  "cas" = ["sv", "hn", "ni", "pr", "jm"]
  "sa"  = ["ec", "pe"]
}

orders_region_cluster = {
  "gt"  = ["gt"]
  "cas" = ["sv", "hn", "ni", "pr", "jm"]
  "sa"  = ["ec", "pe", "ar"]
}

# ---------------------
# ETL - portfolio_engine PER COUNTRY
# ---------------------
etl_portfolio_engine_per_country = {
  job_schedules = {
    sv = "0 30 3 * * ?",
    pe = "0 30 3 * * ?",
    gt = "0 30 3 * * ?",
    ec = "0 30 3 * * ?",
    ni = "0 30 3 * * ?",
    hn = "0 30 3 * * ?",
    pr = "0 30 3 * * ?",
    jm = "0 30 3 * * ?",
  }
  job_timezone = {
    gt = "America/Guatemala",
    sv = "America/El_Salvador",
    ec = "America/Guayaquil",
    pe = "America/Lima",
    ni = "America/Managua",
    hn = "America/Tegucigalpa",
    pr = "America/Puerto_Rico",
    jm = "America/Jamaica",
  }
  trigger_status = {
    sv = "PAUSED",
    pe = "PAUSED",
    gt = "PAUSED",
    ec = "PAUSED",
    ni = "PAUSED",
    hn = "PAUSED",
    pr = "PAUSED",
    jm = "PAUSED",
  }

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_PORTFOLIO_ENGINE"
  }
  tasks = {
    bronze_to_silver = {
      portfolio_engine = {
        name     = "bronze_to_silver_portfolio_engine",
        notebook = "src/data_domain/bronze_to_silver/engine/portfolio_per_country"
      }
    }
  }
  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "adf-trigger"
    compute         = "compute-regional"
    use_case        = "portfolio"
  }
  source = "GIT"
}

# ---------------------
# ETL - bonus/discounts PER COUNTRY
# ---------------------
etl_bonus_discount_engine_per_country = {
  job_schedules = {
    sv = "0 30 3 * * ?",
    pe = "0 30 3 * * ?",
    gt = "0 30 3 * * ?",
    ec = "0 30 3 * * ?",
    ni = "0 30 3 * * ?",
    hn = "0 30 3 * * ?",
    pr = "0 30 3 * * ?",
    jm = "0 30 3 * * ?",
  }
  job_timezone = {
    gt = "America/Guatemala",
    sv = "America/El_Salvador",
    ec = "America/Guayaquil",
    pe = "America/Lima",
    ni = "America/Managua",
    hn = "America/Tegucigalpa",
    pr = "America/Puerto_Rico",
    jm = "America/Jamaica"
  }
  trigger_status = {
    sv = "PAUSED",
    pe = "PAUSED",
    gt = "PAUSED",
    ec = "PAUSED",
    ni = "PAUSED",
    hn = "PAUSED",
    pr = "PAUSED",
    jm = "PAUSED",
  }
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_BONUS_DISCOUNT_ENGINE"
  }
  tasks = {
    bronze_to_silver = {
      bonus_discount_engine = {
        name     = "bronze_to_silver_bonus_discount_engine",
        notebook = "src/data_domain/bronze_to_silver/engine/bonus_discounts_per_country"
      }
      bonus_engine = {
        name     = "bronze_to_silver_bonus_engine",
        notebook = "src/data_domain/bronze_to_silver/engine/bonus_per_country"
      }
      bonus_per_channel = {
        name     = "silver_to_silver_bonus_per_channel",
        notebook = "src/data_domain/bronze_to_silver/engine/bonus_per_channel"
      }
      discounts_engine = {
        name     = "bronze_to_silver_discounts_engine",
        notebook = "src/data_domain/bronze_to_silver/engine/discounts_per_country"
      }
    }
  }
  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "adf-trigger"
    compute         = "compute-regional"
    use_case        = "bonus-discount"
  }
  source = "GIT"
}

# ---------------------
# ETL - PRICE_ENGINE PER COUNTRY
# ---------------------
etl_price_engine_per_country = {
  job_schedules = {
    sv = "0 30 3 * * ?",
    pe = "0 30 3 * * ?",
    gt = "0 30 3 * * ?",
    ec = "0 30 3 * * ?",
    ni = "0 30 3 * * ?",
    hn = "0 30 3 * * ?",
    pr = "0 30 3 * * ?",
    jm = "0 30 3 * * ?"
  }
  job_timezone = {
    gt = "America/Guatemala",
    sv = "America/El_Salvador",
    ec = "America/Guayaquil",
    pe = "America/Lima",
    ni = "America/Managua",
    hn = "America/Tegucigalpa",
    pr = "America/Puerto_Rico",
    jm = "America/Jamaica"
  }
  trigger_status = {
    sv = "PAUSED",
    pe = "PAUSED",
    gt = "PAUSED",
    ec = "PAUSED",
    ni = "PAUSED",
    hn = "PAUSED",
    pr = "PAUSED",
    jm = "PAUSED"
  }

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_ROUTES"
  }
  tasks = {
    bronze_to_silver = {
      presales_offices = {
        name     = "bronze_to_silver_presales_offices",
        notebook = "src/data_domain/bronze_to_silver/engine/presales_offices_per_country"
      }
      price_engine = {
        name     = "bronze_to_silver_price_engine",
        notebook = "src/data_domain/bronze_to_silver/engine/pricing_per_country"
      }
      tax_engine = {
        name     = "bronze_to_silver_tax_engine",
        notebook = "src/data_domain/bronze_to_silver/engine/taxes_per_country"
      }
    }
  }
  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "adf-trigger"
    compute         = "compute-regional"
    use_case        = "price"
  }
  source = "GIT"
}

etl_engine_historics = {
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "etl_engine_historics"
  }
  tasks = {
    silvering = {
      historic_prices = {
        name     = "historic_prices",
        notebook = "src/data_domain/bronze_to_silver/engine/historics/pricing"
      }
    }
  }

  tags = {
    business_impact = "critical"
    etl_type        = "ingestion"
    schedule        = "adf-trigger"
    compute         = "compute-regional"
    use_case        = "history"
  }

  source = "GIT"
}

# --------------------------
# ETL - MASTER CLIENT
# --------------------------
etl_master_client = {
  job_schedules = {
    gt = "0 30 6,9,11,13,16 * * ?",  # 6:30, 9:30,  11:30,  13:30, 16 todos los dias en su zona horaria
    sv = "0 30 6,9,11,13,16 * * ?",  # 6:30, 9:30,  11:30,  13:30, 16 todos los dias en su zona horaria
    ec = "0 30 7,10,12,14,17 * * ?", # 7:30, 10:30,  12:30,  14:30, 17 todos los dias en su zona horaria
    pe = "0 30 7,10,12,14,17 * * ?", # 7:30, 10:30,  12:30,  14:30, 17 todos los dias en su zona horaria
    ni = "0 30 6,9,11,13,16 * * ?",  # 6:30, 9:30,  11:30,  13:30, 16 todos los dias en su zona horaria
    hn = "0 30 6,9,11,13,16 * * ?",  # 6:30, 9:30,  11:30,  13:30, 16 todos los dias en su zona horaria
    pr = "0 30 8,11,13,15,18 * * ?", # 8:30, 11:30,  13:30,  15:30, 18 todos los dias en su zona horaria
    jm = "0 30 8,11,13,15,18 * * ?", # 8:30, 11:30,  13:30,  15:30, 18 todos los dias en su zona horaria
  }
  job_timezone = {
    gt = "America/Guatemala",
    sv = "America/El_Salvador",
    ec = "America/Guayaquil",
    pe = "America/Lima",
    ni = "America/Managua",
    hn = "America/Tegucigalpa",
    pr = "America/Puerto_Rico",
    jm = "America/Jamaica",
  }
  trigger_status = {
    gt = "PAUSED",
    ec = "PAUSED",
    sv = "PAUSED",
    pe = "PAUSED",
    ni = "PAUSED",
    hn = "PAUSED",
    pr = "PAUSED",
    jm = "PAUSED",
  }
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_CLIENT"
  }
  tasks = {
    bronze_to_silver = {
      master_client_silver = {
        name     = "bronze_to_silver_master_client"
        notebook = "src/data_domain/bronze_to_silver/clients/bronze_to_silver_master_client"
      },
    }
    mongo_etl = {
      master_client_mongo = {
        name     = "silver_to_mongo_master_client",
        notebook = "src/data_domain/bronze_to_silver/clients/silver_to_mongo_master_client"
      }
    }
  }
  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "adf-trigger"
    compute         = "compute-XL"
    use_case        = "client"
  }
  source = "GIT"
}

# ---------------------
# ETL - material_master
# ---------------------
etl_material_master = {
  job_schedule = "0 30 3 * * ?"
  job_timezone = "America/Guatemala",
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "etl_material_master"
  }
  tasks = {
    bronze_to_silver = {
      material_master_blockage_silver = {
        name     = "bronze_to_silver_material_master_blockage"
        notebook = "src/data_domain/bronze_to_silver/materials/blocked_material_master"
      },
      material_master_silver = {
        name     = "bronze_to_silver_material_master"
        notebook = "src/data_domain/bronze_to_silver/materials/material_master"
      },
    }
    mongo_etl = {
      master_materials_mongo = {
        name     = "silver_to_mongo_material_master",
        notebook = "src/data_domain/bronze_to_silver/materials/mongo_materials"
      }
    }
    rls_view = {
      master_materials_rls = {
        name     = "silver_to_rls_material_master",
        notebook = "src/data_domain/bronze_to_silver/materials/vw_material"
      }
    }
    material_impuestos_unidades = {
      name        = "material_impuestos_unidades"
      description = "Material impuesto unidad"
      notebook    = "src/etl/commercial/material/material_impuestos_unidades"
    }
  }
  tags = {
    business_impact = "critical"
    etl_type        = "ingestion"
    schedule        = "adf-trigger"
    compute         = "compute-XL"
    use_case        = "material"
  }
  source = "GIT"
}

# --------------------------
# ETL - Update ETL_INVOICE into mongo and kafka
# --------------------------
etl_invoice = {
  job_schedules = {
    gt = "0 0 5 * * ?", # 5am todos los dias en su zona horaria
    sv = "0 0 5 * * ?", # 5am todos los dias en su zona horaria
    ec = "0 0 6 * * ?", # 6am todos los dias en su zona horaria
    pe = "0 0 6 * * ?", # 6am todos los dias en su zona horaria
    ni = "0 0 6 * * ?", # 6am todos los dias en su zona horaria
    hn = "0 0 6 * * ?", # 4am todos los dias en su zona horaria
    pr = "0 0 6 * * ?", # 4am todos los dias en su zona horaria
    jm = "0 0 6 * * ?", # 4am todos los dias en su zona horaria
  }
  job_timezone = {
    gt = "America/Guatemala",
    sv = "America/El_Salvador",
    ec = "America/Guayaquil",
    pe = "America/Lima",
    ni = "America/Managua",
    hn = "America/Tegucigalpa",
    pr = "America/Puerto_Rico",
    jm = "America/Jamaica",
  }
  trigger_status = {
    gt = "UNPAUSED",
    sv = "UNPAUSED",
    ec = "UNPAUSED",
    pe = "UNPAUSED",
    ni = "UNPAUSED",
    hn = "UNPAUSED",
    pr = "UNPAUSED",
    jm = "UNPAUSED",
  }
  job_enabled_countries = {
    "gt" = "true"
    "sv" = "true"
    "ec" = "true"
    "pe" = "true"
    "ni" = "true"
    "hn" = "false"
    "pr" = "true"
    "jm" = "true"
  }
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "etl_invoive"
  }
  tasks = {
    bronze_to_silver = {
      invoice_base = {
        name     = "mongo_to_bronze_invoice",
        notebook = "src/data_domain/bronze_to_silver/invoice/invoice_base"
      }
      invoice_core = {
        name     = "bronze_to_silver_invoice",
        notebook = "src/data_domain/bronze_to_silver/invoice/invoice_enrichment"
      }
    }
    mongo_etl = {
      invoice_mongo = {
        name     = "silver_to_mongo_invoice",
        notebook = "src/etl/invoice/invoice_to_mongo"
      }
    }
    silver_to_kafka = {
      invoice_kafka = {
        name     = "silver_to_kafka_invoice",
        notebook = "src/etl/invoice/invoice_to_kafka"
      }
    }
  }

  tags = {
    business_impact = "high"
    etl_type        = "mongo-write"
    schedule        = "daily"
    compute         = "compute-XL"
    use_case        = "invoice"
  }

  source = "GIT"
}

# --------------------------
# ETL - Rutas Activas
# --------------------------
etl_active_routes = {
  job_schedule = "0 0 2 * * ?",

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_ACTIVE_ROUTES"
  }
  tasks = {
    bronze_to_silver = {
      active_routes = {
        name     = "bronze_to_silver",
        notebook = "src/data_domain/bronze_to_silver/routes/active_routes"
      }
    }
    silver_to_mongo = {
      name     = "mongo_to_silver",
      notebook = "src/etl/active_routes"
    }
  }

  tags = {
    business_impact = "critical"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-regional"
    use_case        = "route"
  }

  source = "GIT"
}

# ----------------------------
# ETL - DESPACHO BONIFICACIONES
# ----------------------------
etl_despacho_bonificaciones = {
  job_schedules = "0 0 5 * * ?"
  job_timezone  = "America/Guatemala"
  trigger_status = {
    gt = "UNPAUSED",
    sv = "UNPAUSED",
    ec = "UNPAUSED",
    pe = "UNPAUSED",
    ni = "PAUSED",
    hn = "PAUSED",
    pr = "PAUSED",
    jm = "UNPAUSED",
  }
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_DESPACHO_BONIFICACIONES"
  }
  tasks = {
    bronze_to_silver = {
      despacho_bonificaciones = {
        name     = "bronze_to_silver",
        notebook = "src/tasks/core/_01_bronze_to_silver/despacho_bonificaciones"
      }
    }
  }

  tags = {
    business_impact = "medium"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }

  source = "GIT"
}

# --------------------------
# ETL - MASTER ORDER
# --------------------------
etl_master_order = {
  job_schedules = "0 30 2 * * ?"
  job_timezone  = "America/Guatemala"
  job_trigger   = "UNPAUSED"
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_ORDER"
  }
  tasks = {
    dependencias = {
      composicion_combos = {
        name     = "00_composicion_combos",
        notebook = "src/data_master/facturacion/02_flujo_por_pais/00_composicion_combos"
      }
      ingestar_pedidos = {
        name     = "01_ingestar_pedidos",
        notebook = "src/data_master/pedidos/01_dependencias/01_ingestar_pedidos"
      }
      actualiza_pedidos = {
        name     = "01_actualiza_maestro_pedidos",
        notebook = "src/data_master/pedidos/02_flujo_por_pais/01_actualiza_maestro_pedidos"
      }
      actualiza_pedidos_ampliado = {
        name     = "02_actualiza_maestro_pedidos_ampliada",
        notebook = "src/data_master/pedidos/02_flujo_por_pais/02_actualiza_maestro_pedidos_ampliado"
      }
      views_consolidation = {
        name     = "views_consolidation",
        notebook = "src/data_master/regalias/03_vistas_consolidadas"
      }
    }
  }
  tags = {
    use_case        = "transversal"
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }
  source = "GIT"
}

# --------------------------
# ETL - MASTER INVOICE MAIN
# --------------------------
etl_master_invoice = {
  job_schedules = "0 0 5 * * ?"
  job_timezone  = "America/Guatemala"
  job_trigger   = "PAUSED"
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_INVOICE"
  }
  tasks = {
    dependencias = {
      historico_precios_legacy = {
        name     = "00_historico_precios_legacy",
        notebook = "src/data_master/facturacion/01_dependencias/00_historico_precios_legacy"
      }
      ingestar_facturas = {
        name     = "02_ingestar_facturas",
        notebook = "src/data_master/facturacion/01_dependencias/02_ingestar_facturas"
      }
      vistas_consolidadas = {
        name     = "03_vistas_consolidadas",
        notebook = "src/data_master/facturacion/01_dependencias/03_vistas_consolidadas"
      }
    }
  }
  tags = {
    use_case        = "transversal"
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }
  source = "GIT"
}

# --------------------------------
# ETL - MASTER INVOICE PER COUNTRY
# --------------------------------
etl_master_invoice_per_country = {
  job_schedules = {
    gt = "0 30 6 * * ?",
    sv = "0 30 6 * * ?",
    ec = "0 30 6 * * ?",
    pe = "0 30 6 * * ?",
    ni = "0 30 6 * * ?",
    hn = "0 30 6 * * ?",
    pr = "0 30 6 * * ?",
    jm = "0 30 6 * * ?",
    ar = "0 30 6 * * ?",
  }
  job_timezone = {
    gt = "America/Guatemala",
    sv = "America/El_Salvador",
    ec = "America/Guayaquil",
    pe = "America/Lima",
    ni = "America/Managua",
    hn = "America/Tegucigalpa",
    pr = "America/Puerto_Rico",
    jm = "America/Jamaica",
    ar = "America/Guatemala",
  }
  trigger_status = {
    gt = "PAUSED",
    ec = "PAUSED",
    sv = "PAUSED",
    pe = "PAUSED",
    ni = "PAUSED",
    hn = "PAUSED",
    pr = "PAUSED",
    jm = "PAUSED",
    ar = "PAUSED",
  }
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_INVOICE_PER_COUNTRY"
  }
  tasks = {
    por_pais = {
      actualizar_precios_agrupados = {
        name     = "01_actualizar_precios_agrupados",
        notebook = "src/data_master/facturacion/02_flujo_por_pais/01_actualizar_precios_agrupados"
      }
      enrich_facturas = {
        name     = "02_enrich_facturas",
        notebook = "src/data_master/facturacion/02_flujo_por_pais/02_enrich_facturas"
      }
      explode_facturas = {
        name     = "03_explode_facturas",
        notebook = "src/data_master/facturacion/02_flujo_por_pais/03_explode_facturas"
      }
      actualiza_facturas = {
        name     = "04_actualiza_maestro_facturacion",
        notebook = "src/data_master/facturacion/02_flujo_por_pais/04_actualiza_maestro_facturacion"
      }
      rls_views = {
        name     = "05_rls_views",
        notebook = "src/data_master/facturacion/02_flujo_por_pais/05_rls_views"
      }
    }
  }
  tags = {
    use_case        = "transversal"
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }
  source = "GIT"
}

# ---------------------
# ETL - RLS_ACCESS_MATRIX
# ---------------------
etl_rls_access_matrix = {
  job_schedules = "0 35 3,10,13,16 * * ?"

  job_timezone   = "America/Guatemala"
  trigger_status = "UNPAUSED"

  job_parameters = {
    "job_id"        = "{{job_id}}"
    "parent_run_id" = "{{parent_run_id}}"
    "workflow_name" = "etl_rls_access_matrix"
  }

  tasks = {
    rls_access_matrix = {
      name        = "00_rls_access_matrix"
      description = "Updates RLS Access Matrix"
      notebook    = "src/etl/commercial/rls/00_rls_access_matrix"
    }
  }

  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-s"
  }
}

#########################################
# ETL - WORKFLOW RLS INGEST TOPICS      #
#########################################

etl_workflow_rls_ingest_topics = {
  job_schedule = "0 0 6 * * ?"
  job_timezone = "America/Guatemala"

  job_parameters = {
    job_id        = "{{job_id}}"
    parent_run_id = "{{parent_run_id}}"
    workflow_name = "etl_portafolio_lista"
  }

  tasks = {
    "ingestion" : {
      "ingest_topics" : {
        "name" : "01_ingest_topics",
        "notebook" : "src/etl/commercial/rls_ingest/ingest_topics_rls"
      },
    }
  }

  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-L"
  }

  source = "GIT"
}

# ------------------------
# ETL - PLANES_OBJETIVOS -
# ------------------------
etl_planes_objetivos = {
  job_schedules = "0 33 5 * * ?"

  job_timezone   = "America/Guatemala"
  trigger_status = "UNPAUSED"

  job_parameters = {
    "job_id"        = "{{job_id}}"
    "parent_run_id" = "{{parent_run_id}}"
    "workflow_name" = "etl_planes_objetivos"
  }

  tasks = {
    fill_tables = {
      name        = "maestro_objetivos_silver_promotion"
      description = "Disponbiliza la información de objetivos en la capa silver - ex_fact_objetivos"
      notebook    = "src/data_domain/bronze_to_silver/objectives/fact_objetivos"
    }
  }

  tags = {
    use_case        = "transversal"
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-S"
  }

  source = "GIT"
}

# ----------------------------
# ETL - ESTRUCTURA_COMERCIAL -
# ----------------------------
etl_master_employees = {
  job_schedules = "0 0 3 * * ?"

  job_timezone   = "America/Guatemala"
  trigger_status = "UNPAUSED"

  job_parameters = {
    "job_id"        = "{{job_id}}"
    "parent_run_id" = "{{parent_run_id}}"
    "workflow_name" = "etl_master_employees"
  }

  tasks = {
    ruta_asignada_codigo_vendedor = {
      name        = "ruta_asignada_codigo_vendedor"
      description = "Rutas Activas"
      notebook    = "src/etl/commercial/estructura/ruta_asignada_codigo_vendedor"
    }

    ejecutivo_de_ventas_nombre = {
      name        = "ejecutivo_de_ventas_nombre"
      description = "Rutas Activas MC1"
      notebook    = "src/etl/commercial/estructura/ejecutivo_de_ventas_nombre"
    }

    ejecutivo_de_ventas_nombre_latest = {
      name        = "ejecutivo_de_ventas_nombre_latest"
      description = "Ruta clientes"
      notebook    = "src/etl/commercial/estructura/ejecutivo_de_ventas_nombre_latest"
    }
    mongo_data_master_employees = {
      name        = "mongo_data_master_employees"
      description = "Sends extended employee info to mongodb"
      notebook    = "src/data_domain/silver_to_mongo/data_master/employees"
    }
  }

  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-S"
  }
}
# ----------------------------
# ETL - ORDER TYPE -
# ----------------------------
etl_order_type = {
  job_schedules = "35 0 5 * * ?"
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_ORDER_TYPE"
  }
  tasks = {
    bronze_to_silver = {
      motivo_mpt = {
        name     = "bronze_to_silver_motivo_mpt",
        notebook = "src/data_domain/bronze_to_silver/order_type/motivo_mpt"
      }
      motivo_pedido = {
        name     = "bronze_to_silver_motivo_pedido",
        notebook = "src/data_domain/bronze_to_silver/order_type/motivo_pedido"
      }
    }
    mongo_etl = {
      motivo_mpt = {
        name     = "etl_motivo_mpt",
        notebook = "src/etl/order_type/motivo_mpt"
      }
      motivo_pedido = {
        name     = "etl_motivo_pedido",
        notebook = "src/etl/order_type/motivo_pedido"
      }
      motivos = {
        name     = "etl_motivos",
        notebook = "src/etl/order_type/motivos"
      }
    }
  }

  tags = {
    business_impact = "medium"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }

  source = "GIT"
}

etl_master_royalties = {
  job_schedules = "35 0 5 * * ?"
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_ROYALTIES"
  }
  tasks = {
    bronze_to_silver = {
      name     = "bronze_silver_royalties",
      notebook = "src/data_master/regalias/01_actualiza_regalias"
    }

    views_creation = {
      name     = "views_creation",
      notebook = "src/data_master/regalias/02_vistas_rls"
    }
  }

  tags = {
    use_case        = "transversal"
    business_impact = "medium"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }

  source = "GIT"
}

# ----------------------------
# ETL - MASTER TABLE
# ----------------------------

etl_master_table = {
  job_schedules = "0 30 5 * * ?" # Every day at 6:30am - Se ejecuta hasta esta hora para que esté listo el log de pedido sugerido
  job_timezone  = "America/Guatemala"

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_TABLE"
  }

  tasks = {
    dependencias = {
      facturacion = {
        name     = "indicadores_facturacion",
        notebook = "src/master_table/01_historico/indicadores_facturacion"
      }
      regalias_volumen_desplazado = {
        name     = "indicadores_regalias_volumen_desplazado",
        notebook = "src/master_table/01_historico/indicadores_regalias_volumen_desplazado"
      }
      fecha_primer_ultimo_pedido = {
        name     = "indicadores_fecha_primer_ultimo_pedido",
        notebook = "src/master_table/01_historico/indicadores_fecha_primer_ultimo_pedido"
      }
      frio_perfecto = {
        name     = "indicadores_frio_perfecto",
        notebook = "src/master_table/01_historico/indicadores_frio_perfecto"
      }
      lealtad = {
        name     = "indicadores_lealtad",
        notebook = "src/master_table/01_historico/indicadores_lealtad"
      }
      trade_spen = {
        name     = "indicadores_trade_spen",
        notebook = "src/master_table/01_historico/indicadores_trade_spend"
      }
      pepsichat = {
        name     = "indicadores_pepsichat",
        notebook = "src/master_table/01_historico/indicadores_pepsichat"
      }
      equipo_frio = {
        name     = "indicadores_equipo_frio",
        notebook = "src/master_table/01_historico/indicadores_equipo_frio"
      }
      facturacion_portafolio = {
        name     = "indicadores_facturacion_portafolio",
        notebook = "src/master_table/01_historico/indicadores_facturacion_portafolio"
      }
      derivaciones = {
        name     = "indicadores_derivaciones",
        notebook = "src/master_table/01_historico/indicadores_derivaciones"
      }
      pedido_sugerido = {
        name     = "indicadores_pedido_sugerido",
        notebook = "src/master_table/01_historico/indicadores_pedido_sugerido"
      }
      efectividad_atencion = {
        name     = "indicadores_efectividad_atencion",
        notebook = "src/master_table/01_historico/indicadores_efectividad_atencion"
      }
    }
    maestro = {
      maestro_indicadores_historico = {
        name     = "maestro_indicadores_historico",
        notebook = "src/master_table/01_historico/maestro_indicadores_historico"
      }
      maestro_indicadores_diario = {
        name     = "maestro_indicadores_historico_diario",
        notebook = "src/master_table/01_historico/maestro_indicadores_historico_diario"
      }
      maestro_indicadores_mes_actual = {
        name     = "maestro_indicadores_mes_actual",
        notebook = "src/master_table/02_mes_actual/maestro_indicadores_mes_actual"
      }
    }
  }
  tags = {
    use_case        = "transversal"
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }

  source = "GIT"
}

# -------------------------------
# ETL - PROCESS RAW AMPLITUDE
# -------------------------------
etl_process_raw_amplitude = {
  job_schedules = "0 0 5 * * ?",
  job_timezone  = "America/Guatemala"

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "etl_process_raw_amplitude"
  }
  tasks = {
    data_ingestion = {
      name     = "raw_amplitude_ingestion",
      notebook = "src/etl/amplitude/raw_amplitude_ingestion"
    }

    bronze_promotion = {
      name     = "amplitude_bronze_promotion",
      notebook = "src/etl/amplitude/amplitude_bronze_promotion"
    }
  }

  tags = {
    use_case        = "transversal"
    business_impact = "low"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-S"
  }

  source = "GIT"
}

# -------------------------------
# ETL - TRADE SPEND
# -------------------------------
etl_trade_spend = {
  job_schedules = "0 0 6 * * ?",
  job_timezone  = "America/Guatemala"

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "etl_trade_spend"
  }
  tasks = {
    silver_to_gold = {
      name     = "silver_to_gold",
      notebook = "src/data_domain/bronze_to_silver/trade/trade_spend"
    }
  }

  tags = {
    use_case        = "transversal"
    business_impact = "low"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-S"
  }
}
# ----------------------------
# ETL - SIGO Sync for users and accounts
# ----------------------------
etl_sigo_accounts_daily = {
  job_schedule = "0 0 3 * * ?"
  job_timezone = "America/Guatemala"

  tasks = {
    corporate_accounts = {
      ingestion_task = {
        name     = "ingest_sigo_corporate_accounts_to_bronze"
        notebook = "src/data_domain/api_to_bronze/sigo/sigo_ingestion_task"
      },
      transformation_task = {
        name     = "transform_sigo_corporate_accounts_to_silver"
        notebook = "src/data_domain/bronze_to_silver/sigo/sigo_transformation_task"
      }
    },
    request_party_users = {
      ingestion_task = {
        name     = "ingest_sigo_request_party_users_to_bronze"
        notebook = "src/data_domain/api_to_bronze/sigo/sigo_ingestion_task"
      },
      transformation_task = {
        name     = "transform_sigo_request_party_users_to_silver"
        notebook = "src/data_domain/bronze_to_silver/sigo/sigo_transformation_task"
      }
    },
    surveys = {
      ingestion_task = {
        name     = "ingest_sigo_surveys_to_bronze"
        notebook = "src/data_domain/api_to_bronze/sigo/sigo_ingestion_task"
      },
      transformation_task = {
        name     = "transform_sigo_surveys_to_silver"
        notebook = "src/data_domain/bronze_to_silver/sigo/sigo_transformation_task"
      }
    }
  }

  final_tasks = {
    silver_to_mongo_accounts = {
      name     = "silver_to_mongo_corporate_accounts"
      notebook = "src/data_domain/silver_to_mongo/sigo/silver_to_mongo_accounts"
    }
  }

  tags = {
    business_impact = "low"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
    use_case        = "sigo-sync"
  }

  source = "GIT"
}

# ----------------------------
# ETL - SIGO Sync for tickets and comments
# ----------------------------
etl_sigo_ticketing_intra_day = {
  job_schedule = "0 0 7,10,13,16,19,22 * * ?"
  job_timezone = "America/Guatemala"

  tasks = {
    tickets = {
      ingestion_task = {
        name     = "ingest_sigo_tickets_to_bronze"
        notebook = "src/data_domain/api_to_bronze/sigo/sigo_ingestion_task"
      },
      transformation_task = {
        name     = "transform_sigo_tickets_to_silver"
        notebook = "src/data_domain/bronze_to_silver/sigo/sigo_transformation_task"
      }
    },
    ticket_comments = {
      ingestion_task = {
        name     = "ingest_sigo_ticket_comments_to_bronze"
        notebook = "src/data_domain/api_to_bronze/sigo/sigo_ingestion_task"
      },
      transformation_task = {
        name     = "transform_sigo_ticket_comments_to_silver"
        notebook = "src/data_domain/bronze_to_silver/sigo/sigo_transformation_task"
      }
    }
  }

  final_tasks = {
    silver_to_mongo_tickets = {
      name     = "silver_to_mongo_customer_tickets"
      notebook = "src/data_domain/silver_to_mongo/sigo/silver_to_mongo_tickets"
    }
  }

  tags = {
    business_impact = "medium"
    etl_type        = "ingestion"
    schedule        = "multi-hour"
    compute         = "compute-XL"
    use_case        = "sigo-sync"
  }

  source = "GIT"
}

# ---------------------
# ETL - ETL_VISITAS_SAP
# ---------------------
etl_visitas_sap = {
  job_schedules = "0 0 5 * * ?"

  job_timezone   = "America/Guatemala"
  trigger_status = "UNPAUSED"

  job_parameters = {
    "job_id"        = "{{job_id}}"
    "parent_run_id" = "{{parent_run_id}}"
    "workflow_name" = "etl_visitas_sap"
  }

  tasks = {
    delta_visitas = {
      name        = "delta_visitas"
      description = "Lista visitas"
      notebook    = "src/etl/commercial/visitas/delta_visitas"
    }

    maestro_visitas = {
      name        = "maestro_visitas"
      description = "Maestro visitas"
      notebook    = "src/etl/commercial/visitas/maestro_visitas"
    }
  }

  tags = {
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-s"
  }
}

# -------------------------------
# ETL - TASA_CAMBIO_DIVISA
# -------------------------------
etl_tasa_cambio_divisa = {
  job_schedule = "0 45 4 * * ?",
  job_timezone = "America/Guatemala"

  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "etl_tasa_cambio_divisa"
  }
  tasks = {
    data_ingestion = {
      name     = "tasa_cambio_divisa",
      notebook = "src/etl/commercial/tasa_cambio/tasa_cambio_divisa"
    }
  }

  tags = {
    use_case        = "transversal"
    business_impact = "low"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-S"
  }

  source = "GIT"
}
# --------------------------------
# ETL - MASTER INVOICE PER COUNTRY
# --------------------------------
etl_master_cold_machine_per_country = {
  job_schedules = {
    gt = "0 30 6 * * ?",
    sv = "0 30 6 * * ?",
    ec = "0 30 6 * * ?",
    pe = "0 30 6 * * ?",
    ni = "0 30 6 * * ?",
    hn = "0 30 6 * * ?",
    pr = "0 30 6 * * ?",
    jm = "0 30 6 * * ?",
  }
  job_timezone = {
    gt = "America/Guatemala",
    sv = "America/El_Salvador",
    ec = "America/Guayaquil",
    pe = "America/Lima",
    ni = "America/Managua",
    hn = "America/Tegucigalpa",
    pr = "America/Puerto_Rico",
    jm = "America/Jamaica",
  }
  trigger_status = {
    gt = "PAUSED",
    ec = "PAUSED",
    sv = "PAUSED",
    pe = "PAUSED",
    ni = "PAUSED",
    hn = "PAUSED",
    pr = "PAUSED",
    jm = "PAUSED",
  }
  job_enabled_countries = {
    gt = "true",
    ec = "true",
    sv = "true",
    pe = "true",
    ni = "true",
    hn = "true",
    pr = "false",
    jm = "false",
  }
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_COLD_MACHINE_PER_COUNTRY"
  }
  tasks = {
    por_pais = {
      indicadores_rojomasnegro = {
        name     = "01_indicadores_rojomasnegro",
        notebook = "src/data_master/cold_machine/02_flujo_por_pais/01_red_black_indicators"
      }
      wellington = {
        name     = "02_wellington",
        notebook = "src/data_master/cold_machine/02_flujo_por_pais/02_wellington"
      }
      calculo_semaforo = {
        name     = "03_calculo_semaforo",
        notebook = "src/data_master/cold_machine/02_flujo_por_pais/03_color_status_process"
      }
      actualiza_motor_equipo_frio = {
        name     = "04_actualiza_motor_equipo_frio",
        notebook = "src/data_master/cold_machine/02_flujo_por_pais/04_update_engine_cold_machine"
      }       
    }
  }
  tags = {
    use_case        = "transversal"
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }
  source = "GIT"
}

# --------------------------
# ETL - MASTER COLD MACHINE MAIN
# --------------------------
etl_master_cold_machine = {
  job_schedules = "0 0 5 * * ?"
  job_timezone  = "America/Guatemala"
  job_trigger   = "PAUSED"
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_MASTER_COLD_MACHINE"
  }
  tasks = {
    dependencias = {
      equipo_frio_manual = {
        name     = "00_equipo_frio_manual",
        notebook = "src/data_master/cold_machine/01_dependencias/00_manual_cold_machine"
      }
      criterios_rojomasnegro = {
        name     = "00_criterios_rojomasnegro",
        notebook = "src/data_master/cold_machine/01_dependencias/00_criterion_red_black"
      }
      wellington = {
        name     = "00_criterios_wellington",
        notebook = "src/data_master/cold_machine/01_dependencias/00_wellington"
      }
      equipo_frio_base = {
        name     = "01_equipo_frio_base",
        notebook = "src/data_master/cold_machine/01_dependencias/01_cold_machine_base"
      }
      historico_movimientos = {
        name     = "01_equipo_frio_historico_movimientos",
        notebook = "src/data_master/cold_machine/01_dependencias/02_cold_machine_assign"
      }
      vistas_rls_equipo_frio = {
        name     = "02_crea_actualiza_views_rls",
        notebook = "src/data_master/cold_machine/01_dependencias/03_view_rls"
      }
    }
  }
  tags = {
    use_case        = "transversal"
    business_impact = "high"
    etl_type        = "ingestion"
    schedule        = "daily"
    compute         = "compute-XL"
  }
  source = "GIT"
}

# ---------------------
# ETL - COLD MACHINE
# ---------------------
etl_cold_machine = {
  job_parameters = {
    "job_id"        = "{{job_id}}",
    "parent_run_id" = "{{parent_run_id}}",
    "workflow_name" = "ETL_COLD_MACHINE"
  }
  tasks = {
    bronze_to_silver = {
      cold_machine_core = {
        name = "bronze_to_silver_cold_machine_core_structure",
        notebook = "src/data_domain/bronze_to_silver/cold_machine/cold_machine_result"
      }
    }
    mongo_etl = {
      cold_machine = {
        name = "etl_cold_machine",
        notebook = "src/etl/cold_machine/cold_machine_mongo"
      }
    }
  }
  tags = {
    use_case        = "cold_machine"
    business_impact = "medium"
    etl_type        = "mongo-write"
    schedule        = "daily"
    compute         = "compute-S"
  }
  source = "GIT"
}

# --------------------
# ETL - Battles
# --------------------
etl_battles_config = {
  job_parameters = {
    job_id        = "{{job_id}}",
    parent_run_id = "{{parent_run_id}}",
    workflow_name = "ETL_BATTLES_CONFIG"
  }
  tasks = {
    mongo_etl = {
      battles = {
        name   = "etl_battles",
        script = "src/data_domain/battles/battles"
      }
    }
  }
  tags = {
    business_impact = "low"
    etl_type        = "mongo-write"
    schedule        = "daily"
    compute         = "compute-S"
  }
  source = "GIT"
}

##########################
# ETL - CLIENT PROFILING #
##########################
etl_client_profiling = {
  job_parameters = {
    job_id        = "{{job_id}}"
    parent_run_id = "{{parent_run_id}}"
    workflow_name = "ETL_CLIENT_PROFILING"
  }
  tasks = {
    bronze_to_silver = {
      data_master = {
        name   = "mongo_to_silver_data_master"
        script = "src/data_domain/client_profiling/mongo_core_to_silver_data_master"
      }
      conditional_pending_process = {
        name = "conditional_pending_process"
        # Esta no tiene script, pues es condition_task
      }
      silver_gold = {
        name   = "silver_to_gold_indicadores_digitales"
        script = "src/data_domain/client_profiling/silver_to_gold_indicadores_digitales"
      }
    }
    mongo_etl = {
      profiling = {
        name   = "mongo_app_etl"
        script = "src/etl/client_profiling"
      }
    }
  }
  tags = {
    business_impact = "low"
    etl_type        = "mongo-write"
    schedule        = "daily"
    compute         = "compute-S"
  }
  source = "GIT"
}

############################
# ETL - BATTLES CENTRALIZED #
############################
etl_battles_centralized = {
  job_parameters = {
    job_id        = "{{job_id}}",
    parent_run_id = "{{parent_run_id}}",
    workflow_name = "ETL_BATTLES_CENTRALIZED"
  }
  tasks = {
    data_ingestion = {
      name     = "batallas_silver",
      notebook = "src/data_domain/battles/battles_centralized"
    }

    mongo_etl = {
      mongo_battles_assigned = {
        name     = "silver_to_mongo_battles_assigned",
        notebook = "src/data_domain/silver_to_mongo/battles/silver_to_mongo_battles_centralized"
      }
    }
  }
  tags = {
    business_impact = "low"
    etl_type        = "mongo-write"
    schedule        = "daily"
    compute         = "compute-S"
  }
  source = "GIT"
}