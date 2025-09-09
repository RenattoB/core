
# --------------------------
# Common variables
# --------------------------
variable "common" {
  type        = any
  description = "common parameters"
}

variable "environment" {
  description = "Environment"
  type        = string
}

#variable "kvenv" {
#  type        = string
#  description = "Key vault environment per environment"
#}

variable "subscription_id" {
  type        = string
}

#variable "confluent_kafka" {
#  type        = string
#  description = "pymongo lib version"
#}

##########################
#   AZURE PARAMS         #
##########################
variable "client_id" {
  type        = string
  description = "Azure service principal client id"
}

variable "client_secret" {
  type        = string
  description = "Azure service principal client secret"
}

variable "tenant_id" {
  type        = string
  description = "Azure tenant id"
}

variable "mongo_url" {
  description = "URL to Mongo"
  type        = string
}

# infrastructure

# variable "cluster_node_type_id" {
#   type        = string
#   description = "Cluster node type"
# }


# variable "cluster_node_type_id_large" {
#   type        = string
#   description = "Cluster node type L"
# }

# variable "cluster_node_type_id_engines" {
#   type        = string
#   description = "Cluster node type engines"
# }

# variable "cluster_node_type_id_confluent" {
#   type        = string
#   description = "Cluster node type confluent"
# }



# variable "driver_node_type_id_engines" {
#   type        = string
#   description = "Driver nodes engines"
# }

# variable "driver_node_type_id_confluent" {
#   type        = string
#   description = "Driver nodes confluent"
# }

# variable "time_off_confluent" {
#   type        = string
#   description = "time idle to off node"
# }
# variable "num_workers_confluent" {
#   type        = string
#   description = "total workers"
# }
# variable "min_workers_confluent" {
#   type        = string
#   description = "min num workers"
# }
# variable "max_workers_confluent" {
#   type        = string
#   description = "max num workers"
# }

# variable "time_off_engines" {
#   type        = string
#   description = "time idle to off node"
# }
# variable "num_workers_engines" {
#   type        = string
#   description = "total workers"
# }
# variable "min_workers_engines" {
#   type        = string
#   description = "min num workers"
# }
# variable "max_workers_engines" {
#   type        = string
#   description = "max num workers"
# }


# variable "time_off_node_l" {
#   type        = string
#   description = "time idle to off node"
# }

# variable "time_off_single_node" {
#   type        = string
#   description = "time idle to off node"
# }


locals {
  # Filtrar regiones si el entorno es producción
  filtered_regions = var.environment == "prd" ? flatten([for region, countries in var.region_cluster : region]) : []
}


# git source

variable "git_source_branch" {
  type        = string
  description = "Git repository branch"
}

### Cluster Single Node
variable "DATABRICKS_WORKSPACE_URL" {
  type        = string
  description = "Databricks workspace URL"
  sensitive   = true
}

variable "github_path" {
  type        = string
  description = "Github PAT to Databricks access"
}

#variable "urldatalakeprd" {
#  type        = string
#  description = "Python script"
#}

variable "webhook_notifications_id" {
  type        = string
  description = "Webhook id"
}

#Add variable Regios by country
###################################
# Node By Region #
###################################
variable "region_cluster" {
  description = "Map region"
  type        = map(list(string))
}

variable "orders_region_cluster" {
  description = "Map region"
  type        = map(list(string))
}

##########################
# ETL - PORTFOLIO_ENGINE PER COUNTRY#
##########################
variable "etl_portfolio_engine_per_country" {
  type        = any
  description = "Data domain name"
}

##########################
# ETL - BONUS/DISCOUNTS  PER COUNTRY#
##########################
variable "etl_bonus_discount_engine_per_country" {
  type        = any
  description = "Data domain name"
}

##########################
# ETL - PRICE_ENGINE PER COUNTRY#
##########################
variable "etl_price_engine_per_country" {
  type        = any
  description = "Price Engine Data Structure"
}

##########################
# ETL - engine historics#
##########################
variable "etl_engine_historics" {
  type        = any
  description = "Price Engine Data Structure"
}

###################################
# ETL - MASTER CLIENT             #
###################################
variable "etl_master_client" {
  type        = any
  description = "Data domain name"
}

###################################
# ETL - MATERIAL MASTER          #
###################################
variable "etl_material_master" {
  type        = any
  description = "Material Master folder structure"
}

###################################
# ETL - ETL_INVOICE Updates #
###################################
variable "etl_invoice" {
  type        = any
  description = "invoice check to update kafka and mongo"
}

#################################
# ETL - Rutas Activas #
#################################
variable "etl_active_routes" {
  type        = any
  description = "Data domain name"
}

#################################
# ETL - Despacho Bonificaciones #
#################################
variable "etl_despacho_bonificaciones" {
  type        = any
  description = "Data domain name"
}

###################################
# ETL - MASTER ORDER              #
###################################
variable "etl_master_order" {
  type        = any
  description = "Maestro de pedidos ampliada"
}

###################################
# ETL - MASTER INVOICE            #
###################################
variable "etl_master_invoice" {
  type        = any
  description = "Maestro de Facturación rediseñado"
}

####################################
# ETL - MASTER INVOICE PER COUNTRY #
####################################
variable "etl_master_invoice_per_country" {
  type        = any
  description = "Maestro de Facturación rediseñado - por país"
}

#################################
# ETL - RLS ACCESS MATRIX #
#################################
variable "etl_rls_access_matrix" {
  type        = any
  description = "Data domain etl_access_matrix"
}

###########################
# ETL - PLANES OBJETIVOS  #
###########################
variable "etl_planes_objetivos" {
  type        = any
  description = "Planes objetivos"
}

################################################
# ETL - etl_workflow_rls_ingest_topics        #
################################################
variable "etl_workflow_rls_ingest_topics" {
  type        = any
  description = "ETL Workflow RLS Ingestion"
}

###############################
# ETL - ESTRUCTURA COMERCIAL  #
###############################
variable "etl_master_employees" {
  type        = any
  description = "ETL MASTER EMPLOYEES"
}

#################################
# ETL - Order Type              #
#################################
variable "etl_order_type" {
  type        = any
  description = "Order Type terraform struct"
}

#################################
# ETL - Master Royalties        #
#################################
variable "etl_master_royalties" {
  type        = any
  description = "Order Type terraform struct"
}

#################################
# ETL - Master Table        #
#################################
variable "etl_master_table" {
  type        = any
  description = "Mastro historico de Indicadores"
}

#################################
# ETL - PROCESS RAW AMPLITUDE   #
#################################
variable "etl_process_raw_amplitude" {
  type        = any
  description = "Ingesta de indicadores de Amplitude para ciencia"
}

#################################
# ETL - TRADE SPEND  #
#################################
variable "etl_trade_spend" {
  type        = any
  description = "Ingesta de tablas de bronze hacia silver"

}
  
########################################
# ETL - SIGO SYNC ACCOUNTS AND USERS   #
########################################
variable "etl_sigo_accounts_daily" {
  type        = any
  description = "Configuration for the incremental ETL that syncs entities from SAP C4C (SIGO)."
}
###########################################
# ETL - SIGO SYNC TICKETS AND COMMENTS    #
###########################################
variable "etl_sigo_ticketing_intra_day" {
  type        = any
  description = "Configuration for the incremental ETL that syncs entities from SAP C4C (SIGO)."
}

#################################
# ETL - VISITAS SAP             #
#################################
variable "etl_visitas_sap" {
  type        = any
  description = "Visitas sap"
}

###########################################
# ETL - TASA_CAMBIO_DIVISA                #
###########################################
variable "etl_tasa_cambio_divisa" {
  type        = any
  description = "Tasa de Cambio de divisas"
}

####################################
# ETL - MASTER COLD MACHINE PER COUNTRY #
####################################
variable "etl_master_cold_machine_per_country" {
  type        = any
  description = "Maestro de Equipo frio rediseñado - por país"
}

###################################
# ETL - MASTER COLD MACHINE       #
###################################
variable "etl_master_cold_machine" {
  type        = any
  description = "Maestro de Equipo frio rediseñado"
}

##########################
# ETL COLD MACHINE SILVER - MONGO
##########################
variable "etl_cold_machine" {
  type        = any
  description = "Cold Machine Params"
}

#################################
# ETL - Battles config                #
#################################
variable "etl_battles_config" {
  type        = any
  description = "Battles terraform struct"
}

#################################
# ETL - Battles Centralized                #
#################################
variable "etl_battles_centralized" {
  type        = any
  description = "Battles centralized terraform struct"
}

#################################
# ETL - CLIENT PROFILING        #
#################################
variable "etl_client_profiling" {
  type        = any
  description = "ETL Client Profiling job struct"
}