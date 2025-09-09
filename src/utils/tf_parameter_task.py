# Databricks notebook source
# COMMAND ----------
###############################
# Terraform Conditional Tasks
###############################

# Este notebook evalúa los parámetros utilizados en ciertos workflows que se ejecutan de manera secuencial
# con el objetivo de mitigar un problema de 'override' de parámetros cuando el job padre tiene seteados 
# parámetros específicos para la corrida (ejemplo: usar bronze_catalog en develop/qa)
# cuando pasa esto, la idea es que no se ejecuten los flujos 'hijos' gracias a este notebook

outcome = True

# COMMAND ----------
# Seteamos un string de params si no existe, o leemos el original
dbutils.widgets.text("params", "")
dbutils.widgets.text("full_execution", "")

run_parameters = dbutils.widgets.get("params")
print(f"Params: {run_parameters}")

full_execution = dbutils.widgets.get("full_execution")
full_execution = full_execution != ""
print("Full execution forced.")

# COMMAND ----------
# Procesamos el string de parametros

if run_parameters != "":
    print("This run has parameters. Setting outcome to False.")
    outcome = False

outcome = outcome or full_execution

# COMMAND ----------
print(f"Run children workflows?: {str(outcome)}")
dbutils.jobs.taskValues.set(key="run_jobs", value=outcome)
