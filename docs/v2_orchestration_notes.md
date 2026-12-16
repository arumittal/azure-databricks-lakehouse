# V2: orchestration with Azure Data Factory

V1 had to be run by hand from a notebook. V2 does not change the transformation code. It wraps the same notebook
in a Databricks job and has Azure Data Factory run that job on a schedule, with a retry and a failure email.

## What was built

| Item | Name | Settings |
|---|---|---|
| Databricks job | `olist_daily_pipeline` | One task `run_lakehouse`, notebook taken from this GitHub repo (branch `main`), Serverless compute |
| Data factory | `adf-retail-aru` | Same resource group and region as the rest of the project |
| Linked service | `ls_databricks` | Type Azure Databricks, authentication **managed identity**, Serverless |
| Pipeline | `pl_daily_lakehouse` | One *Databricks Job* activity `RunLakehouseJob`: timeout 1 hour, 1 retry after 120 seconds |
| Trigger | `tr_daily_6am` | Schedule, every day at 06:00 India Standard Time. Kept **Stopped** to save credit |
| Alert rule | `alert-pipeline-failed` | Azure Monitor metric alert on the factory: *Failed pipeline runs* > 0, checked every minute |
| Action group | `ag-aru-email` | Sends an email when the alert fires |

The JSON definitions are in [`adf/`](../adf) and [`databricks/`](../databricks). Workspace URL, subscription ID and
job ID are replaced with placeholders.

## Why a Databricks *Job* activity and not a *Notebook* activity

The job keeps all compute and source settings in one place in Databricks (Serverless, Git source, retries).
ADF only needs the job ID, so the pipeline stays small and the notebook can change without touching ADF.

## Access: two permissions are needed

ADF signs in to Databricks with its **system-assigned managed identity**, so there is no token or password.

1. **Azure RBAC:** the factory's managed identity has the **Contributor** role on the Databricks workspace resource.
2. **Inside Databricks:** the same identity is added to the workspace as a **service principal**
   (Settings → Identity and access → Service principals), with workspace access and without admin rights.

## Problem found while testing

The first debug runs failed with `User not authorized` (linked service test) and
`Processed HTTP request failed` (pipeline run, error 3200). The retry ran as designed and failed again.

The cause: step 1 alone is not enough. The Contributor role lets ADF reach the workspace resource in Azure,
but Databricks still did not know the identity. After adding the managed identity as a Databricks service
principal (step 2), the debug run succeeded: the ADF activity took 2 min 26 s and the Databricks job run
it started took 2 min 8 s.

## How to turn the schedule on

ADF Studio → **Manage** → **Triggers** → `tr_daily_6am` → **Start** → **Publish all**.
Stop it again the same way. Remember that every run uses Databricks compute.

## Cost notes (free account)

- The alert rule costs about $0.10 per month.
- The pipeline only costs money when it runs. With the trigger stopped, nothing runs on its own.
