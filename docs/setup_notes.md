# Setup notes

What was built, in order. Names are the ones used in this project; change them for your own setup.

## 1. Resource group and data lake

| Item | Value |
|---|---|
| Resource group | `rg-retail-data-platform` (Central India) |
| Storage account | `aruretaillake01`: Standard, LRS, **hierarchical namespace enabled** (this makes it ADLS Gen2) |
| Containers | `landing`, `bronze`, `silver`, `gold` (all private) |

Upload the 9 Olist CSV files into `landing`.

## 2. Databricks workspace

- Azure Databricks workspace `dbw-retail` in the same resource group and region.
- The workspace type is **Serverless**, so there is no cluster to create. Notebooks run on the built-in
  *Serverless* compute, which starts in seconds and shuts down on its own.

## 3. Secure access to the data lake (no keys)

1. **Access Connector for Azure Databricks** `dbw-retail-connector`, with system-assigned managed identity on.
2. On the storage account, **Access control (IAM) → Add role assignment**:
   role *Storage Blob Data Contributor*, member = the access connector's managed identity.
3. In Databricks, **Catalog → Create → Create a credential**:
   type *Azure Managed Identity*, name `aruretaillake_cred`, access connector ID =
   `/subscriptions/<subscription-id>/resourceGroups/rg-retail-data-platform/providers/Microsoft.Databricks/accessConnectors/dbw-retail-connector`.
4. **Catalog → Create → Create an external location**, one per container:

| Name | URL |
|---|---|
| `landing_loc` | `abfss://landing@aruretaillake01.dfs.core.windows.net/` |
| `bronze_loc` | `abfss://bronze@aruretaillake01.dfs.core.windows.net/` |
| `silver_loc` | `abfss://silver@aruretaillake01.dfs.core.windows.net/` |
| `gold_loc` | `abfss://gold@aruretaillake01.dfs.core.windows.net/` |

The connection test should pass Read, List, Write and Delete. The optional *file events* check can fail without
any impact here; choose **Force create**.

## 4. Run the pipeline

Open `notebooks/olist_lakehouse_pipeline.py` in Databricks, select **Serverless**, click **Run all**.
The notebook creates the `bronze`, `silver` and `gold` schemas itself (each with a managed location in its
own container), then builds every table and runs the data quality checks.

## 5. Cost control

- Use the Azure free account credit; never switch to pay-as-you-go unless you mean to.
- Serverless compute only bills while a notebook is running.
- When you are finished, delete the resource group to remove every resource in one step.
