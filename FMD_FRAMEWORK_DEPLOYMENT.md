---
Title: Deploy the FMD Framework
Description: High-level overview of deploying the Fabric Metadata-Driven Framework (FMD) in Microsoft Fabric.
Topic: how-to
Date: 07/2025
Author: edkreuk
---

# Deploy the FMD Framework

![FMD Overview](/Images/FMD_Overview.png)

Use the FMD setup notebook to provision the framework's Fabric workspaces and artifacts. This page summarizes the deployment flow; see the [FMD Framework documentation](https://erwindekreuk.com/fmd-framework/) for detailed architecture, configuration, and operating guidance.

## Before you deploy

- Have access to the target Fabric capacity and permission to create or configure the required workspaces and items.
- Enable the Fabric tenant settings and assign the workspace roles required by the identity running the setup notebook. Creating Fabric domains requires a Fabric Administrator.
- Review the detailed documentation for environment-specific settings, connections, identity permissions, and optional demo data.

## Deployment overview

1. Import [`NB_SETUP_FMD.ipynb`](setup/NB_SETUP_FMD.ipynb) into a Fabric configuration workspace.
2. Set the target capacity, workspace names and roles, deployment options, and Fabric connection names in the notebook's configuration cell.
3. Run the notebook to create the framework workspaces and artifacts.
4. Create the Fabric SQL database connection against the deployed `SQL_FMD_FRAMEWORK` database, then run the notebook again so pipelines can bind to that connection.
5. Validate the deployed workspaces and use the detailed documentation for adding entities, configuring pipelines, and operating the framework.

The SQL database connection must be created after the first deployment because the database does not exist beforehand. The second deployment run is required to bind the connection to the deployed pipelines.

## Related resources

- [Detailed FMD Framework documentation](https://erwindekreuk.com/fmd-framework/)
- [Business Domain deployment overview](FMD_BUSINESS_DOMAIN_DEPLOYMENT.md)
