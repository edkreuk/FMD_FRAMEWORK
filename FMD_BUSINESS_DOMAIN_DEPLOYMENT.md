---
Title: Deploy an FMD Business Domain
Description: High-level overview of deploying an FMD Business Domain in Microsoft Fabric.
Topic: how-to
Author: edkreuk
---

# Deploy an FMD Business Domain

![FMD Overview](/Images/FMD_DOMAIN_OVERVIEW.png)

The Business Domain setup notebook extends an existing FMD deployment with domain-specific Fabric workspaces and Gold-layer assets. This page outlines the deployment flow; see the [FMD Framework documentation](https://erwindekreuk.com/fmd-framework/) for detailed architecture, configuration, and operating guidance.

## Before you deploy

- Deploy the core FMD Framework first; the Business Domain deployment uses its configuration database and framework metadata.
- Have access to the target capacity and the permissions required to create workspaces and Fabric items. Creating Fabric domains requires a Fabric Administrator.
- Identify the business domain names, workspace roles, capacity, and any source/target Lakehouse settings required by your environment.
- Ensure the identity running setup has the appropriate workspace access and is included in any required security groups.

## Deployment overview

1. Import [`NB_SETUP_BUSINESS_DOMAINS.ipynb`](setup/NB_SETUP_BUSINESS_DOMAINS.ipynb) into a Fabric configuration workspace.
2. Configure the domain names, capacity, workspace roles, configuration database, and Lakehouse or shortcut settings in the notebook.
3. Run the notebook to provision the Business Domain workspaces and artifacts.
4. Verify the generated workspaces, Gold-layer assets, and access assignments; then follow the detailed documentation for loading and using domain data.

## Related resources

- [Detailed FMD Framework documentation](https://erwindekreuk.com/fmd-framework/)
- [Core FMD Framework deployment overview](FMD_FRAMEWORK_DEPLOYMENT.md)
