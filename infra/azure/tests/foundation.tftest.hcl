mock_provider "azurerm" {
  mock_resource "azurerm_storage_account" {
    defaults = {
      id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/lakeforge-dev-rg/providers/Microsoft.Storage/storageAccounts/lakeforgedevlake"
    }
  }

  mock_resource "azurerm_key_vault" {
    defaults = {
      id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/lakeforge-dev-rg/providers/Microsoft.KeyVault/vaults/lakeforge-dev-kv"
    }
  }

  mock_resource "azurerm_databricks_access_connector" {
    defaults = {
      id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/lakeforge-dev-rg/providers/Microsoft.Databricks/accessConnectors/lakeforge-dev-connector"
      identity = {
        principal_id = "11111111-1111-1111-1111-111111111111"
        tenant_id    = "22222222-2222-2222-2222-222222222222"
        type         = "SystemAssigned"
      }
    }
  }
}

run "creates_the_dev_resource_group" {
  command = apply

  variables {
    subscription_id = "00000000-0000-0000-0000-000000000000"
    tenant_id       = "22222222-2222-2222-2222-222222222222"
    location        = "westeurope"
    environment     = "dev"
  }

  assert {
    condition     = azurerm_resource_group.lake.name == "lakeforge-dev-rg"
    error_message = "The foundation resource group must be lakeforge-dev-rg."
  }

  assert {
    condition     = azurerm_resource_group.lake.location == "westeurope"
    error_message = "The foundation resource group must stay in westeurope."
  }

  assert {
    condition     = azurerm_resource_group.lake.tags["project"] == "lakeforge"
    error_message = "The project tag must be lakeforge."
  }

  assert {
    condition     = azurerm_resource_group.lake.tags["environment"] == "dev"
    error_message = "The environment tag must be dev."
  }

  assert {
    condition     = azurerm_resource_group.lake.tags["managed_by"] == "terraform"
    error_message = "The managed_by tag must be terraform."
  }

  assert {
    condition     = azurerm_resource_group.lake.tags["classification"] == "synthetic"
    error_message = "The classification tag must be synthetic."
  }

  assert {
    condition     = output.resource_group_name == "lakeforge-dev-rg"
    error_message = "The name output must be lakeforge-dev-rg."
  }

  assert {
    condition     = output.location == "westeurope"
    error_message = "The location output must be westeurope."
  }

  assert {
    condition     = output.resource_group_id != ""
    error_message = "The mocked apply must return a resource group id."
  }

  assert {
    condition     = azurerm_storage_account.lake.name == "lakeforgedevlake"
    error_message = "The lake account must be lakeforgedevlake."
  }

  assert {
    condition     = azurerm_storage_account.lake.account_kind == "StorageV2" && azurerm_storage_account.lake.is_hns_enabled
    error_message = "The lake account must be ADLS Gen2."
  }

  assert {
    condition     = azurerm_storage_account.lake.account_tier == "Standard" && azurerm_storage_account.lake.account_replication_type == "LRS" && azurerm_storage_account.lake.access_tier == "Hot"
    error_message = "The lake account must be Standard hot LRS."
  }

  assert {
    condition     = azurerm_storage_account.lake.allow_nested_items_to_be_public == false
    error_message = "The lake account must keep nested items private."
  }

  assert {
    condition = toset([
      for filesystem in azurerm_storage_data_lake_gen2_filesystem.lake : filesystem.name
    ]) == toset(["landing", "bronze", "silver", "gold", "quality", "products"])
    error_message = "The lake filesystems must match the local data layout."
  }

  assert {
    condition     = azurerm_databricks_workspace.lake.name == "lakeforge-dev-dbw" && azurerm_databricks_workspace.lake.sku == "premium"
    error_message = "The workspace must be the premium lakeforge-dev-dbw workspace."
  }

  assert {
    condition     = azurerm_databricks_workspace.lake.managed_resource_group_name == "lakeforge-dev-dbw-rg"
    error_message = "The workspace must use lakeforge-dev-dbw-rg."
  }

  assert {
    condition     = azurerm_databricks_workspace.lake.custom_parameters[0].storage_account_sku_name == "Standard_LRS"
    error_message = "The workspace DBFS account must be Standard_LRS."
  }

  assert {
    condition     = azurerm_databricks_access_connector.lake.name == "lakeforge-dev-connector" && azurerm_databricks_access_connector.lake.identity[0].type == "SystemAssigned"
    error_message = "The access connector must use a system-assigned identity."
  }

  assert {
    condition     = azurerm_role_assignment.lake.role_definition_name == "Storage Blob Data Contributor" && azurerm_role_assignment.lake.scope == azurerm_storage_account.lake.id
    error_message = "The connector identity must be a blob contributor on the lake account."
  }

  assert {
    condition     = azurerm_storage_account.lake.min_tls_version == "TLS1_2" && azurerm_storage_account.lake.shared_access_key_enabled == false && azurerm_storage_account.lake.https_traffic_only_enabled
    error_message = "The lake account must require TLS 1.2 and Entra instead of account keys."
  }

  assert {
    condition     = azurerm_key_vault.lake.name == "lakeforge-dev-kv" && azurerm_key_vault.lake.sku_name == "standard" && azurerm_key_vault.lake.rbac_authorization_enabled
    error_message = "The vault must be the standard RBAC vault lakeforge-dev-kv."
  }

  assert {
    condition     = azurerm_key_vault.lake.purge_protection_enabled == false && azurerm_key_vault.lake.soft_delete_retention_days == 7
    error_message = "The vault must stay destroyable after the seven-day soft-delete window."
  }

  assert {
    condition     = azurerm_role_assignment.vault.role_definition_name == "Key Vault Secrets User" && azurerm_role_assignment.vault.scope == azurerm_key_vault.lake.id
    error_message = "The connector identity must be the only secrets reader on the vault."
  }

  assert {
    condition     = output.storage_account_name == "lakeforgedevlake" && output.workspace_name == "lakeforge-dev-dbw" && output.access_connector_name == "lakeforge-dev-connector" && output.key_vault_name == "lakeforge-dev-kv"
    error_message = "The lake outputs must match the resource names."
  }
}

run "rejects_a_non_dev_environment" {
  command = plan

  variables {
    subscription_id = "00000000-0000-0000-0000-000000000000"
    tenant_id       = "22222222-2222-2222-2222-222222222222"
    environment     = "prod"
  }

  expect_failures = [
    var.environment,
  ]
}
