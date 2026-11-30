output "resource_group_name" {
  description = "Name of the foundation resource group."
  value       = azurerm_resource_group.lake.name
}

output "resource_group_id" {
  description = "Azure resource id of the foundation resource group."
  value       = azurerm_resource_group.lake.id
}

output "location" {
  description = "Region of the foundation resource group."
  value       = azurerm_resource_group.lake.location
}

output "storage_account_name" {
  description = "Name of the ADLS Gen2 account."
  value       = azurerm_storage_account.lake.name
}

output "workspace_name" {
  description = "Name of the Databricks workspace."
  value       = azurerm_databricks_workspace.lake.name
}

output "key_vault_name" {
  description = "Name of the Key Vault. The vault contains no secret values."
  value       = azurerm_key_vault.lake.name
}

output "access_connector_name" {
  description = "Name of the Databricks access connector."
  value       = azurerm_databricks_access_connector.lake.name
}
