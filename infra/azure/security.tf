resource "azurerm_key_vault" "lake" {
  name                       = "lakeforge-dev-kv"
  resource_group_name        = azurerm_resource_group.lake.name
  location                   = azurerm_resource_group.lake.location
  tenant_id                  = var.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  soft_delete_retention_days = 7
  purge_protection_enabled   = false
  tags                       = local.tags
}

resource "azurerm_role_assignment" "vault" {
  scope                = azurerm_key_vault.lake.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_databricks_access_connector.lake.identity[0].principal_id
}
