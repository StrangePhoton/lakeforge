resource "azurerm_databricks_workspace" "lake" {
  name                        = "lakeforge-dev-dbw"
  resource_group_name         = azurerm_resource_group.lake.name
  location                    = azurerm_resource_group.lake.location
  sku                         = "premium"
  managed_resource_group_name = "lakeforge-dev-dbw-rg"

  custom_parameters {
    storage_account_sku_name = "Standard_LRS"
  }

  tags = local.tags
}

resource "azurerm_databricks_access_connector" "lake" {
  name                = "lakeforge-dev-connector"
  resource_group_name = azurerm_resource_group.lake.name
  location            = azurerm_resource_group.lake.location

  identity {
    type = "SystemAssigned"
  }

  tags = local.tags
}

resource "azurerm_role_assignment" "lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.lake.identity[0].principal_id
}
