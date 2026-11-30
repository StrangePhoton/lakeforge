resource "azurerm_storage_account" "lake" {
  name                            = "lakeforgedevlake"
  resource_group_name             = azurerm_resource_group.lake.name
  location                        = azurerm_resource_group.lake.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  access_tier                     = "Hot"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  shared_access_key_enabled       = false
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "lake" {
  for_each           = local.filesystems
  name               = each.key
  storage_account_id = azurerm_storage_account.lake.id
}
