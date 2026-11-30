locals {
  filesystems = toset([
    "landing",
    "bronze",
    "silver",
    "gold",
    "quality",
    "products",
  ])
  tags = {
    project        = "lakeforge"
    environment    = var.environment
    managed_by     = "terraform"
    classification = "synthetic"
  }
}

provider "azurerm" {
  subscription_id                 = var.subscription_id
  storage_use_azuread             = true
  resource_provider_registrations = "none"
  resource_providers_to_register = [
    "Microsoft.Storage",
    "Microsoft.Databricks",
    "Microsoft.KeyVault",
  ]

  features {}
}

resource "azurerm_resource_group" "lake" {
  name     = "lakeforge-${var.environment}-rg"
  location = var.location
  tags     = local.tags
}
