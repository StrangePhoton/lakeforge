variable "subscription_id" {
  description = "Azure subscription that owns the foundation resource group."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$", var.subscription_id))
    error_message = "subscription_id must be a UUID."
  }
}

variable "tenant_id" {
  description = "Entra tenant that owns the Key Vault."
  type        = string

  validation {
    condition     = can(regex("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$", var.tenant_id))
    error_message = "tenant_id must be a UUID."
  }
}

variable "location" {
  description = "Azure region for the foundation resource group."
  type        = string
  default     = "westeurope"

  validation {
    condition     = length(var.location) > 0 && length(var.location) <= 64
    error_message = "location must be a non-empty Azure region name."
  }
}

variable "environment" {
  description = "Deployment environment. This foundation accepts dev only."
  type        = string
  default     = "dev"

  validation {
    condition     = var.environment == "dev"
    error_message = "This foundation accepts the dev environment only."
  }
}
