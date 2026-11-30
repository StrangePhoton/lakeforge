import re
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_AZURE = _ROOT / "infra" / "azure"
_FORBIDDEN = (
    "azurerm_eventhub",
    "azurerm_fabric_capacity",
    "azurerm_key_vault_secret",
    "azurerm_log_analytics",
    "azurerm_virtual_network",
    "azurerm_kubernetes",
    "azurerm_databricks_cluster",
)
_RESOURCES = {
    'resource "azurerm_resource_group" "lake" {',
    'resource "azurerm_storage_account" "lake" {',
    'resource "azurerm_storage_data_lake_gen2_filesystem" "lake" {',
    'resource "azurerm_databricks_workspace" "lake" {',
    'resource "azurerm_databricks_access_connector" "lake" {',
    'resource "azurerm_role_assignment" "lake" {',
    'resource "azurerm_key_vault" "lake" {',
    'resource "azurerm_role_assignment" "vault" {',
}


def _configuration() -> str:
    return "\n".join(path.read_text(encoding="utf-8") for path in sorted(_AZURE.glob("*.tf")))


def test_foundation_declares_the_lake_resources() -> None:
    versions = (_AZURE / "versions.tf").read_text(encoding="utf-8")
    variables = (_AZURE / "variables.tf").read_text(encoding="utf-8")
    configuration = _configuration()
    resources = [
        line.strip() for line in configuration.splitlines() if line.strip().startswith("resource ")
    ]
    subscription = variables.split('variable "subscription_id"', 1)[1].split("\nvariable ", 1)[0]
    tenant = variables.split('variable "tenant_id"', 1)[1].split("\nvariable ", 1)[0]

    assert set(resources) == _RESOURCES
    assert 'required_version = "1.17.2"' in versions
    assert 'version = "= 5.15.0"' in versions
    assert 'resource_provider_registrations = "none"' in configuration
    assert '"Microsoft.Storage"' in configuration
    assert '"Microsoft.Databricks"' in configuration
    assert '"Microsoft.KeyVault"' in configuration
    assert re.search(r"shared_access_key_enabled\s+=\s+false", configuration)
    assert re.search(r'sku\s+=\s+"premium"', configuration)
    assert re.search(r'sku\s+=\s+"standard"', configuration) is None
    assert "default" not in subscription
    assert "default" not in tenant
    for name in _FORBIDDEN:
        assert name not in configuration


def test_foundation_test_applies_the_mock_provider() -> None:
    test = (_AZURE / "tests" / "foundation.tftest.hcl").read_text(encoding="utf-8")

    assert 'mock_provider "azurerm"' in test
    assert "command = apply" in test
    assert "lakeforge-dev-rg" in test
    assert "var.environment" in test


def test_ci_validates_terraform_without_a_live_apply() -> None:
    workflow = (_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    terraform_job = workflow.split("\n  terraform:", 1)[1]

    assert "terraform_version: 1.17.2" in terraform_job
    assert "terraform fmt -check" in terraform_job
    assert "terraform init -backend=false" in terraform_job
    assert "terraform validate" in terraform_job
    assert "terraform test" in terraform_job
    assert "terraform apply" not in terraform_job
    assert "terraform plan" not in terraform_job
    assert "terraform destroy" not in terraform_job
