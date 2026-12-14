import re
from pathlib import Path

from dotenv import dotenv_values
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, SecretStr, ValidationError, field_validator

from app.models import PublicTenant


class TenantConfig(BaseModel):
    model_config = ConfigDict(frozen=True, str_strip_whitespace=True, hide_input_in_errors=True)

    key: str
    display_name: str = Field(min_length=1)
    gateway_url: HttpUrl
    tenant_id: str = Field(min_length=1)
    client_secret: SecretStr
    api_user: SecretStr
    api_secret: SecretStr

    @field_validator("gateway_url")
    @classmethod
    def validate_gateway(cls, value: HttpUrl) -> HttpUrl:
        if (
            value.scheme != "https"
            or value.username
            or value.password
            or value.query
            or value.fragment
            or value.path not in ("", "/")
        ):
            raise ValueError("Gateway must be an HTTPS origin without credentials or a path")
        return value

    @field_validator("client_secret", "api_user", "api_secret")
    @classmethod
    def validate_secret(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().strip():
            raise ValueError("Credential must not be blank")
        return value

    def public(self) -> PublicTenant:
        return PublicTenant(key=self.key, display_name=self.display_name)


def load_tenants(directory: Path) -> dict[str, TenantConfig]:
    if not directory.is_dir():
        raise ValueError(f"Tenant directory does not exist: {directory}")
    tenants: dict[str, TenantConfig] = {}
    for path in sorted(directory.glob("*.env")):
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", path.stem):
            raise ValueError(f"Invalid tenant profile filename: {path.name}")
        values = dotenv_values(path, interpolate=False)
        gateway = values.get("CI360_GATEWAY_HOST", "")
        if gateway and "://" not in gateway:
            gateway = f"https://{gateway}"
        try:
            config = TenantConfig.model_validate(
                {
                    "key": path.stem,
                    "display_name": values.get("CI360_TENANT_NAME"),
                    "gateway_url": gateway,
                    "tenant_id": values.get("CI360_TENANT_ID"),
                    "client_secret": values.get("CI360_CLIENT_SECRET"),
                    "api_user": values.get("CI360_API_USER") or None,
                    "api_secret": values.get("CI360_API_SECRET") or None,
                }
            )
        except ValidationError as error:
            fields = ", ".join(".".join(map(str, item["loc"])) for item in error.errors())
            raise ValueError(f"Invalid tenant profile {path.name}; check fields: {fields}") from None
        tenants[config.key] = config
    if not tenants:
        raise ValueError("No tenant profiles found. Create a tenant .env file before starting.")
    return tenants
