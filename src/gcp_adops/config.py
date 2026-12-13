"""Environment configuration shared by the HTTP, CLI, and MCP entry points."""

from typing import Literal

from pydantic import Field, HttpUrl, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(hide_input_in_errors=True)

    backend: Literal["local", "gcp"] = "local"
    sqlite_path: str = "./adops.sqlite3"
    gcp_project: str = Field(default="", pattern=r"^(?:[a-z][a-z0-9-]{4,28}[a-z0-9])?$")
    bq_dataset: str = Field(default="adops", pattern=r"^[A-Za-z_][A-Za-z0-9_]{0,1023}$")
    bq_location: str = "US"
    max_query_bytes: int = Field(default=100_000_000, gt=0)
    cpa_multiplier: float = Field(default=2.0, gt=1, allow_inf_nan=False)
    roas_floor: float = Field(default=1.0, gt=0, allow_inf_nan=False)
    min_dropoff_clicks: int = Field(default=1, ge=1)
    crm_webhook_url: SecretStr | None = None
    slack_webhook_url: SecretStr | None = None
    webhook_secret: SecretStr | None = None
    webhook_apply: bool = False

    @model_validator(mode="after")
    def validate_configuration(self) -> "Settings":
        if self.backend == "gcp" and not self.gcp_project:
            raise ValueError("GCP_PROJECT is required for GCP mode")
        for url in (self.crm_webhook_url, self.slack_webhook_url):
            if url is not None:
                parsed = HttpUrl(url.get_secret_value())
                auth_or_fragment = parsed.username or parsed.password or parsed.fragment
                if parsed.scheme != "https" or auth_or_fragment:
                    raise ValueError("webhook URLs must use HTTPS without credentials or fragments")
        if self.webhook_apply:
            self.require_webhooks()
        return self

    def destinations(self) -> dict[str, str]:
        return {
            name: url.get_secret_value()
            for name, url in [("crm", self.crm_webhook_url), ("slack", self.slack_webhook_url)]
            if url is not None
        }

    def require_webhooks(self) -> None:
        if not self.destinations() or not (
            self.webhook_secret and self.webhook_secret.get_secret_value()
        ):
            raise ValueError("delivery requires WEBHOOK_SECRET and at least one webhook URL")
