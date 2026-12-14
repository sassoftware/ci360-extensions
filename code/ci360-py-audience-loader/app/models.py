from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

DataType = Literal["character", "numerical", "date", "datetime", "logical"]
IdentityType = Literal["subject_id", "customer_id", "login_id"]


class RequestModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Column(RequestModel):
    column_name: str = Field(min_length=1)
    data_type: DataType = "character"
    is_email: bool = False
    is_phone: bool = False


class Schema(RequestModel):
    columns: list[Column] = Field(min_length=1)
    identity_column: str | None = None
    identity_type: IdentityType = "subject_id"


class TenantSelection(RequestModel):
    tenant_key: str


class CreateAudience(RequestModel):
    audience_name: str = Field(min_length=1, max_length=120)
    audience_description: str = Field(default="", max_length=500)


class ReplaceAudience(RequestModel):
    confirm_replace: Literal[True]

    @field_validator("confirm_replace", mode="before")
    @classmethod
    def require_explicit_confirmation(cls, value: object) -> bool:
        if value is not True:
            raise ValueError("Explicit true confirmation is required.")
        return True


class PublicTenant(BaseModel):
    key: str
    display_name: str


class OperationResult(BaseModel):
    audience_id: str
    audience_name: str
    member_count: int
    status_ref: dict[str, str]


class DataItem(BaseModel):
    name: str
    dataType: str
    columnNumber: int | None = None


class Audience(BaseModel):
    audienceId: str
    name: str
    identityType: str
    identityColumnName: str
    audienceType: str = "upload"
    emailColumnName: str | None = None
    smsColumnName: str | None = None
    dataItems: list[DataItem]
    modifiedTimestamp: str | None = None
