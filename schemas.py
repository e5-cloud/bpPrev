"""Pydantic v2 models for Step 1 battery identity records."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ingest import COUNTRIES


BatteryCategory = Literal[
    "Electric vehicle battery",
    "Industrial battery >2 kWh",
    "Light means of transport battery",
]
LifecycleStatus = Literal[
    "Original", "Prepared for re-use", "Repurposed", "Remanufactured",
]
OrganisationRole = Literal["Manufacturer", "Importer", "Authorised representative"]
OrganisationName = Annotated[str, Field(min_length=1, max_length=100)]
BatteryModel = Annotated[str, Field(min_length=1, max_length=50, pattern=r"^[A-Za-z0-9_-]+$")]
SerialNumber = Annotated[str, Field(min_length=1, max_length=50)]
Identifier = Annotated[str, Field(min_length=1)]


def _required_text(value: str, field: str) -> str:
    if not value.strip():
        raise ValueError(f"{field} must not be blank")
    return value


def _country(value: str) -> str:
    if value not in COUNTRIES:
        raise ValueError("must be an assigned uppercase ISO 3166-1 alpha-2 code")
    return value


class PassportCreate(BaseModel):
    """Full identity payload. The scheduler remains the normal creation path."""

    model_config = ConfigDict(extra="forbid", strict=True)

    battery_category: BatteryCategory
    lifecycle_status: LifecycleStatus
    responsible_organisation: OrganisationName
    organisation_role: OrganisationRole
    manufacturing_country: str
    manufacturing_site: str = ""
    battery_model: BatteryModel
    serial_number: SerialNumber
    unique_battery_identifier: Identifier

    @field_validator("responsible_organisation", "serial_number", "unique_battery_identifier")
    @classmethod
    def required_text(cls, value: str, info) -> str:
        return _required_text(value, info.field_name)

    @field_validator("manufacturing_country")
    @classmethod
    def valid_country(cls, value: str) -> str:
        return _country(value)


class PassportUpdate(BaseModel):
    """Only supplied identity fields are updated; null is not a valid update."""

    model_config = ConfigDict(extra="forbid", strict=True)

    battery_category: BatteryCategory | None = None
    lifecycle_status: LifecycleStatus | None = None
    responsible_organisation: OrganisationName | None = None
    organisation_role: OrganisationRole | None = None
    manufacturing_country: str | None = None
    manufacturing_site: str | None = None
    battery_model: BatteryModel | None = None
    serial_number: SerialNumber | None = None
    unique_battery_identifier: Identifier | None = None

    @field_validator("responsible_organisation", "serial_number", "unique_battery_identifier")
    @classmethod
    def required_text(cls, value: str | None, info) -> str | None:
        if value is None:
            return value
        return _required_text(value, info.field_name)

    @field_validator("manufacturing_country")
    @classmethod
    def valid_country(cls, value: str | None) -> str | None:
        return None if value is None else _country(value)

    def changes(self) -> dict:
        values = self.model_dump(exclude_unset=True)
        if any(value is None for value in values.values()):
            raise ValueError("Set fields to valid values instead of null")
        return values


class PassportResponse(PassportCreate):
    id: str
    status: Literal["Draft"]
    ingested_at: datetime


class PassportPage(BaseModel):
    items: list[PassportResponse]
    total: int
    skip: int
    limit: int
