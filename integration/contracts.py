"""Versioned integration contracts. Producers and consumers share this Python package."""
import json
from datetime import datetime
from typing import Literal
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from app.domain import NewOrder


class UpstreamOrder(BaseModel):
    model_config=ConfigDict(extra='forbid')
    external_order_id: str = Field(min_length=1,max_length=120,pattern=r'^[A-Za-z0-9_.-]+$')
    order: NewOrder


class OrderCreated(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal[1] = 1
    event_type: Literal["retail.order.created"] = "retail.order.created"
    event_id: UUID
    correlation_id: UUID
    occurred_at: datetime
    source: str = Field(min_length=1,max_length=80)
    external_order_id: str = Field(min_length=1,max_length=120)
    order: NewOrder

    @field_validator("occurred_at")
    @classmethod
    def aware(cls,value):
        if value.tzinfo is None:
            raise ValueError("occurred_at must include timezone")
        return value


class SnapshotLine(BaseModel):
    model_config=ConfigDict(extra='forbid')
    product_id: str = Field(min_length=1,max_length=64)
    sku: str = Field(min_length=1,max_length=80)
    name: str = Field(min_length=1,max_length=200)
    quantity: int = Field(gt=0,le=30000)
    unit_price_minor: int = Field(ge=0)


class OrderSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal[1] = 1
    event_type: Literal["retail.order.snapshot"] = "retail.order.snapshot"
    event_id: UUID
    correlation_id: UUID
    occurred_at: datetime
    order_id: str
    order_no: str
    external_order_id: str | None = None
    status: Literal["CONFIRMED","PICKING","SHIPPED","DELIVERED","CANCELLED"]
    version: int = Field(ge=1)
    customer: str
    warehouse_id: str
    total_minor: int = Field(ge=0)
    items: list[SnapshotLine] = Field(min_length=1,max_length=30)

    @model_validator(mode='after')
    def validate_snapshot(self):
        if self.occurred_at.tzinfo is None:
            raise ValueError('occurred_at must include timezone')
        if self.total_minor != sum(i.quantity*i.unit_price_minor for i in self.items):
            raise ValueError('Order total does not match line items')
        return self


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",",":"), ensure_ascii=False)
