"""号码管理服务的请求模型。"""
from typing import Optional

from pydantic import BaseModel, Field


class NumberSeed(BaseModel):
    number: str
    owner: str
    endpoint: str  # 该运营商为此号码准备的接入点标签


class SeedReq(BaseModel):
    numbers: list[NumberSeed] = Field(min_length=1)


class EndpointPrepareReq(BaseModel):
    numbers: list[str] = Field(min_length=1)
    carrier: str  # 新运营商
    endpoint: str  # 新接入点标签


class PortRequestReq(BaseModel):
    numbers: list[str] = Field(min_length=1)
    carrier_from: str
    carrier_to: str
    endpoint: str  # carrier_to 已提前准备好的接入点


class CancelReq(BaseModel):
    reason: Optional[str] = None


class CallSelectReq(BaseModel):
    number: str


class ReconcileReq(BaseModel):
    # 可选：演练时强制以交换机事实重核（默认就是拉取交换机）
    force: bool = False
