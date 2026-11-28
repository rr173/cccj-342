"""交换机模拟器的请求模型。交换机服务自包含，不依赖号码管理服务的代码。"""
from typing import Literal, Optional

from pydantic import BaseModel, Field


class InitialRoute(BaseModel):
    number: str
    carrier: str
    endpoint: str  # 接入点标识，仅作路由标签，不会真的对外拨号


class InitialRoutesReq(BaseModel):
    routes: list[InitialRoute]


class SelectionReq(BaseModel):
    number: str


class ConfirmReq(BaseModel):
    accept: bool
    reason: Optional[str] = None


class SwitchCreateReq(BaseModel):
    port_id: str
    carrier_from: str
    carrier_to: str
    endpoint: str
    numbers: list[str] = Field(min_length=1)


class ExecuteReq(BaseModel):
    outcome: Literal["succeed", "fail"]
    reason: Optional[str] = None
    notify_url: Optional[str] = None  # 演练用：执行完真实回调号码管理服务
