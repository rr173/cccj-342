"""账务服务请求模型。只通过 HTTP 调用，不与任何其他服务共享数据库。"""
from typing import Literal, Optional

from pydantic import BaseModel, Field


class AccountOpenReq(BaseModel):
    account_id: Optional[str] = None


class BindReq(BaseModel):
    account_id: str
    number: str


class RechargeReq(BaseModel):
    account_id: str
    recharge_id: str
    amount: int = Field(ge=0)  # 金额为非负整数


class PriceReq(BaseModel):
    carrier: str
    price_per_block: int = Field(gt=0)  # 每 60 秒单价，正整数


class AuthorizeReq(BaseModel):
    call_id: str
    number: str
    carrier: str  # 呼叫选择时固定的运营商（授权只认这个）
    switch_endpoint: Optional[str] = None
    generation: Optional[int] = None
    # 可选：本次希望覆盖到的累计秒数（用于下一段预付）；默认只要第一段
    target_seconds: Optional[int] = Field(default=None, ge=0)
    # 交换机选择呼叫时固化的分配：有则照此办理；没有则按号码当前生效的分配解析
    allocation_id: Optional[str] = None
    # 演练：让账务在解析分配时「暂时读不到」交换机时钟/分配镜像，模拟核清前的未知
    simulate_clock_unavailable: bool = False


class ConnectReq(BaseModel):
    call_id: str


class UsageReq(BaseModel):
    call_id: str
    switch_seconds: int = Field(ge=0)  # 交换机已发生的累计秒数
    report_id: Optional[str] = None  # 交换机通知唯一标识（审计与去重）


class HangupReq(BaseModel):
    call_id: str
    switch_seconds: Optional[int] = Field(default=None, ge=0)  # 未知时可缺省
    report_id: Optional[str] = None


class ReconcileReq(BaseModel):
    # 交换机权威状态：CONNECTED / HUNG_UP / FAILED（大小写不敏感）
    switch_status: Optional[str] = None
    switch_seconds: Optional[int] = Field(default=None, ge=0)


# ---------------------------------------------------------------- 号码分配（回收 / 再发放共用）

class AllocationOpenReq(BaseModel):
    """开启/接管一条号码分配。

    - allocation_id 由发起方生成（模拟号池系统分配），重送同一分配号必须参数一致；
    - account_id 为空 = 该期分配没有账户（旧分配从未绑定账户）；
    - effective_at_clock 之后，本分配不再参与该号码的“当前绑定”判定。
    """
    number: str
    allocation_id: str
    account_id: Optional[str] = None
    effective_at_clock: int = Field(ge=0)
    operation_id: Optional[str] = None
    label: Optional[str] = None


class AllocationEffectiveReq(BaseModel):
    effective_at_clock: int = Field(ge=0)
    operation_id: Optional[str] = None
