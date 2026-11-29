"""号码管理服务的请求模型。"""
from typing import Literal, Optional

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


# ---------------------------------------------------------------- 号码回收 / 再发放

class DeactivateReq(BaseModel):
    """停用（回收）一个在用号码。

    - allocation_id：停用生效时账务为该号码出具的分配号（旧客户正在用的那一条）；
    - effective_at_clock：停用生效的模拟秒；必须是交换机模拟时钟上的某一秒，
      可等于当前秒（立即生效），也可指定未来的某一秒（到点由调用方触发生效）；
    - quarantine_seconds：隔离时长（正整数秒）；可发放时间 = effective_at_clock + 隔离秒数。
    """
    operation_id: str
    allocation_id: str
    effective_at_clock: int = Field(ge=0)
    quarantine_seconds: int = Field(gt=0)
    reason: Optional[str] = None


class ReissueReq(BaseModel):
    """把已过隔离期的号码再发放给同一运营商的另一个已有预付费账户。

    - allocation_id：由本服务在再发放生效时生成的新分配号（客户端预先指定，便于重送幂等）；
    - new_account_id：新客户的账务账户（必须已存在；号码绑定也由本服务完成）。
    """
    operation_id: str
    allocation_id: str
    new_account_id: str
    # 演练：在指定阶段注入「结果未知」（回复丢失/服务重启），操作保持 REISSUE_PENDING，
    # 可由 GET /operations/{id} 查询、POST /operations/{id}/settle 续办核清。
    inject_failure: Optional[Literal["ledger", "switch"]] = None


class NumberClockAdvanceReq(BaseModel):
    # 与交换机客服模拟时钟共用同一个时钟（秒，单调不减）
    to_seconds: int = Field(ge=0)


class AssignAllocationReq(BaseModel):
    """在开关停用之前，为在用号码登记当前这一期分配（旧客户的分配）。

    allocation_id 由平台模拟号池生成；account_id 为空表示这一期从未绑定账户。
    """
    allocation_id: str
    account_id: Optional[str] = None
    effective_at_clock: Optional[int] = Field(default=None, ge=0)
