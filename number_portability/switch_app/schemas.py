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
    # 演练：模拟「账务授权回复丢失」——交换机已经把通话接通，但故意不落本地镜像
    drop_billing_reply: bool = False
    # 演练：模拟「授权回复在途丢失」——账务已记录授权，但交换机没拿到回复，
    #       呼叫保持 PENDING，之后可安全重试（账务按 call_id 幂等）
    simulate_lost_authorize_reply: bool = False

class AdvanceReq(BaseModel):
    # 推进到累计 X 秒（模拟时间流逝的确定性接口）；只能推进已接通呼叫
    to_seconds: int = Field(ge=0)
    # 演练：模拟用量通知在途中丢失——交换机照常推进时间，但不把用量送到账务
    simulate_lost_usage: bool = False
    # 演练：模拟用量通知的回复丢失——账务已处理，但交换机拿不到回包
    drop_usage_reply: bool = False


class HangupReq(BaseModel):
    # 模拟「挂机回复丢失」：交换机已完成挂机，但回包被丢弃
    drop_reply: bool = False
    # 模拟「挂机通知未能送达账务」：交换机本地挂机，账务仍以为通话进行中
    simulate_lost_hangup: bool = False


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


# ---------------------------------------------------------------- 客服排队

class QueueRegisterReq(BaseModel):
    endpoint: str
    invite_ttl_seconds: int = Field(gt=0)  # 邀请有效秒数（正整数）


class AgentOnlineReq(BaseModel):
    agent_id: str
    # 上线时一并加入的队列（接入点）；也可上线后用 /agents/{id}/queues 再加入
    queues: list[str] = []


class AgentJoinQueueReq(BaseModel):
    endpoint: str


class DispatchReq(BaseModel):
    # 默认只分派一轮（至多发出一个邀请）；给演练保留一次触发多轮的开关
    max_invitations: int = Field(default=1, ge=1)


class InvitationAcceptReq(BaseModel):
    # 演练：坐席接受后，交换机已把席位占住，但「接通结果暂未知」
    # （账务不可达/接通回复丢失）。席位仍不得借给另一通来电。
    drop_billing_reply: bool = False
    simulate_lost_authorize_reply: bool = False


class InvitationRejectReq(BaseModel):
    reason: Optional[str] = None


class ClockAdvanceReq(BaseModel):
    to_seconds: int = Field(ge=0)  # 只能把模拟时钟推进到不小于当前的秒数
