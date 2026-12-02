"""FastAPI 请求/响应模型。

上报字段对应演练要求：采样时刻 sampled_at、对端端口 peer_port、
接线批次 batch、就绪状态 ready，外加本端设备 device 与端口 port 身份。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .lag import ReportInput


class PortRefIn(BaseModel):
    """结构化端口引用：设备编号 + 端口名。"""

    model_config = ConfigDict(str_strip_whitespace=True)

    device: str = Field(min_length=1, max_length=64, description="对端交换机编号，如 SW-B")
    port: str = Field(min_length=1, max_length=64, description="对端端口名，如 Eth1/1")


class PortReportIn(BaseModel):
    """逐端口采样报告。

    ``peer_port`` 同时接受两种写法：
    - 对象：``{"device": "SW-B", "port": "Eth1"}``
    - 字符串：``"SW-B:Eth1"``（以第一个冒号分隔）
    """

    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore")

    device: str = Field(min_length=1, max_length=64, description="本端交换机编号，如 SW-A")
    port: str = Field(min_length=1, max_length=64, description="本端端口名，如 Eth1")
    sampled_at: datetime = Field(description="采样时刻（ISO 8601；无时区按 UTC 处理）")
    peer_port: Union[PortRefIn, str] = Field(description="对端端口，对象或 'DEVICE:PORT' 字符串")
    batch: str = Field(min_length=1, max_length=128, description="接线批次号，如 BATCH-20261202-A")
    ready: bool = Field(description="该端口采样时是否就绪")

    @field_validator("sampled_at")
    @classmethod
    def _normalize_sampled_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @field_validator("peer_port", mode="before")
    @classmethod
    def _coerce_peer_port(cls, value: Any) -> Any:
        if isinstance(value, str):
            text = value.strip()
            if ":" not in text:
                raise ValueError("peer_port 字符串形式必须为 'DEVICE:PORT'，例如 'SW-B:Eth1'")
            device, port = text.split(":", 1)
            return {"device": device.strip(), "port": port.strip()}
        return value

    def to_input(self) -> ReportInput:
        peer = self.peer_port
        if isinstance(peer, PortRefIn):
            peer_device, peer_port = peer.device, peer.port
        elif isinstance(peer, str):  # 理论上已被校验器转换，兜底
            ref = PortRefIn.model_validate(
                {"device": peer.split(":", 1)[0], "port": peer.split(":", 1)[1]}
            )
            peer_device, peer_port = ref.device, ref.port
        else:  # pragma: no cover - 联合类型校验失败时不会到达
            raise ValueError("peer_port 格式无效")
        return ReportInput(
            device=self.device,
            port=self.port,
            sampled_at=self.sampled_at,
            peer_device=peer_device,
            peer_port=peer_port,
            batch=self.batch,
            ready=self.ready,
        )


class BatchReportIn(BaseModel):
    """批量上报（按数组顺序逐条裁决；乱序由采样时刻决定）。"""

    reports: list[PortReportIn] = Field(min_length=1, max_length=256)


class ThresholdIn(BaseModel):
    """活动链路数量门槛配置。"""

    min_active_links: int = Field(
        ge=0,
        le=64,
        description="允许发帧所需的最少活动链路数；活动数低于它时拒绝发帧",
    )


class SendFrameIn(BaseModel):
    """发帧模拟的可选参数；流标识通过路径参数 flow_id 传递。"""

    frame_id: Optional[str] = Field(default=None, max_length=128, description="可选帧标识；缺省自动生成")
    note: Optional[str] = Field(default=None, max_length=512, description="可选备注")
