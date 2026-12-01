"""Request / response schemas for the scheduling API."""

from __future__ import annotations

from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from .config import settings

JobState = Literal["queued", "starting", "running", "succeeded", "cancelled", "failed"]
JobKind = Literal["benchmark", "smt_comparison"]
TERMINAL_STATES = ("succeeded", "cancelled", "failed")


class JobCreate(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    duration_seconds: float = Field(
        ...,
        gt=0,
        le=settings.max_duration_seconds,
        examples=[2.0],
        validation_alias=AliasChoices(
            "duration_seconds", "duration", "seconds", "run_seconds"
        ),
        description=(
            "内置 CPU 基准的运行秒数（按墙钟时间计，每个被绑逻辑 CPU 各跑这么久）。"
            f"允许范围 {settings.min_duration_seconds}..{settings.max_duration_seconds} 秒。"
            "兼容别名：duration / seconds / run_seconds。"
        ),
    )
    physical_cores: int = Field(
        ...,
        ge=settings.min_physical_cores,
        le=settings.max_physical_cores,
        examples=[2],
        validation_alias=AliasChoices(
            "physical_cores", "cores", "core_count", "num_cores"
        ),
        description=(
            "需要独占的物理核数；调度器只会在同一个 NUMA 节点上分配完整物理核"
            "（该核的全部在线逻辑 CPU 都必须在服务进程亲和掩码内）。"
            "兼容别名：cores / core_count / num_cores。"
        ),
    )
    name: str | None = Field(
        default=None,
        max_length=128,
        examples=["smoke-test"],
        validation_alias=AliasChoices("name", "label"),
        description="可选的作业备注名（兼容别名 label）。",
    )


class SmtComparisonCreate(BaseModel):
    """Submit an SMT sibling-thread interference comparison job.

    Both phases (solo on one logical CPU, then both sibling threads in
    parallel) run for the same wall-clock duration.
    """

    model_config = ConfigDict(populate_by_name=True)

    duration_seconds: float = Field(
        ...,
        gt=0,
        le=settings.max_duration_seconds,
        examples=[3.0],
        validation_alias=AliasChoices(
            "duration_seconds", "duration", "seconds", "run_seconds"
        ),
        description=(
            "每一段跑分的墙钟秒数：首段（单条逻辑 CPU 单跑）与第二段"
            "（两条兄弟逻辑 CPU 并行）都跑此时长。"
            f"允许范围 {settings.min_duration_seconds}..{settings.max_duration_seconds} 秒。"
            "兼容别名：duration / seconds / run_seconds。"
        ),
    )
    name: str | None = Field(
        default=None,
        max_length=128,
        examples=["smt-check"],
        validation_alias=AliasChoices("name", "label"),
        description="可选的作业备注名（兼容别名 label）。",
    )


class AllocatedCore(BaseModel):
    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: list[int]


class JobEvent(BaseModel):
    ts: float
    event: str
    detail: dict = Field(default_factory=dict)


class SmtCpuStat(BaseModel):
    logical_cpu: int = Field(description="该段所跑的逻辑 CPU 编号")
    ops_per_second: float = Field(description="该逻辑 CPU 在该段内的每秒运算次数")
    operations: int = Field(description="该逻辑 CPU 在该段内完成的总运算次数")
    elapsed_seconds: float = Field(description="该逻辑 CPU 该段的实际墙钟秒数")


class SmtPhaseResult(BaseModel):
    phase: Literal["solo", "parallel"]
    bound_cpus: list[int] = Field(description="该段基准子进程绑定的逻辑 CPU 列表")
    duration_seconds: float = Field(description="该段请求的墙钟秒数")
    wall_elapsed_seconds: float = Field(description="该段聚合墙钟秒数")
    cpu_stats: list[SmtCpuStat]


class SmtComparisonResult(BaseModel):
    core: AllocatedCore = Field(description="本次对照独占的物理整核")
    primary_logical_cpu: int = Field(
        description="被比较的第一条硬件线程（两段都在它上面统计吞吐）"
    )
    sibling_logical_cpu: int = Field(
        description="同核的第二条硬件线程（仅第二段并行跑分）"
    )
    solo: SmtPhaseResult
    parallel: SmtPhaseResult
    solo_ops_per_second: float = Field(description="首段单跑时被比较线程的 ops/s")
    parallel_ops_per_second: float = Field(
        description="第二段双线程并行时被比较线程的 ops/s"
    )
    change_percent: float = Field(
        description="相对单跑的吞吐变化百分比：(并行-单跑)/单跑×100，负值表示下降"
    )
    published: bool = Field(
        description="是否已发布对照成绩；任一段失败或取消时为 false 且不给出成绩"
    )


class JobOut(BaseModel):
    id: str = Field(description="作业 ID，用于查询 / 取消")
    kind: JobKind = Field(
        default="benchmark",
        description="作业类型：benchmark=普通整核基准；smt_comparison=SMT 对照作业",
    )
    name: str | None = None
    duration_seconds: float
    physical_cores: int = Field(
        default=0,
        description="申请的物理核数；SMT 对照作业固定为 1（一颗双线程整核）",
    )
    state: JobState
    cancel_requested: bool = False
    numa_node: int | None = Field(default=None, description="实际分配所在的 NUMA 节点")
    allocated_cores: list[AllocatedCore] = Field(default_factory=list)
    bound_cpus: list[int] = Field(
        default_factory=list,
        description="基准子进程实际绑定的逻辑 CPU 列表（所分配整核的全部兄弟线程）",
    )
    pid: int | None = Field(default=None, description="最近一段基准子进程 PID")
    ops_per_second: float | None = Field(
        default=None,
        description="普通作业：聚合每秒完成运算次数；SMT 对照作业此字段保持为空，"
        "成绩见 smt_comparison",
    )
    total_operations: int | None = None
    elapsed_seconds: float | None = None
    smt_comparison: SmtComparisonResult | None = Field(
        default=None,
        description="SMT 对照作业的两段成绩与变化百分比；未成功发布时为 null",
    )
    failure_reason: str | None = Field(default=None, description="失败 / 拒绝派工原因")
    created_at: str
    started_at: str | None = None
    finished_at: str | None = None
    events: list[JobEvent] = Field(default_factory=list)


class CancelResponse(BaseModel):
    cancel_accepted: bool
    message: str
    job: JobOut


class TopologyCore(BaseModel):
    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: list[int]


class TopologyNode(BaseModel):
    numa_node: int
    physical_cores: int
    eligible_whole_cores: int
    free_whole_cores: int
    smt2_eligible_whole_cores: int = Field(
        default=0,
        description="可分配且含两条在线逻辑 CPU 的整核数（SMT 对照作业可用）",
    )
    smt2_free_whole_cores: int = Field(
        default=0, description="当前空闲的双线程可分配整核数"
    )
    cores: list[TopologyCore]


class IneligibleCore(BaseModel):
    numa_node: int
    package_id: int
    core_id: int
    logical_cpus: list[int]
    reason: str


class TopologyOut(BaseModel):
    online_cpus: list[int]
    service_affinity_cpus: list[int]
    eligible_whole_core_total: int
    smt2_eligible_whole_core_total: int = Field(
        default=0,
        description="全机可分配双线程整核总数；为 0 时 SMT 对照作业会被拒绝并说明原因",
    )
    nodes: list[TopologyNode]
    ineligible_cores: list[IneligibleCore]


class HealthOut(BaseModel):
    status: str
    service: str
    version: str
    time: str
    active_jobs: int
    queued_jobs: int
    eligible_whole_cores: int
