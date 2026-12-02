"""Input contract for 水族展厅互动讲解站流程复看."""
from pydantic import BaseModel, ConfigDict, Field


SLUG = 'yangyang-aquarium-visitor-ecod'
TITLE = '水族展厅互动讲解站流程复看'
METHOD = 'ECOD 经验分布尾部异常检测'
TEAM = '清潮信息展厅的三人访客体验组，管理六台互动讲解站'
WORKFLOW = '展厅仅汇总匿名会话时长、按键次数和讲解片段播放数。单看停留会漏掉反复点击和未启动就离开，按异常会话逐个排队又会重复巡视同一站的同一时段。'
DOWNSTREAM = '向导览值班员发布主要异常通道和站点时段复看单，同站点同一时段合并，总量受巡场次限制。'
RESOURCE = 'aquarium-interaction-session-tallies'
SAMPLE_FILE = 'qingchao-interpretive-stations-A16.csv'
MIN_ROWS = 35


class Observation(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, allow_inf_nan=False, strict=True)
    id: str = Field(min_length=1, max_length=48, pattern=r"^[A-Za-z0-9._-]+$")
    station: str = Field(min_length=1, max_length=32, pattern=r"^[A-Za-z0-9._-]+$")
    session_window: str = Field(min_length=1, max_length=32, pattern=r"^[A-Za-z0-9._-]+$")
    dwell_s: float = Field(ge=1, le=3600)
    button_presses: int = Field(ge=0, le=120)
    segments_played: int = Field(ge=0, le=25)


class Parameters(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, strict=True)
    review_fraction: float = Field(0.12, ge=0.04, le=0.20)


def normalize(rows):
    identifiers = {row["id"] for row in rows}
    if len(identifiers) != len(rows):
        raise ValueError("Observation IDs must be unique within a batch.")
    return rows
