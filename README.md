# 水族展厅互动讲解站流程复看

清潮信息展厅的三人访客体验组，管理六台互动讲解站的纯后端工作流。展厅仅汇总匿名会话时长、按键次数和讲解片段播放数。单看停留会漏掉反复点击和未启动就离开，按异常会话逐个排队又会重复巡视同一站的同一时段。向导览值班员发布主要异常通道和站点时段复看单，同站点同一时段合并，总量受巡场次限制。

## 本机启动

```bash
cp .env.example .env
python3 -c 'import pathlib,secrets; p=pathlib.Path(".env"); s=p.read_text(); p.write_text(s.replace("replace-with-a-random-string-of-32-or-more-characters",secrets.token_hex(32))); p.chmod(0o600)'
docker compose up -d --build --wait
curl --fail http://127.0.0.1:18312/healthz
curl --fail http://127.0.0.1:18312/api/workflow
```

直接访问 API 使用端口 19312，通过网关使用 18312，PostgreSQL 映射至 17812。所有对外端口绑定到回环地址。`/openapi.json` 提供请求与响应结构。Redis、PostgreSQL、API、后台作业和 Nginx 网关各自带健康检查。

首次启动会按 `SEED_DEMO=true` 准备 `qingchao-interpretive-stations-A16.csv` 的合成观测及三种角色。可在容器里执行 `docker compose exec -T backend python -m scripts.seed_demo` 重跑装载。密码 `Local-aquarium-2026!` 仅供本地演示。非演示部署应设置独立的 `JWT_SECRET` 和 `POSTGRES_PASSWORD`，禁用 `SEED_DEMO`，并按部署环境配置 TLS。手工清理使用 `docker compose down`。只有明确要清除本地数据时才加 `-v`。

| 用户 | 角色权限 |
|---|---|
| analyst | 导入观测、提交计算、浏览并下载已发布产物 |
| reviewer | 审核门槛、记录最终结论、读取审计、下载已发布产物 |
| reader | 查看观测、运行摘要和已发布产物 |

## 按班次交接

1. 分析员在 08:30 从 `POST /api/auth/login` 获得令牌。
2. 值班员通过 `GET /api/aquarium-interaction-session-tallies` 定位 `qingchao-interpretive-stations-A16.csv`。自有批次通过 `POST /api/aquarium-interaction-session-tallies` 以名称和 JSON 行导入。
3. 通过 `POST /api/runs` 提交 `dataset_id` 及可选 `parameters`。重复请求复用 `Idempotency-Key`。
4. 运行从 `queued` 进入 `running`，最终保存 `succeeded` 或 `failed`。使用 `GET /api/runs/{id}` 获取结果。该结果的 `handoff.review_ids` 列出待复核项。
5. 审核员检查 ECOD 经验分布尾部异常检测 指标 `holdout_rank_stability`。门槛为 ≥ 0.72，低质量输出只能拒绝。
6. 审核员向 `PUT /api/runs/{id}/review` 写入 `approve` 或 `reject` 及说明。
7. 下游从 `GET /api/runs/{id}/release` 取带输入 SHA-256 的发布清单，并从同前缀的 `release.csv` 获取观测级或特征级交付。

登录请求样例

```bash
curl --fail http://127.0.0.1:18312/api/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"analyst","password":"Local-aquarium-2026!"}'
```

后续请求需提供 `Authorization: Bearer <access_token>`。读接口使用 `limit`、`offset` 分页。数据名称在同一工程内唯一，重复上传相同内容返回同一批次 ID。

## 容量约束交接

审批通过后，`GET /api/runs/{id}/release/visitor-station-replays?capacity=5` 生成本班次计划。
容量接受 0–500 的整数。容量为 0 时交接项为空，同时保留本批的需求摘要。下游可用返回的输入 SHA-256 定位源批次。

清潮展厅只上传匿名会话的停留秒数、交互按键次数、播放片段数及站点时段。样本名 `qingchao-interpretive-stations-A16.csv`，含六台机器以及开馆、上午后段、下午前后段和闭馆五类时段。值班员审核后用这些数据分配实际演练，不以此识别个人。

ECOD 的每列贡献来自经验左右尾概率的负对数及偏度方向修正。系统用加一平滑并以固定拟合样本计算尾概率，让一条待复看记录的分数不受其他留出行影响。固定种子抽出五分之一留出行，将拟合集再分两半并各算留出分数。放行指标是两组留出分数的 Spearman 秩相关，反映排序稳定性，人工复看阈值来自完整拟合集分数分位数。低变异批次需要补采后再跑。

`capacity` 计一次针对某站某时段的实地复演。每组异常会话先合并，优先检查重复出现多次的站点时段；每组按最常见的主异常通道决定第一项检查。可以核对容量 0 和 5、公用时段无重复任务，以及改为常量观测后作业失败。

## 边收会话边派复看（整班流式调度）

审批通过的尾部判分同时用于班次进行中的流式派单：`backend/src/domain/streaming.py` 是不依赖数据库的确定性状态机，服务层 `src/services/streaming.py` 以“班次行锁 + JSON 快照 + 只追加事件”把并发命令线性化，迁移 `backend/migrations/002_streaming.sql` 建立 `stream_shifts`、`stream_events`、`stream_orders`。

**误派上限是整班共用的一个 `alpha_shift`（默认 0.05）**，覆盖六台站、每站多个修复段、以及每段反复查看的全部机会。越线阈值用**独立正常样本** `calibration_rows` 校准（与固定拟合样本 `reference_rows` 分开；打分仍调用获批的 `algorithm.contributions`，参考样本固定，单条分数不受其他流入行影响）。默认 `lane_spend` 调度把上限先分到 `站数 × max_segments_per_station` 条车道，车道内第 j 看分配 `alpha_j = (alpha_shift / 车道数) / (j(j+1))`，望远镜权重求和为 1，由并集界控制“整班误派任一正常站”的概率；`grid_bonferroni` 提供 `站 × 段 × max_looks_per_segment` 的固定网格 Bonferroni。校准方法可选 `quantile`（与获批管线同约定）或 `conformal`（有限样本顺序统计）。

**派单与名额**：越线产生信号；同站同段的后续越线合并进同一单（主检查通道按既有 `decision/handoff.CHECKS` 投票）。`patrol_capacity`（巡场名额，0–500）内立即派单并发出派单回执；名额满时信号进优先队列（合并会话数多者、最高分者优先），撤单释放名额后自动补派。订单状态为 `dispatched`（待到场）→ `arrived`（已到场，名额锁定）→ `repaired`（修复回执确认）或 `withdrawn`（补算翻案撤下）。

**时间与并发规则**：

- 修复回执必须带实际修复时刻 `repaired_at`；确认后新段从该时刻开始监测（不是回执到达时刻），回执晚到时把旧段中 `occurred_at >= repaired_at` 的记录迁入新段并补评估。
- 晚到会话通过 `POST .../backfills` 提交（必须带 `occurred_at`），`POST .../backfills/{id}/confirm` 确认后按 `(occurred_at, id)` 重放各段、用事件时间位置重算越线判定。
- 补录确认与到场并发由服务层行锁串行化：**补录先确认且原触发在事件时间轴上不能复现越线**时，仍为 `dispatched` 的待到场单撤下、派单回执标记 `revoked`（收回执）并释放名额，之后到场返回 `409 order_withdrawn`；**已 `arrived` 的单只记录复核结论，不撤单、照占名额**。
- 每张单保存不可变 `basis`（策略、α 调度、校准指纹与阈值信息、固定参考指纹、触发记录、合并证据、名额位置、SHA-256 摘要），`GET /api/streaming/orders/{id}/basis` 可回读原派单依据与完整事件轨迹。

接口（读接口任意已登录角色；开班次/导入会话/补录为 analyst；到场与修复回执为 reviewer）：

| 方法与路径 | 说明 |
|---|---|
| `POST /api/streaming/shifts` | 开班次，提交策略与 `reference_rows`/`calibration_rows` |
| `GET /api/streaming/shifts` / `GET /api/streaming/shifts/{id}` | 班次列表 / 快照（段、单、队列、名额、预算） |
| `GET /api/streaming/shifts/{id}/events` | 只追加事件日志 |
| `POST /api/streaming/shifts/{id}/sessions` | 实时导入会话（支持 `Idempotency-Key`），即时评分与派单 |
| `POST /api/streaming/shifts/{id}/backfills` | 提交晚到记录（按发生时间） |
| `POST /api/streaming/shifts/{id}/backfills/{batch_id}/confirm` | 确认补录、事件时间补算、撤单/收回执/补派 |
| `POST /api/streaming/orders/{id}/arrival`（或嵌套在班次路径下） | 巡场到场 |
| `POST /api/streaming/orders/{id}/repair-receipt` | 修复回执（`repaired_at` 为实际修复时刻） |
| `GET /api/streaming/orders/{id}/basis` | 回读原派单依据与事件轨迹 |

纯领域与 HTTP 接线测试在 `backend/tests/`（`pytest` 即可，18 个用例覆盖全部交接条款与固定种子正常班次零误派）；另有 `test_streaming_db.py`，设置 `STREAMING_DB_URL=postgresql://...` 后运行真实 PostgreSQL 集成测试，否则自动跳过。

## 观测与算法

每行均需提供批次内唯一的 `id`。范围、参数默认值和错误由 `/api/workflow` 与 API 共同约束。

| 字段 | 输入范围 |
|---|---|
| `station` | 类别字符串 |
| `session_window` | 类别字符串 |
| `dwell_s` | 1–3600 |
| `button_presses` | 0–120 |
| `segments_played` | 0–25 |

调优字段为 `review_fraction`。可查阅 `backend/src/domain/algorithm.py` 中的拟合、指标和导出字段。`fixture.py` 固定模拟数据随机种子，作业保存输入哈希及算法参数。演示数据用于验证代码和交接流程，门槛为该模拟团队的验收设置。

## 源码

- `backend/src/domain/` 定义观测、算法、复核门槛和样本。`domain/streaming.py` 是流式班次派单引擎（共享 α 预算、校准、段/名额/订单状态机、补算与依据快照），`domain/dispatch.py`、`domain/monitor.py` 为兼容导出门面。
- `backend/src/routes/`、`schemas/`、`services/`、`models/` 分别处理 HTTP、数据结构、业务和查询；`routes/streaming.py`、`schemas/streaming.py`、`services/streaming.py`、`models/streaming.py` 与 `migrations/002_streaming.sql` 构成流式调度持久化与接口。
- `backend/tests/` 为确定性规格测试与可选 PostgreSQL 集成测试；在 `backend/` 下执行 `pytest` 运行。
- `backend/src/worker.py` 执行后台任务。PostgreSQL 保存队列和领取租约，Redis 加速唤醒并执行请求配额。
- `backend/migrations/` 保存数据库约束。角色、作业状态及审核枚举同时见 `backend/src/enums.py`。

本地开发使用 Python 3.11.2，容器构建时验证补丁版本。安装 `backend/requirements.txt` 并设置 `DATABASE_URL`、`REDIS_URL`、`JWT_SECRET` 后，在 `backend/` 执行 `uvicorn src.app:app` 及 `python -m src.worker`。也可以直接通过 Compose 验证完整工作流。

License: MIT
