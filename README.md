# OCS Scheduler · AAOS 单台望远镜调度算法

**AAOS 负责执行观测，OCS Scheduler 负责选择下一个目标。** 当望远镜拍完一组图像，AAOS 观测线程会再次向台站申请任务。本仓库提供一个独立的 Python 服务，接在 AAOS 站级调度服务的外部算法接口上。每次询问只返回一项可执行的观测任务，或给出等待原因和下次询问时间。

[独立运行算法](#独立运行算法) · [启动调度服务](#启动调度服务) · [AAOS 报文与接入说明](AAOS.md) · [算法接口与月度回放](ALGORITHM.md)

## 在 AAOS 中的位置

| 参与方 | 负责什么 |
| --- | --- |
| 上游观测管理与告警平台 | 审批科学需求、归并重复告警，向调度服务提交普通需求或临时后随目标（ToO）。 |
| 本仓库的调度服务 | 维护采样队列，结合现场状态和天文约束选源，返回坐标、仪器设置、单帧曝光时长和本次帧数。根据终态回报计算还差多少帧。 |
| AAOS 站级调度服务 | 接收观测线程的领任务请求，调用外部算法，生成执行号并将任务交给观测线程。 |
| AAOS 观测线程与设备服务 | 控制转台、圆顶和相机，保存图像，处理安全联锁和设备停止。现场始终有权拒绝或中止观测。 |

以 AAOS `93c4bd3` 为例，观测线程在 `drivers/thread.c` 的 `__ObservationThread_cycle()` 中调用 `scheduler_get_task_by_telescope_id()`，经 RPC 到达站级服务。在 `unix_stream` 模式下，`drivers/scheduler.c` 中的 `__Scheduler_ipc_write_and_read()` 连接本服务的 Unix 域套接字。Python 端由 [handle()](src/ocs_scheduler/aaos/protocol.py) 解析请求，依次调用 [get_next_task()](src/ocs_scheduler/scheduler.py) 和 [select_next()](src/ocs_scheduler/algorithm/selector.py)，最后由 [encode()](src/ocs_scheduler/aaos/siu.py) 组装调度信息单元（SIU）或等待答复。

**接入进度**　AAOS 已有领任务和内部状态上报路径。本仓库实现了调度侧接口。要连续观测，台站还需提供适配端，发送现场条件、登记执行号、核实图像并回传结果。仅接通原生领任务接口时，没有有效条件会返回 `stale_conditions`，已有派发却未收到结果时会返回 `unresolved_dispatch`。完整原生进程链和实机停稳时间仍待联调。

## 一次观测如何流转

下图以 M31 的一次采样为例。图中标有“扩展”的消息需要台站适配端配合。正常曝光期间，AAOS 在本地跟踪进度，整组完成或中途终止时才向算法报告一次结果。

```mermaid
sequenceDiagram
    participant T as AAOS 观测线程
    participant S as AAOS 站级服务与适配端
    participant P as OCS Scheduler
    participant D as 调度库 PostgreSQL
    S->>P: conditions（扩展）采集时间、安全许可、自动模式、空闲状态、云量
    T->>S: RPC 申请下一项任务
    S->>P: request 望远镜号 tel_id、时间 timestam
    P->>D: 读取条件、未结派发和候选采样
    P->>P: 检查可观测性，按等级和时间窗选择
    alt 有可执行任务
        P->>D: 复核并占用采样，保存派发号 D17
        P-->>S: TASK 返回 D17、M31 坐标、R 波段、5 帧 × 60 秒
        S->>S: AAOS 生成执行号 81
        S->>P: bind（扩展）关联 D17 与 81
        P-->>S: ack D17
        S-->>T: 下发执行号 81 和观测参数
        S->>P: sent（扩展）登记指令实际下发时间
        T->>T: 转向、配置、连续曝光
        T->>S: 原生状态上报，执行号 81 和完成或终止状态
        S->>S: 核对实际保存的文件和设备释放状态
        S->>P: result（扩展）事件号 E41、D17、81、实存帧数、结束时间和释放状态
        P->>D: 按事件号去重，保存结果并更新采样进度
        P-->>S: ack E41
    else 暂时不能观测
        P-->>S: WAIT 返回 reason 和 retry_at
        S-->>T: 等待唤醒或到时重新申请
    end
```

**如果第 4 帧曝光时来了紧急告警**，算法会先检查 L0 目标是否可拍。若当前在拍普通目标，算法请求 AAOS 中断原派发 D17。台站受理中断后，D17 继续占用望远镜。只有台站确认设备释放并回报结果，下一轮申请才能领取 L0。若原任务已保存 3 帧且允许累计，后续补拍 2 帧，沿用采样编号 `qid`，另建派发号和执行号。

**如果通信中断**，同一次询问可用相同的 `request_id` 重试。原派发尚未绑定且条件仍允许时，算法重放原答复。已经绑定或结果不明时，适配端可发 `reconcile` 让算法反查现场。重复回报沿用 `event_id`，避免重复计帧。原生的 `scheduler_update_task_status(task_id, status)` 只更新 AAOS 侧状态，无法单独确定实存帧数。

### 两个套接字由谁监听

| 地址 | 监听方 | 调用方和用途 |
| --- | --- | --- |
| `ocs-scheduler serve --socket …` | 本仓库的 Python 服务 | AAOS 的 `sock_file` 指向此路径。站级服务发 `request`，适配端通过新连接发 `conditions`、`bind`、`sent`、`result` 等消息。 |
| [配置](config/scheduler.yaml)中的 `station_socket` | 台站适配端 | 算法按需调用 `control` 请求中断或唤醒，调用 `query` 核对原派发，调用 `etc` 求解曝光方案。 |

两个地址应不同。示例配置将 `station_socket` 设为 `null`，此时算法只返回控制建议，不能主动发出中断或查询现场。台站须独立执行安全联锁。消息样例、编号约定和原生等待兼容方式见 [AAOS.md](AAOS.md)。

## 独立运行算法

只想看算法现在会选谁，可以在仓库根目录用 Python 3.11 或更高版本运行以下命令。两个例子都使用固定时刻，无须启动 AAOS 或 PostgreSQL。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
python -m ocs_scheduler.algorithm examples/snapshot.json
python examples/replay.py
```

- [双目标示例](examples/snapshot.json)选中 **M33**。两个目标各耗时 360 秒，先拍 M31 会刚好碰到 L2 的预留起点。把 M33 的截止时间延后 1 秒再运行，就会先选 M31。
- [单目标示例](examples/replay.py)选中 **M31** 的第一次采样，R 波段 5 帧，每帧 60 秒。将[现场条件](examples/conditions.json)中的 `safe` 改为 `false` 可以观察等待原因。

这两个例子只预览决策，不占用设备。需要查看函数签名、构造自己的候选队列或重放月度样表时，参阅 [ALGORITHM.md](ALGORITHM.md)。

## 代码结构

| 入口 | 职责 |
| --- | --- |
| [scheduler.py](src/ocs_scheduler/scheduler.py) | 组织一次调度，复核占用和输入，处理结果、控制和恢复。 |
| [algorithm](src/ocs_scheduler/algorithm/) | 日间初排、实时选源、ToO 抢占和降级、续拍与重试计算。只使用传入的数据，可独立测试。 |
| [astronomy](src/ocs_scheduler/astronomy/) | 用 Astropy 计算可观测性，估算准备、曝光和读出耗时。 |
| [data](src/ocs_scheduler/data/) | 维护四张业务表，处理事务、占用、结果去重和进度写入。 |
| [aaos](src/ocs_scheduler/aaos/) | 监听领任务请求、编解码报文、生成 SIU、调用台站适配端。 |
| [models.py](src/ocs_scheduler/models.py) | 定义请求、条件、采样、派发和回报的数据结构。 |

## 启动调度服务

准备一个独立的 PostgreSQL 数据库，账号需要在库中创建 `ocs` schema 的权限。将真实凭据保存在环境变量或本地 PostgreSQL 配置中。以下示例使用本机的空测试库。

```bash
createdb ocs_demo
export OCS_DSN='dbname=ocs_demo'
ocs-scheduler init
ocs-scheduler load examples/requests.json
ocs-scheduler plan 2026-12-14T12:00:00Z 2026-12-14T22:00:00Z
ocs-scheduler serve --socket "$HOME/.ocs-demo/scheduler.sock"
```

另开终端，在同一仓库激活虚拟环境后发起一次原生格式的询问。

```bash
source .venv/bin/activate
python examples/mock_aaos.py "$HOME/.ocs-demo/scheduler.sock"
```

服务使用真实 UTC 时钟。没有新鲜的现场条件时应返回 `WAIT`，即使示例队列里有目标。若要复现能够下发任务的完整通信过程，使用下面的固定时间集成测试。不要把演示条件当成实机安全许可。

- [配置文件](config/scheduler.yaml) 每个进程对应一台望远镜。使用 `ocs-scheduler --config config/site.local.yaml ...` 指定站点。套接字父目录权限应为 0700。异常退出后如有遗留套接字，先确认没有活动进程再移除。
- 由上游通过 `load` 或 `push` 提交批准的需求，每个观测夜由台站定时调用一次 `plan`，起止时间须包含时区。未做初排也可以执行实时选择。
- `conditions FILE` 更新一次现场快照。`query` 查看未结派发和抢占建议。`result FILE` 登记最终结果。输入文件使用对应消息中嵌套对象的内容。
- [AAOS 接口说明](AAOS.md) 列出消息实例、既有能力、等待兼容方式及待联调部分。

## 选源与跨夜规则

1. 只导入已获批准的需求。每条需求展开为若干次采样。前一次完成并达到间隔后，下一次才能参加选择。同号同内容重送不重复入队。未派发的需求可递增 revision 改版。上游已归并的告警按 alert_id 去重。
2. 白天按可行窗口最早开始、科学优先级、最晚开始和队列号初排。优先级数值越小越靠前。初排只提供参考，夜间新任务仍可加入。日间采用一分钟网格，夜间沿预计占用时段每隔至多一分钟检查一次可观测性。短窗口和临界高度需要更精细的现场验证。
3. 空闲、自动模式、安全许可和新鲜的现场快照缺一不可。检查目标高度、大气质量、太阳高度、月距、云量、滤光片、时间窗和剩余帧耗时。坐标为 J2000 度数，时间须带时区。准备时间由台站配置统一估算。
4. 可执行的 L0 优先于 L1，同级先到先选。对当前可执行的 L2 按截止时间向前预留，能严格早于预留时刻结束的普通任务可以先拍。普通策略默认按优先级、最晚开始和初排顺序选择，配置为 `fifo` 时按初排和入队顺序选择。
5. 选中后在事务内复核并占用。未收到可信结果，重启、超时或再次询问都不会创建第二次派发。允许累计的 5 帧采样若中断时已存 3 帧，后续只补 2 帧，否则整组重拍。

### 单台站参数和例外处理

- [scheduler.yaml](config/scheduler.yaml) 统一保存经纬度、海拔、时区、观测夜分界、设备能力和开销。仅使用 [四张业务表](src/ocs_scheduler/data/schema.sql)。望远镜编号用于检查消息归属。实时安全和天气快照从台站接收，写入 events。
- 台站当地中午切换观测夜。先使截止的待拍项过期，再将剩余 L0 转 L1，L1 转普通。L2 只按截止检查。级别从入队与需求起点中较晚者起算，服务每分钟复查，重启后补齐错过的变化。正在执行或结果待查时保持占用。每次转换保留原类别并记录原因。
- L0 只抢占普通任务。若 L0 因 WEATHER 或 EQUIPMENT 保护终止且本次实存零帧，结算时转 L1。普通任务被抢占后当晚可续拍，跨夜仍未完成则补偿一级。指向或曝光失败按 max_retries 重试，默认一次，仍失败时标记 failed，终止后续依赖采样。
- 优先级取 0～99，默认 10。普通任务先扣除补偿，最低到 0，再取该值和距最晚开始时刻所剩完整步数的较小者，默认每步 600 秒。L2 依次比较截止时刻、原始优先级、队列编号。普通任务可利用预留空档，此处与两米方案的严格后随优先有差异。
- 默认最小高度 30°、最大大气质量 2、最小月距 45°、最大月面照明比例 1。end 可省略，L2 必填。光谱默认关闭，现场完成元件映射后才可配置对应的 modes 与 filters。
- samples 为采样次数，nframes 为每次的帧数，实际下发只填本次还要拍的帧数。间隔按开始到开始计算，cadence_s 为秒，或传 SIU 目标管理字段 cadence（小时），不可同时填写。缺少 started_at 时用派发时刻估算。允许累计时沿用首批有效帧的起点，仪器或探测器变化会恢复整组帧数。

## 数据库与派发记录

| 数据表 | 写入内容 | 关联方式 |
| --- | --- | --- |
| obs_requests | 上游批准的原始需求、版本和科学类别 | tel_id 与 request_id 唯一，非空 alert_id 在单台设备内唯一 |
| queue_items | 每次采样的剩余帧、当前等级、间隔和补偿 | 每个 request_id 和 sample 在单台设备内对应一条记录 |
| tasks | 每次尝试的快照、执行号、实际下发时间和结果 | dispatch_id 为主键，qid 指向采样。result 为空时占用设备和采样 |
| events | 现场条件、决定依据、降级、控制及结果事件 | 结果按 tel_id 和 event_id 去重 |

同一个目标拍四次，每次五帧，会有一条需求、四条采样记录。第一次被打断且允许续拍时，第二次尝试保留原 qid，换用新的 dispatch_id 和 AAOS 执行号。确认本次设备释放才能推进进度。实际任务数据与上报事件同时提交，重复回报不会再次累计帧数。

## 从 0.1 升级

先备份原数据库，暂停旧服务，核对未结派发后执行 `ocs-scheduler init`。该命令也可重复运行，在原四表上增加等级、补偿、重试计数、采样起点和实际下发时间。原始需求与历史快照保留。旧优先级 100 按原默认值处理为 10，更高的旧值按 99 读取。新结果消息只接受 `actual_nframes`，同步升级发送端。未经现场核对，不能手工删除未结派发。

## 验证

```bash
createdb ocs_test
export OCS_TEST_DSN='dbname=ocs_test'
python -m pytest -q
ruff check .
```

未设置 `OCS_TEST_DSN` 时跳过数据库和服务集成测试。集成测试在指定库中创建四张表，使用随机测试望远镜编号，结束后清理该编号的记录。请使用独立测试库。

当前面向单台站。台站适配端负责采集遥测、提供安全许可、核实文件、响应控制与查询。配置默认只开放成像模式。完整原生进程链、设备停稳和 L0 五秒时限需要现场联调。
