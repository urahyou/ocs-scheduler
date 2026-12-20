# OCS Scheduler

单台望远镜的实时选源服务。AAOS 观测线程空闲时，通过台站调度服务询问下一项任务。算法选出一次可执行的采样，返回 SIU，或者给出下次询问时间。设备动作、图像保存和现场安全保护由 AAOS 负责。

## 先跑一次选源

需要 Python 3.11 或更高版本。在仓库根目录运行以下命令，无须启动 AAOS 或数据库。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
python examples/replay.py
```

示例把时钟固定在 2026 年 12 月 14 日 14:00 UTC。此时测试台站可观测 M31，结果应为第 1 次采样，R 波段，5 帧，每帧 60 秒。试着把 [现场条件](examples/conditions.json) 中的 `safe` 改为 `false`，再运行一次就会看到等待原因。示例台站和阈值仅用于测试。

## 一次观测如何流转

```mermaid
sequenceDiagram
    participant T as AAOS 观测线程
    participant S as 台站调度服务及适配层
    participant P as Python 调度算法
    participant DB as PostgreSQL
    S->>P: conditions，带采集时间的现场快照（扩展）
    T->>S: 按望远镜编号领取任务
    S->>P: request，tel_id 和 timestam
    P->>DB: 读取候选采样、条件和未结派发
    P->>P: 筛选、排序、复核
    alt 可以观测
        P->>DB: 锁定采样，保存 dispatch_id 和决策依据
        P-->>S: SIU
        S->>S: 生成 task_id，关联 dispatch_id
        S-->>T: 交付执行
        T->>S: 完成或终止，核实文件与设备释放
        S->>P: result，执行号、事件号和实存帧数（扩展）
        P->>DB: 在同一事务中登记事件和采样进度
        P-->>S: ack，原事件号
    else 没有可派发任务
        P-->>S: 等待原因和再询问时间
    end
```

[调度入口](src/ocs_scheduler/scheduler.py) 负责组织数据和事务。[算法核心](src/ocs_scheduler/algorithm/) 只处理数据对象，不读取系统时钟、数据库或套接字。运行一次选源可直接调用 `select_next(items, context)`。

| 目录 | 负责的内容 |
| --- | --- |
| [algorithm](src/ocs_scheduler/algorithm/) | 日间初排、可执行性筛选、FIFO 和优先级选择、ToO 抢占和时间预留 |
| [astronomy](src/ocs_scheduler/astronomy/) | Astropy 天文计算、准备时间、曝光和读出估算 |
| [data](src/ocs_scheduler/data/) | 需求快照、采样、执行尝试和事件四张表，数据库事务及续拍计算 |
| [aaos](src/ocs_scheduler/aaos/) | Unix 域套接字、消息边界、SIU 和等待应答 |
| [models.py](src/ocs_scheduler/models.py) | 跨模块的数据对象、范围检查和时间转换 |

### 选择规则

1. 只导入已获批准的需求。每条需求展开为若干次采样。前一次完成并达到间隔后，下一次才能参加选择。同号同内容重送不重复入队。未派发的需求可递增 revision 改版。上游已归并的告警按 alert_id 去重。
2. 白天按可行窗口最早开始、科学优先级、最晚开始和队列号初排。优先级数值越小越靠前。初排只提供参考，夜间新任务仍可加入。日间采用一分钟网格，夜间采样时间间隔不超过一分钟。短窗口和临界高度需要更精细的现场验证。
3. 空闲、自动模式、安全许可和新鲜的现场快照缺一不可。检查目标高度、大气质量、太阳高度、月距、云量、滤光片、时间窗和剩余帧耗时。坐标为 J2000 度数，时间须带时区。准备时间由台站配置统一估算。
4. 可执行的 L0 优先于 L1，同级先到先选。对当前可执行的 L2 按截止时间向前预留，能严格早于预留时刻结束的普通任务可以先拍。普通策略默认按优先级、最晚开始和初排顺序选择，配置为 `fifo` 时按初排和入队顺序选择。
5. 选中后在事务内复核并占用。未收到可信结果，重启、超时或再次询问都不会重新派发。允许累计的 5 帧采样若中断时已存 3 帧，后续只补 2 帧，否则整组重拍。

## 单台站规则

- [scheduler.yaml](config/scheduler.yaml) 统一保存经纬度、海拔、时区、观测夜分界、设备能力和开销。仅使用 [四张业务表](src/ocs_scheduler/data/schema.sql)。望远镜编号用于检查消息归属。实时安全和天气快照从台站接收，写入 events。
- 台站当地中午切换观测夜。先使截止的待拍项过期，再将剩余 L0 转 L1，L1 转普通。L2 只按截止检查。级别从入队与需求起点中较晚者起算，服务每分钟复查，重启后补齐错过的变化。正在执行或结果待查时保持占用。每次转换保留原类别并记录原因。
- L0 只抢占普通任务。若 L0 因 WEATHER 或 EQUIPMENT 保护终止且本次实存零帧，结算时转 L1。普通任务被抢占后当晚可续拍，跨夜仍未完成则补偿一级。指向或曝光失败按 max_retries 重试，默认一次，仍失败时标记 failed，终止后续依赖采样。
- 优先级取 0～99，默认 10。普通任务先扣除补偿，最低到 0，再取该值和距最晚开始时刻所剩完整步数的较小者，默认每步 600 秒。L2 依次比较截止时刻、原始优先级、队列编号。普通任务可利用预留空档，此处与两米方案的严格后随优先有差异。
- 默认最小高度 30°、最大大气质量 2、最小月距 45°、最大月面照明比例 1。end 可省略，L2 必填。光谱默认关闭，现场完成元件映射后才可配置对应的 modes 与 filters。
- samples 为采样次数，nframes 为每次的帧数，实际下发只填本次还要拍的帧数。间隔按开始到开始计算，cadence_s 为秒，或传 SIU 目标管理字段 cadence（小时），不可同时填写。缺少 started_at 时用派发时刻估算。允许累计时沿用首批有效帧的起点，仪器或探测器变化会恢复整组帧数。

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
