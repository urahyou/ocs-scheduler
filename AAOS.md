# AAOS 接入说明

## 已核对的原生路径

依据 AAOS 本地源码版本 `93c4bd3`。观测线程调用 `scheduler_get_task_by_telescope_id` 或名称入口，经 RPC 到台站。台站的 `__Scheduler_get_task_by_telescope_id` 在 `unix_stream` 模式下调用 `__Scheduler_ipc_write_and_read`，按配置的 `sock_file` 主动连接 Python 监听端。每次请求一个连接。不要让两个进程同时监听同一路径。

- 每条消息由 4 字节本机字节序无符号长度和 UTF-8 JSON 构成，约定上限 4096 字节。原生领任务请求不含末尾 NUL。服务端亦接受长度包含一个末尾 NUL 的消息。回复长度包含 NUL，方便 C 端解析。
- 生产环境须把套接字放入仅可信台站进程可读写的私有目录。能连接该套接字的进程可提交结果和现场条件。不要直接暴露给网络。
- 取任务的时间以调度端 UTC 时钟为准。原生 `timestam` 只作兼容字段。台站和调度时钟必须同步。

原生领任务请求示例

```json
{"GENERAL-INFO":{"operate":"request","timestam":"2026-12-14T14:00:00Z"},"TELESCOPE-INFO":{"tel_id":1001}}
```

选中目标时返回的 SIU 示意

```json
{
  "GENERAL-INFO": {
    "operate": "request",
    "dispatch_id": "D17",
    "category": "private"
  },
  "TELESCOPE-INFO": {
    "tel_id": 1001,
    "telescop": "VT1",
    "instrume": "imager",
    "detname": "VD1",
    "mode": "image",
    "filter": "R",
    "exptime": 60.0,
    "nframes": 5
  },
  "TARGET-INFO": {
    "targname": "M31",
    "targ_id": 2140282,
    "nside": 1024,
    "targ_ra": 10.6847,
    "targ_dec": 41.2688,
    "epoch": 2000.0,
    "expired": "2026-12-14T22:00:00.000Z"
  },
  "OCS": {
    "action": "TASK",
    "latest_start": "2026-12-14T21:54:00.000Z"
  }
}
```

原生台站负责生成数值型 `task_id`。适配端要在执行前持久化它与调度端 `dispatch_id` 的对应关系。图像以现场核实的文件为准。一个 SIU 对应一次采样的本次尝试，曝光帧数用原生线程读取的 `nframes`。

原生请求没有询问号。下面的兼容等待只用于这一路径。带询问号的适配端只收到 OCS 组，应在进入原生建号路径之前识别 WAIT。

```json
{"TARGET-INFO":{"targname":"daytime","expired":"2026-12-14T14:00:30.000Z"},"OCS":{"action":"WAIT","reason":"stale_conditions","retry_at":"2026-12-14T14:00:30.000Z"}}
```

当前原生线程只识别特定等待标记。这里借用 `daytime` 进入定时等待，实际原因在 `OCS.reason`。省略 `GENERAL-INFO` 避免台站对等待建科学任务。该兼容方式不代表当前是白天，也不能控制开窗或提前唤醒。原生线程有领任务前开窗的路径，台站必须独立执行安全联锁。

## 需要台站配合的扩展

以下消息已在 Python 侧提供。原生状态上报只带执行号与状态，不能直接提供这些完整数据。台站适配端可在新连接上逐条发送。文件可通过 `python examples/mock_aaos.py SOCKET --message FILE` 发送。

### 现场快照

```json
{"GENERAL-INFO":{"operate":"conditions"},"TELESCOPE-INFO":{"tel_id":1001},"conditions":{"observed_at":"2026-12-14T14:00:00Z","safe":true,"automatic":true,"idle":true,"cloud_pct":5}}
```

台站定期汇总真实气象、设备和控制权。安全条件不明时必须撤回许可。缺失、过期或未来的快照都不能用于派发。现场保护不能等待选源结果。

### 需求和紧急告警

```json
{"GENERAL-INFO":{"operate":"push"},"TELESCOPE-INFO":{"tel_id":1001},"request":{"request_id":"alert-1","level":"L0","target":"test-alert","ra":15,"dec":32,"start":"2026-12-14T14:00:00Z","end":"2026-12-14T14:30:00Z","filter":"R","exptime":10,"nframes":2}}
```

这里的 `push` 是单条已批准需求的扩展格式。原生上级任务块是单向写入，须先转换数据结构，不能依赖该通道读取确认。主动查询或单条推送的回复中可能有 `advice`。只有可观测的 L0 才建议中断普通任务，当前已执行 L0 时新告警排队。

### 核对与控制

```json
{"GENERAL-INFO":{"operate":"query"},"TELESCOPE-INFO":{"tel_id":1001}}
```

返回 `active` 与 `advice`。在 `GENERAL-INFO` 增加 `dispatch_id` 则查询该次派发的 `record`，包括已收到的终态。示例控制建议如下。

```json
{"action":"INTERRUPT","dispatch_id":"D17","qid":7}
```

台站适配端读取建议，立即复核当前执行号和派发号，以动作、派发号和 qid 去重，决定是否安全停止。若已在执行另一项任务，应拒绝旧命令。空闲时的 `WAKEUP` 仅建议重新询问。设置独立的 `station_socket` 后，算法通过适配端发送控制命令。未设置时仅返回建议。适配端应在告警到达时读取建议，并定期复查尚未可观测的告警。受理中断并不释放占用。

### 执行完成或终止

```json
{"GENERAL-INFO":{"operate":"result"},"TELESCOPE-INFO":{"tel_id":1001},"result":{"event_id":"E42","dispatch_id":"D17","task_id":"81","actual_nframes":3,"status":"INCOMPLETE","reason":"PREEMPTED","phase":"EXPOSING","ended_at":"2026-12-14T14:04:00Z","released":true,"result_ref":"manifest-81"}}
```

- 正常完成使用 `COMPLETE`，实存帧数必须等于本次计划。中途终止使用 `INCOMPLETE` 并给出原因。执行号用字符串传递。终态只在确认设备释放后受理，无需逐帧发送消息。
- 收到 `{"ack":"E42"}` 表明结果已经提交。丢失确认时原样重发，事件号相同而内容不同会被拒绝。若现场文件清单未齐，先核查，保持占用。
- 原生询问没有稳定的询问编号。可扩展 `GENERAL-INFO.request_id`。原询问尚未绑定、配置相同、条件仍允许时重放同一派发。已绑定或已结算时返回 WAIT。请求或回复丢失时先查派发号，核对 AAOS 日志和图像，再补报。仅在确认从未启动且设备空闲时，才允许以 `INCOMPLETE`、`NOT_STARTED`、0 帧和 `released=true` 收尾，此时可省略执行号。
- 异常报文的 `error` 回复不授权执行。台站应限制重试并报警。不得凭连接中断、超时或设备空闲单独推断原任务已完成。

## 单台站适配协议 V0.14

所有扩展沿用前面的长度和 JSON 封装。下表中的操作名放在 `GENERAL-INFO.operate`，设备号固定放在 `TELESCOPE-INFO.tel_id`。科学需求号在 request 内容中，领任务询问号在报头中，两者不能混用。AAOS 站级原生请求只负责领任务，其他操作由站级适配端对接。

| 调用方向 | 操作 | 数据与应答 |
| --- | --- | --- |
| 台站 → 算法 | request | 报头带稳定的 request_id。先按 OCS.action 分流，TASK 再按 dispatch_id 去重并检查 latest_start。 |
| 台站 → 算法 | bind | 发送 `"receipt":{"dispatch_id":"D17","task_id":"81"}`。必须在交付执行前收到 `{"ack":"D17"}`，相同绑定可重试。 |
| 台站 → 算法 | sent | receipt 另带 dispatched_at，记录下发观测指令的 UTC 时刻。重复消息保持时间相同。 |
| 上游 → 算法 | push | request 带 revision、alert_id、alert_received_at 和观测参数。外部天文事件先归并为唯一跟踪需求，重复内容只入队一次。 |
| 上游 → 算法 | withdraw | 发送 `"withdraw":{"request_id":"m31-r","revision":1}`，返回 withdrawn 条数。在途任务须先结清。 |
| 适配端 → 算法 | reconcile | 报头带 dispatch_id，算法主动向台站查询。只有完整且编号相符的 result 才按原事件处理。 |
| 算法 → 台站 | query | 顶层带 dispatch_id，回显该编号，可附完整 result。只报空闲或 UNKNOWN 不释放派发。 |
| 算法 → 台站 | control | command 包含 action、qid、command_id，中断另带 dispatch_id。返回同一 command_id 和布尔值 accepted。未知和超时保留占用，收到同一命令不得重复操作设备。 |
| 算法 → 台站 | etc | request 带 mag_lim 且没有 exptime。须返回正数 exptime 和整数 nframes，总曝光不能超过 7200 秒。没有可用解则拒绝入队。 |

算法主动调用使用配置中的 station_socket，须与领任务的监听地址不同。该地址指向实现以上消息的站级适配端，不能直接指向相机或线程 RPC。push 和套接字 conditions 可触发控制检查。未配置时只给 advice，不能主动停止设备、查询现场或求解曝光。设备安全由台站独立保障。

字段按 AAOS 93c4bd3 的 drivers/thread.c 和 drivers/scheduler.c 读取路径确定。targ_id 是 J2000 坐标对应的 HEALPix RING 像元，nside 默认为 1024，须与台站一致。像元不具有需求唯一性。显式 category 优先，缺省普通任务用 private，后随任务用 ToO，降级仍保留来源。在接入科学数据权限管理前，请上游显式指定正确类别。原生任务编号由台站生成，跨 cJSON 的数值要核验往返精度。天气保留名沿用原生拼写 `bad wearther`，不能当目标名使用。

按派发号查询时，alert_response_s 为响应秒数。L0 响应耗时取 tasks.dispatched_at 减去原始 alert_received_at。仅在两者均存在且台站时钟同步时统计。中断受理、开始曝光与实际下发是三个不同时间点。当前测试验证消息交互，不能替代原生设备计时。
