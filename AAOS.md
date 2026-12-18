# AAOS 接入说明

## 已核对的原生路径

依据 AAOS 本地源码版本 `93c4bd3`。观测线程调用 `scheduler_get_task_by_telescope_id` 或名称入口，经 RPC 到台站。台站的 `__Scheduler_get_task_by_telescope_id` 在 `unix_stream` 模式下调用 `__Scheduler_ipc_write_and_read`，按配置的 `sock_file` 主动连接 Python 监听端。每次请求一个连接。不要让两个进程同时监听同一路径。

- 每条消息由 4 字节本机字节序无符号长度和 UTF-8 JSON 构成，约定上限 4096 字节。原生领任务请求不含末尾 NUL。服务端亦接受长度包含一个末尾 NUL 的消息。回复长度包含 NUL，方便 C 端解析。
- 生产环境须把套接字放入仅可信台站进程可读写的私有目录。能连接该套接字的进程可提交结果和现场条件。不要直接暴露给网络。
- 取任务的时间以调度端 UTC 时钟为准。原生 `timestam` 只作兼容字段。台站和调度时钟必须同步。

原生领任务请求示例

```json
{"GENERAL-INFO":{"operate":"request","timestam":"2026-12-18T14:00:00Z"},"TELESCOPE-INFO":{"tel_id":1001}}
```

选中目标时返回的 SIU 示意

```json
{
  "GENERAL-INFO":{"operate":"request","dispatch_id":"D17"},
  "TELESCOPE-INFO":{"tel_id":1001,"telescop":"VT1","instrume":"imager","detname":"VD1","filter":"R","exptime":60,"nframes":5},
  "TARGET-INFO":{"targname":"M31","targ_ra":10.6847,"targ_dec":41.2688,"expired":"2026-12-18T22:00:00Z"}
}
```

原生台站负责生成数值型 `task_id`。适配端要在执行前持久化它与调度端 `dispatch_id` 的对应关系。图像以现场核实的文件为准。一个 SIU 对应一次采样的本次尝试，曝光帧数用原生线程读取的 `nframes`。

没有可派发任务时返回兼容等待

```json
{"TARGET-INFO":{"targname":"daytime","expired":"2026-12-18T14:00:30Z"},"OCS":{"action":"WAIT","reason":"stale_conditions"}}
```

当前原生线程只识别特定等待标记。这里借用 `daytime` 进入定时等待，实际原因在 `OCS.reason`。省略 `GENERAL-INFO` 避免台站对等待建科学任务。该兼容方式不代表当前是白天，也不能控制开窗或提前唤醒。原生线程有领任务前开窗的路径，台站必须独立执行安全联锁。

## 需要台站配合的扩展

以下消息已在 Python 侧提供。原生状态上报只带执行号与状态，不能直接提供这些完整数据。台站适配端可在新连接上逐条发送。文件可通过 `python examples/mock_aaos.py SOCKET --message FILE` 发送。

### 现场快照

```json
{"GENERAL-INFO":{"operate":"conditions"},"TELESCOPE-INFO":{"tel_id":1001},"conditions":{"observed_at":"2026-12-18T14:00:00Z","safe":true,"automatic":true,"idle":true,"cloud_pct":5}}
```

台站定期汇总真实气象、设备和控制权。安全条件不明时必须撤回许可。缺失、过期或未来的快照都不能用于派发。现场保护不能等待选源结果。

### 需求和紧急告警

```json
{"GENERAL-INFO":{"operate":"push"},"TELESCOPE-INFO":{"tel_id":1001},"request":{"request_id":"alert-1","level":"L0","target":"test-alert","ra":15,"dec":32,"start":"2026-12-18T14:00:00Z","end":"2026-12-18T14:30:00Z","filter":"R","exptime":10,"nframes":2}}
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

台站适配端读取建议，立即复核当前执行号和派发号，以动作、派发号和 qid 去重，决定是否安全停止。若已在执行另一项任务，应拒绝旧命令。空闲时的 `WAKEUP` 仅建议重新询问。调度程序没有直接调用设备、操作线程或主动推送控制指令。适配端应在告警到达时读取建议，并定期复查尚未可观测的告警。受理中断并不释放占用。

### 执行完成或终止

```json
{"GENERAL-INFO":{"operate":"result"},"TELESCOPE-INFO":{"tel_id":1001},"result":{"event_id":"E42","dispatch_id":"D17","task_id":"81","actual_nframe":3,"status":"INCOMPLETE","reason":"PREEMPTED","phase":"EXPOSING","ended_at":"2026-12-18T14:04:00Z","released":true,"result_ref":"manifest-81"}}
```

- 正常完成使用 `COMPLETE`，实存帧数必须等于本次计划。中途终止使用 `INCOMPLETE` 并给出原因。执行号用字符串传递。终态只在确认设备释放后受理，无需逐帧发送消息。
- 收到 `{"ack":"E42"}` 表明结果已经提交。丢失确认时原样重发，事件号相同而内容不同会被拒绝。若现场文件清单未齐，先核查，保持占用。
- 原生询问没有稳定的询问编号。可扩展 `GENERAL-INFO.request_id`。重复的已派发询问返回 WAIT，防止旧回复造成二次曝光。请求或回复丢失时先查派发号，核对 AAOS 日志和图像，再补报。仅在确认从未启动且设备空闲时，才允许以 `INCOMPLETE`、`NOT_STARTED`、0 帧和 `released=true` 收尾，此时可省略执行号。
- 异常报文的 `error` 回复不授权执行。台站应限制重试并报警。不得凭连接中断、超时或设备空闲单独推断原任务已完成。
