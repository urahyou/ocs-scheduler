# 单台望远镜调度算法

使用 Python 3.11 或更高版本。从 GitHub 克隆仓库后，在根目录执行 `python -m pip install -e '.[dev]'`。如果使用独立压缩包，则在解压目录执行 `python -m pip install -r requirements.txt`。

```bash
python -m ocs_scheduler.algorithm examples/snapshot.json
python -m pytest -q tests/test_selector.py tests/test_algorithm.py
```

示例中望远镜在北京时间 22 点空闲。M31 和 M33 各需 360 秒。M33 属于 L2，22 点 12 分截止，最晚 22 点 06 分开始。如果先拍 M31 会恰好碰到预留边界，所以选 M33。把第二条需求的截止延后 1 秒，M31 就能先拍。当前样例的时间使用 UTC，配置文件决定本地观测夜的分界。

## 调用关系

直接从 `ocs_scheduler.algorithm` 导入下面的函数。模型定义见同包的 `models.py`。决策只依赖传入的参数，不连接台站，不读系统时钟，不写数据库。

| 函数 | 调用时机 | 输入与返回 |
| --- | --- | --- |
| prepare_night | 白天初排 | 采样、站点、起止时间 → 按初排次序排列的 qid 与最晚可行起点 |
| select_next | 望远镜询问时 | 候选采样列表、ObservationContext → Decision，内含选中项或等待时刻 |
| control_advice | 告警到达或条件变化时 | 候选、上下文、在途派发 → 唤醒、中断建议或空值 |
| settle | 执行结束后 | 原采样、已核验结果、派发时间、当前时间、站点 → 剩余帧、重试次数、状态与下一采样起点 |
| night、demotions | 切换观测夜时 | 本地分界定义观测夜，按等级和日期逐级给出待补做的转换 |

使用者负责提供已审批、已去重、已处理过期与降级的当前队列。每条需求只传最早未完成的那次采样。要复现场景，复制 examples/snapshot.json 并修改 now、conditions 和 items。每个队列项需要稳定的 qid、request、sample、remaining、ready_at。执行中另给 active，内含 dispatch_id 和 item，此时只返回 INTERRUPT 或 HOLD，不会派发第二项。没有现场状态时返回 WAIT。命令行只预览选择，预览结果不授权开窗或启动曝光。

```python
from ocs_scheduler.algorithm import select_next
from ocs_scheduler.models import ObservationContext

choice = select_next(items, ObservationContext(site=site, now=now, conditions=state))
if choice.item:
    print(choice.item.request.target, choice.item.remaining, choice.reason)
else:
    print(choice.reason, choice.retry_at)
```

正式服务在调用前后核对占用和条件，回报前核对编号、事件幂等和设备释放。独立算法只做一次计算，连续运行时调用方需推进时钟并更新候选和进度。

## 月度样表回放

月度计划 CSV 是外部输入，未随 Git 仓库发布。使用下列命令前，请将样表放入工作目录，或将文件名替换为实际路径。仓库自带的双目标示例和自动化测试均不依赖这份样表。

```bash
python -m examples.month_replay optical_observation_plan_1month_v1.csv all.csv
python -m examples.month_replay optical_observation_plan_1month_v1.csv image.csv --imaging-only
python -m examples.month_replay optical_observation_plan_1month_v1.csv window.csv --window-order
```

脚本只适用于项目中的 J2000 单采样 CSV。按样表提供的模式、元件和太阳高度上限模拟设备能力。每行独立，按 OBS_DATE 分夜，当地 18 点至次日 8 点，云量为零，假设全部成功且无其他开销。无候选时 600 秒后再问。输出 qid 为不含表头的原始行号，start_utc 和 end_utc 表示包含准备与读出的模拟占用时段。最后一项实验使用一分钟网格预估最晚可开拍时间，按该时间重排同级输入，保留正式服务的调度实现。不能把离线排入率视为实际完成率。
