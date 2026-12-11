# nvme-zns-zone-transition-validator

Starting snapshot for the NVMe ZNS zone transition task.
# nvme-zns-zone-transition-validator

NVMe ZNS（Zoned Namespace）多 namespace、多租户共享区域场景下的**区域状态迁移引擎与校验器**。

本项目是纯软件模拟，不访问任何真实 NVMe/ZNS 设备；所有“控制器状态、媒体日志、完成事件、GC 调度”都在进程内确定性建模。技术栈严格对应任务约定：**Python 3.8.2、仅标准库、`unittest`**，无第三方依赖，在 Python 3.8 及以上（含本机 Python 3.14）均可直接运行。

## 它解决什么问题

题目描述的故障序列：多个 namespace/租户共享同一批 zone；旧 `generation` 的 zone append 在所有权切换后被写进新 owner，写指针被重复推进；一个 reset 在旧 I/O 未完成时提交，随后旧完成事件又释放/改写新 owner 的区域；设备热复位后控制器从媒体恢复的 zone 状态与主机记录不一致。

本实现用**epoch fencing（代际令牌）+ 单锁原子迁移 + 持久化媒体日志 + 显式对账**从根因上消除这些问题：

- 每个 zone 任意时刻只有一个有效 `(owner_nsid, tenant, generation, write_pointer)`；generation 在每次 reset / owner 转移时单调递增。
- append / reset / complete 在**生效点**重新校验令牌；旧 generation、旧租户、旧 epoch 的事件一律抛出带稳定错误码的异常或返回 `stale` 结果，**不修改**新状态、不推进写指针、不写入任何租户的数据。
- reset 的安全默认策略是 `strict`：存在未完成 I/O 时返回 `RESET_IO_IN_FLIGHT`，拒绝提交；显式选择 `fence` 时把旧 I/O 标记为 `FENCED`，其迟到完成事件成为幂等 no-op。
- 热复位从只记录持久事实（geometry、owner claim、reset、已提交 append）的 append-only 媒体日志重放控制器状态；未完成的预留只存在于易失状态，因此复位后与主机记录的差异被显式分类并安全对账（采纳设备 generation/owner/WP，丢弃越过设备 WP 或属于旧 epoch 的主机映射）。
- GC 在安全水位约束下搬迁存活 extent、重指向主机映射、再 reset 受害 zone；基准用虚拟服务时钟和 GC 配额证明 GC 期间前台吞吐不低于基线的 75%，且不受影响 namespace 全程正常写入。
- zone 描述符、namespace/租户、待完成 I/O、GC 队列、zone 容量/写指针、事件日志全部有可注入的真实硬上限，超限明确失败。

## 快速运行

```bash
# 环境：Python 3.8.2+，无需 pip install 任何依赖
python3 --version

# 一键验证闸门：55 个 unittest + 冒烟 + 两个场景 + 基准（约 1 秒）
./verify.sh

# 完整测试套件（55 个 unittest，覆盖全部需求点；约 1 秒）
python3 -m unittest discover -s tests -v

# 一键冒烟：内置故障序列 + 基准，打印 SMOKE_OK
python3 smoke_check.py

# 运行题目叙事对应的场景文件（报告为 JSON，PASS 时退出码 0）
python3 -m zns_validator examples/scenario_bug_sequence.json
python3 -m zns_validator examples/scenario_gc_watermark.json

# 内置同一故障序列（无需示例文件）
python3 -m zns_validator demo

# GC 水位 + 75% 吞吐基准（默认配置约 0.1 秒）
python3 -m zns_validator benchmark --text
```

基准在当前环境的真实输出（确定性，可复现）：

```text
ZNS GC benchmark: PASS
baseline throughput : 1.0000 blocks/tick
GC-on throughput    : 0.8727 blocks/tick
ratio vs baseline   : 0.8727 (threshold 0.75)
available zones min : 17 (watermark 4, ok=True)
unaffected namespaces: True
invariants          : True
GC reclaimed zones  : ['z-00', 'z-01', 'z-02', 'z-03', 'z-04', 'z-05']
```

也提供 shell 包装：`./bin/zns-validate run examples/scenario_bug_sequence.json`。

## 最小 API 示例

```python
from zns_validator import ZnsDevice, ResetPolicy, StaleGenerationError

dev = ZnsDevice(block_bytes=4)                 # 默认 Limits 硬上限
dev.add_zone("z0", 16)                         # 容量 16 blocks
dev.register_namespace(1, "tenant-a")
dev.claim_zone("z0", 1, "tenant-a")            # 唯一 owner；generation=1

# 旧 epoch 的异步 append：预留 [0,4)，WP 推进到 4，但尚未完成
dev.append_simple("z0", 4, 1, "tenant-a", io_id="a1", complete=False)

# 带旧令牌的 reset 先被 strict 策略保护；这里显式 fence 旧 I/O 并开新 epoch
dev.reset_zone("z0", generation=1, nsid=1, tenant_id="tenant-a",
               policy=ResetPolicy.FENCE)        # generation -> 2
dev.claim_zone("z0", 3, "tenant-c")             # 转移给新 owner；generation -> 3

print(dev.complete_io("a1").status)            # stale_fenced（旧完成事件无效）
try:
    dev.append_simple("z0", 4, 1, "tenant-a", generation=1)
except StaleGenerationError as exc:
    print(exc.code)                             # STALE_GENERATION

new = dev.append_simple("z0", 4, 3, "tenant-c")  # 新 owner 写入 offset 0
print(new.offset_blocks, new.generation)        # 0 3
print(dev.invariant_report()["ok"])              # True
```

热复位对账与基准：

```python
from zns_validator import HostMappingTable, HostZoneRecord, hot_reset, reconcile, run_benchmark

hot_reset(dev)                                  # 从媒体日志重建控制器
host = HostMappingTable()
host_zones = {"z0": HostZoneRecord("z0", 1, "tenant-a", generation=1,
                                   write_pointer=8, capacity_blocks=16)}
report = reconcile(dev, host, host_zones)       # RECONCILED + 明确 actions
print(report.to_dict()["verdict"])
print(run_benchmark()["passed"])                # True（ratio >= 0.75）
```

## 场景文件格式

`examples/*.json` 是声明式事件序列，顶层字段：`name`、`block_bytes`、`watermark`、
`limits`、`namespaces`、`zones`、`host_mappings`、`events`。每个事件支持
`expect_error`（期望稳定错误码）与 `expect_ok`；运行器逐条记录
`{index, op, ok, result|error, expectation_matched}`，末尾给出全局
`invariants` 与 `verdict=PASS|FAIL`。CLI 在 PASS 时退出码 0，否则 1。

支持的事件 `op`：

`add_zone`、`seed_zone`、`register_namespace`、`claim`、`append`、
`append_async`/`submit_append`（`complete:false`）、`complete`、`reset`
（`policy:"strict"|"fence"`）、`drain`、`open`、`close`、`set_state`、
`delete_lba`、`invalidate_extent`、`gc_enqueue`、`gc_run`、`gc_reclaim`、
`hot_reset`、`reconcile`、`invariants`、`snapshot`。

## 稳定错误码

`ZONE_NOT_FOUND`、`NAMESPACE_NOT_FOUND`、`ZONE_NOT_OWNED`、`OWNER_MISMATCH`、
`STALE_GENERATION`、`ZONE_STATE_INVALID`、`ZONE_FULL`、`ZONE_NOT_WRITABLE`、
`ZONE_READ_ONLY`、`ZONE_OFFLINE`、`ZONE_BOUNDARY_EXCEEDED`、
`RESET_IO_IN_FLIGHT`、`ZONE_NOT_EMPTY`、`ZONE_LIMIT_EXCEEDED`、
`NAMESPACE_LIMIT_EXCEEDED`、`TENANT_LIMIT_EXCEEDED`、`IO_LIMIT_EXCEEDED`、
`GC_QUEUE_LIMIT_EXCEEDED`、`WRITE_POINTER_LIMIT`、`MAPPING_NOT_FOUND`、
`CROSS_TENANT_ACCESS`、`GC_WATERMARK`、`RECOVERY_REJECTED`、`INVALID_ARGUMENT`。

## 模块结构

- `zns_validator/model.py`：状态枚举、`Limits`、zone/extent/I-O/令牌/结果数据类、确定性载荷。
- `zns_validator/errors.py`：带稳定 code 的异常层级。
- `zns_validator/journal.py`：append-only 媒体日志、JSON 序列化与确定性重放、哈希校验。
- `zns_validator/device.py`：`ZnsDevice` 控制器核心：拓扑、owner/generation 围栏、append/complete/reset/claim、读/失效、GC 队列、锁与不变量检查、日志恢复。
- `zns_validator/host.py`：主机 LBA 映射表、跨 namespace 隔离、复位对账时的映射作废。
- `zns_validator/recovery.py`：`hot_reset` 与 `reconcile`（差异分类 + 安全动作）。
- `zns_validator/gc.py`：`GarbageCollector`：受害选择、水位检查、存活 extent 搬迁、映射重指、成本计量。
- `zns_validator/workload.py`：确定性多 namespace 工作负载、虚拟服务时钟、GC 配额与 75% 基准。
- `zns_validator/scenario.py`：JSON 场景运行器与内置故障序列。
- `zns_validator/cli.py` / `__main__.py`：`run` / `demo` / `benchmark` 命令。
- `tests/`：9 个 `unittest` 测试模块（外加 `factories.py` 确定性构建器）、55 个用例，含真实多线程交错压力测试与子进程 CLI 测试。

## GC 与吞吐模型

容量单位为 block（`block_bytes` 可配，示例用 4 字节便于断言）。基准构造一个含
4 个 namespace、32 个 zone 的世界：ns1 为受 GC 压力的故障 namespace（预填 6 个
zone 并删除约 60% 映射制造死数据），ns2–ns4 为不受影响的稳态写入者；GC 目标
水位 4，GC 服务配额 20%。吞吐按虚拟块服务 tick 记账：
`ratio = foreground_ticks / (foreground_ticks + gc_ticks)`，
配额调度保证 GC 占用不超过前台的 1/4，实测 ratio≈0.87 ≥ 0.75；GC 每个检查点
记录可用 zone 最小值（实测 17 ≥ 水位 4）。所有搬迁数据逐字节校验，未受影响
namespace 的 zone 永不被选为 GC 受害区。

## 真实上限（`Limits` 默认值，均可注入）

| 结构 | 上限 | 超限错误码 |
| --- | --- | --- |
| zone 描述符 | `max_zones=64` | `ZONE_LIMIT_EXCEEDED` |
| 单 zone 容量 | `max_zone_capacity_blocks=4096` | `ZONE_LIMIT_EXCEEDED` |
| namespace | `max_namespaces=16` | `NAMESPACE_LIMIT_EXCEEDED` |
| 租户 | `max_tenants=32` | `TENANT_LIMIT_EXCEEDED` |
| 待完成 I/O | `max_inflight=256` | `IO_LIMIT_EXCEEDED` |
| GC 队列 | `max_gc_queue=128` | `GC_QUEUE_LIMIT_EXCEEDED` |
| 写指针 | 恒满足 `0 <= WP <= capacity_blocks` | `ZONE_FULL` / `ZONE_BOUNDARY_EXCEEDED` |
| 诊断事件日志 | `max_events=20000`（环形） | 丢弃最旧，不无限增长 |

## 测试覆盖

```bash
python3 -m unittest discover -s tests -v
```

覆盖：代际/owner 围栏、严格/fence 复位与迟到完成、精确故障叙事端到端、非法状态
显式失败、跨租户/跨 namespace 隔离、日志往返与热复位对账（主机超前 WP、代际/
owner 不一致、映射作废、容量可解释）、GC 搬迁/水位阻断/队列上限、75% 吞吐与
确定性、全部硬上限、8 线程×100 步混合交错压力、示例场景与 CLI 子进程。

## 设计约束说明

- 写指针在同一 epoch 内只单调前进；reset 是一次 epoch 切换（generation 递增），
  不是在旧 epoch 内回退指针。恢复时采纳的设备 WP 来自持久化提交记录，差异通过
  对账报告解释，绝不静默回退或覆盖有效数据。
- 所有失败都是显式的：错误带稳定 code 与 details；场景/CLI 以退出码和 JSON 报告
  表达成败，不静默丢弃写入，也不把数据写到其他租户或 zone。
- 并发安全由单把可重入锁保证；确定性场景与真实线程压力两种驱动方式共用同一引擎。
