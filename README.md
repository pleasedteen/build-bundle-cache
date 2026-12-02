# buildcache —— 多进程共享的本地构建产物缓存

供本地构建运行器的多个并行作业共用：作业可以**边生成边暂存**，构建成功后
按构建键**整组发布**；其他进程按键读取时，只能拿到**同一组完整且通过
完整性校验**的产物，否则一律返回未命中。暂存内容、被强制结束的作业、
发布失败的半成品都不会被读到，也不会挤掉任何已发布结果。

## 一分钟上手

```bash
# 1. 初始化：正文总额度 1GB，其中已发布正文额度 256MB
python3 -I bc.py init ./cache --total-quota 1GB --published-quota 256MB

# 2. 作业 A 开始暂存（打印 job id）
JOB=$(python3 -I bc.py begin ./cache build/42)

# 3. 边构建边暂存正文（可多次调用，可来自不同进程/脚本）
python3 -I bc.py put ./cache "$JOB" target/app.bin  --file ./build/app.bin
python3 -I bc.py put ./cache "$JOB" debug/app.debug --stdin < ./build/app.debug

# 4. 校验通过后整组发布；失败就放弃，暂存内容对外始终不可见
python3 -I bc.py publish ./cache "$JOB"      # 成功
# python3 -I bc.py abandon ./cache "$JOB"   # 主动放弃

# 5. 其他作业按键读取（未命中退出码 3，空间不足退出码 2）
python3 -I bc.py fetch ./cache build/42 --name target/app.bin --out ./got.bin
python3 -I bc.py status ./cache
```

Python API：

```python
from buildcache import Cache, KeyNotFound, QuotaExceeded

# 生产者
with Cache.open("./cache") as cache:
    job = cache.begin("build/42")
    cache.put(job, "target/app.bin", b"...")        # bytes
    cache.put_file(job, "debug/app.debug", "/path/to/file")  # 流式大文件
    try:
        cache.publish(job)
    except QuotaExceeded:
        cache.abandon(job)
        raise

# 消费者
with Cache.open("./cache") as cache:
    try:
        with cache.fetch("build/42") as reader:      # 进入即固定该组
            data = reader.read("target/app.bin")    # 锁外读取，不阻塞其他组
            for name in reader.names: ...
    except KeyNotFound:
        ...  # 未命中（含完整性校验失败）
```

## 语义与保证

### 发布与可见性

* **暂存不可见**：`staging/<job_id>/` 下的正文只有本作业能写，任何进程
  对未发布键的 `fetch` 都得到未命中。
* **整组原子发布**：发布把整个暂存目录 `rename` 到 `published/`，同键的
  读者要么看到旧整组、要么看到新整组，不会看到半成品。
* **完整性校验**：每个正文在暂存时记录大小与 sha256；`fetch` 命中后逐文件
  校验，任何缺失/长度不符/校验和不匹配都按未命中处理。
* **失败不破坏现状**：发布因空间不足失败时，不移动、不删除任何现有组，
  原有结果全部继续可读。

### 两级额度

* `total_quota`：**正文总额度**，按缓存内正文文件长度计算，
  **暂存 + 已发布 + 待清理（trash）全部计入**。
* `published_quota`：较小的**已发布正文额度**，只统计 `published/`。
* 并发暂存同样受总额度约束：超额的 `put` 立即抛 `QuotaExceeded`
  （CLI 退出码 2），任何时刻都不会突破上限。
* **总额度已满也能发布**：发布只移动文件、不增加总量，只要通过回收
  能满足已发布额度即可成功；新暂存才需要真正的空闲总额度。

### LRU 整组回收与读取固定

* 发布需要腾已发布额度时，从可回收组里按**最久未成功命中**顺序整组回收
  （新组的计时起点就是发布时间），被回收组移入 `trash/` 等待物理删除。
* `fetch` 返回的 `GroupReader` 会**固定**对应构建键：固定期间该组不会被
  物理删除，同键重发布时旧组随读者一起进入 trash 并保持可读，
  句柄关闭后才允许清理；其他组的读写不受影响。
* 所有可回收组都被固定、腾不出足够已发布额度时，发布明确返回空间不足。
* `purge-trash` / `gc` 按进入 trash 的顺序物理清理，跳过仍被固定的原组，
  清理后才真正释放总额度。

### 崩溃恢复

* 所有状态变化先写**追加式操作日志**（`journal/`，fsync 后再改文件系统）。
* 发布是一个**单条原子提交事务**：配额/LRU 规划是纯内存操作，额度不足时
  在写任何日志、动任何文件之前就返回 `QuotaExceeded`，全部旧结果原样保留；
  规划通过后，一条 `publish_commit` 记录携带**完整新组**与**本次选中的
  全部回收**（每个回收预分配 `trash/<id>` 与源/目标路径），该记录 fsync
  即提交点。此后的文件系统动作（LRU 各组入 trash、同键旧组替换、新组
  目录改名）只是把磁盘收敛到日志已确定的唯一结果。
* 进程被 SIGKILL 后，下一次 `Cache.open` 自动恢复，且中断后的第一次
  读写只能看到两种**完整**状态之一：
  * 提交点之前被杀（尚未移动任何组）：完整旧状态——旧组仍在 `published/`，
    暂存作业按租约清理，等价于确定性回滚；
  * 提交点之后被杀（无论死在部分回收后、**同键旧组刚搬走后**、还是新组
    改名后）：完整新组 + 本次全部回收结果——恢复按提交计划幂等补齐
    rename 并补 `publish_done`，不会只恢复一半回收，也不会丢掉同键旧组。
* **反复恢复幂等**：收敛只做“目标缺失且源存在”的 rename，收尾记录恰好
  追加一次；重复 `recover` 不会重复移动、重复扣账。若崩溃的旧事务在恢复
  前已有另一个更新的同键成功发布，恢复以 `manifest.job_id` 判定归属，
  **绝不覆盖或撤回后来成功的发布**，只补齐旧事务自己计划内的回收。
* 清理遗留的未发布正文与半截写入；仍持有有效**租约**的普通暂存作业，
  其暂存原样保留（已提交的发布事务持有全局锁，恢复无需等待其租约）。
* 读取固定的指针随被回收的整组跟随到 `trash/`：崩溃恢复重放提交记录时
  同步更新固定指针与 `pins/*.json`，已打开旧组的读者在替换/清理期间
  仍能读完；固定中的组不会被 `purge-trash`/`gc` 物理删除。
* 额度口径在恢复后严格对账：读取可见性（`published/` 日志状态）、
  已发布额度与 `trash/` 待清理正文一一对应；**总额度在 trash 正文被实际
  物理删除后才释放**，移动只改变归属、不改变总量。
* 恢复开销只随“未完成操作 + 遗留正文”增长：已发布组完全由日志/快照重建，
  **不逐个检查健康的已发布组**。日志在尾部操作达到阈值后自动压缩成快照
  （也可手动 `compact`），重放长度与缓存寿命无关；段尾被 SIGKILL 撕裂的
  半条记录会在打开时截断修复。
* 租约：作业与读取固定每次被操作/后台心跳续租，默认 15 秒
  （`BUILDCACHE_LEASE_TTL` 可覆盖）。持有者被强杀后心跳停止，租约到期
  即被判定死亡；存活作业的长等待请用 `cache.keepalive_job(job_id)` 保持。

## 目录结构

```
<root>/
  config.json            两级配额
  lock                   全局 flock（只在短临界区内持有）
  journal/               分段追加日志 + 快照，current 符号链接指向当前段
  staging/<job_id>/      暂存正文（未发布，对外不可见）
  published/<group>/     已发布整组：manifest.json + 正文
  trash/<trash_id>/      待回收正文（计入总额度，受固定保护）
  pins/<pin_id>.json     读取固定标记（含租约与当前目录指针）
```

## 命令一览

| 命令 | 作用 |
| --- | --- |
| `init ROOT --total-quota --published-quota` | 初始化缓存 |
| `begin ROOT KEY [--job-id ID]` | 开始暂存作业，打印 job id |
| `put ROOT JOB NAME (--file F \| --stdin)` | 暂存一个正文 |
| `abandon ROOT JOB` | 放弃暂存（删除正文，不影响已发布） |
| `publish ROOT JOB` | 整组发布 |
| `fetch ROOT KEY --name N [--out F]` | 读取已发布正文（缺省输出到 stdout） |
| `status ROOT [--json]` | 额度、组、暂存、trash、固定情况 |
| `recover ROOT` | 触发崩溃恢复并打印报告 |
| `gc ROOT` | 恢复对账 + 清理可回收的 trash |
| `purge-trash ROOT` | 只清理 trash |
| `compact ROOT` | 手动压缩操作日志 |

退出码：`0` 成功，`1` 缓存错误，`2` 空间不足，`3` 未命中，`4` 缓存未初始化。
容量支持 `B/KB/MB/GB/TB` 后缀。所有命令加 `--json`（放在子命令前）输出
机器可读结果。

## 自带夹具与测试

* `tests/fixtures.py`：确定性产物夹具（alpha/beta/gamma/delta 四组，
  字节与 sha256 固定），可物化到磁盘：
  `python3 -I tests/fixtures.py materialize ./fixture-out`
* 一条命令跑完覆盖**多进程读写、两级配额、LRU 回收、读取固定、
  SIGKILL 故障恢复（提交点前回滚 / 旧组搬走后前滚 / 发布生效后）、
  反复恢复与恢复顺序、恢复开销、CLI** 的 14 组测试：

```bash
bash run_tests.sh
```

约 17 秒输出可读结果（要求 80 秒内）。测试只用 Python 标准库，
临时数据放在系统临时目录并在结束时自动清理。其中：

* **T12** 用独立多进程覆盖“发布搬走同键旧组后被 SIGKILL”：恢复后
  可见性/已发布额度/trash 账目逐一对账，连续三次 `recover` 幂等；
  崩溃前已打开旧组（gamma）的 `slow-fetch` 子进程随固定进入 trash
  读完并逐字节校验；固定存在时 `purge-trash` 跳过该组，物理清理后
  总额度才下降。
* **T13** 覆盖“发布完全生效后被 SIGKILL”（`after_done` 钩子）与
  “旧组搬走后崩溃、恢复前另一多进程先发布同键新版本”两种顺序，
  验证反复恢复不会覆盖后来成功的同键发布、配额账目始终闭合。
* **T14** 构造总额度恰好占满、已发布额度需按原 LRU 回收才能发布
  完整暂存组的场景；验证可回收组全被固定时 `QuotaExceeded` 且
  磁盘/现有结果零改动；以及提交点前同键发布崩溃后完整旧状态可读、
  同键可重新发布。
* `tests/child.py publish-crash --hook` 支持的故障点：
  `before_rename`（提交点前）、`after_commit`（提交后、移动前）、
  `after_old_move`（同键旧组刚入 trash）、`after_rename`（新组已改名）、
  `after_done`（`publish_done` 落盘后）；命中时子进程 `os._exit(137)`
  模拟 SIGKILL。

## 设计约束

* 仅依赖 Python 3.11+ 标准库，锁使用 `fcntl.flock`（Linux/macOS）。
* 所有文件写入都是“同目录临时文件 + `os.replace`”，发布是目录级原子改名。
* 全局锁只在短临界区持有；完整性校验与大文件读取在锁外，由读取固定保证安全。
