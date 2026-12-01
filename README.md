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
* 进程被 SIGKILL 后，下一次 `Cache.open` 自动恢复：
  * 已生效的发布、已完成的回收结果全部保留；
  * 发布中途被杀的作业按日志确定性**前滚**（新组已就位）或**回滚**
    （新组未就位，恢复旧组）；
  * 清理遗留的未发布正文与半截写入；
  * 仍持有有效**租约**的作业，其暂存原样保留。
* 恢复开销只随“未完成操作 + 遗留正文”增长：已发布组完全由日志/快照重建，
  **不逐个检查健康的已发布组**。日志在尾部操作达到阈值后自动压缩成快照
  （也可手动 `compact`），重放长度与缓存寿命无关。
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
  SIGKILL 故障恢复（前滚/回滚）、恢复开销、CLI** 的 11 组测试：

```bash
bash run_tests.sh
```

约 12~15 秒输出可读结果（要求 80 秒内）。测试只用 Python 标准库，
临时数据放在系统临时目录并在结束时自动清理。

## 设计约束

* 仅依赖 Python 3.11+ 标准库，锁使用 `fcntl.flock`（Linux/macOS）。
* 所有文件写入都是“同目录临时文件 + `os.replace`”，发布是目录级原子改名。
* 全局锁只在短临界区持有；完整性校验与大文件读取在锁外，由读取固定保证安全。
