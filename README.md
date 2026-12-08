# columnar-scan-store

这是供本地程序嵌入的单目录、单表追加列存。支持 Python 3.11 及以上版本的标准库，无需安装依赖。目录内的写入进程须统一使用本组件，已发布文件必须保持不可变。请在支持 `flock`、同目录原子替换和文件及目录 `fsync` 的本地文件系统上使用。

## 命令行示例

从源码目录运行以下命令。数据与输入文件都放在临时目录中。

```sh
work=$(mktemp -d)
cat > "$work/schema.json" <<'EOF'
[{"name":"id","type":"int","nullable":false},{"name":"label","type":"text","nullable":true}]
EOF
cat > "$work/batch.jsonl" <<'EOF'
{"id":0,"label":""}
{"id":1,"label":null}
{"id":2,"label":"甲"}
{"id":2,"label":"甲"}
EOF
cat > "$work/query.json" <<'EOF'
{"project":["label","id"],"where":[{"column":"id","op":"range","min":0,"max":2},{"column":"label","op":"is_not_null"}]}
EOF
python3 -B -m columnar_scan_store --dir "$work/table" init --schema "$work/schema.json"
python3 -B -m columnar_scan_store --dir "$work/table" append --input "$work/batch.jsonl"
python3 -B -m columnar_scan_store --dir "$work/table" scan --query "$work/query.json"
python3 -B -m columnar_scan_store --dir "$work/table" recover
```

初始化返回代次 0。追加返回 `generation`、`group` 和 `rows`。恢复返回当前代次、引用数和已清理文件名。扫描输出 `{"row":[...]}` JSONL，列值按投影顺序排列，重复行保留。最后一条记录包含 `ok: true`、捕获的 `generation` 和扫描计数。缺少成功终结记录的扫描输出应丢弃。成功退出码为 0，数据、文件或锁错误为 1，命令用法错误为 2。错误说明写到标准错误。

查询提供 `project` 或 `aggregate`，可附 `where` 数组，其中的条件取逻辑与。`range` 是整数闭区间，空值不匹配。`is_null` 和 `is_not_null` 支持两种列类型。以下查询只输出一条包含 `aggregate` 数组及扫描计数的成功记录。

```json
{"aggregate":[{"op":"count"},{"op":"count","column":"label"},{"op":"sum","column":"id"}]}
```

`count` 省略 `column` 时计数匹配行。带列的 `count` 与 `sum` 忽略空值。无非空输入时 `sum` 返回 `null`，计数返回 0。整数和精确计算。查询最多支持 128 个谓词和 32 个输出项。

Python 入口为 `from columnar_scan_store import Store`。使用 `Store(path).init(schema)`、`append(rows)`、`scan(query)` 和 `recover()`。`append` 接受字典迭代对象，`scan` 返回惰性迭代器，在首次消费时捕获目录。提前中止扫描时可调用迭代器的 `close()` 释放文件。操作错误通过 `StoreError` 或底层 `OSError` 报告。每批 1 至 4096 行且最多 2 MiB，文本限制为每值 4096 个 UTF-8 字节，模式限制为 1 至 32 个唯一列。`int` 为有符号 64 位整数，`text` 为 UTF-8。CLI 对原始 JSONL 检查大小和重复字段，Python 接口按紧凑 UTF-8 JSONL 检查大小。

扫描计数包括候选和跳过行组数、读取和解码页数、页负载字节、单独的元数据字节数以及匹配行数。候选数为捕获清单中的组数。扫描先核验页目录及组统计，再按谓词和投影读页。只对读取的页验证负载校验和。恢复验证所有引用的页，并重算统计。

## 离线 v1 行组导入

除行对象/JSONL 追加外，CLI 还提供从不可回退标准输入接收已编码 v1 行组字节流的离线入口：

```sh
python3 -B -m columnar_scan_store --dir "$work/table" import < "$work/framed.bin"
```

输入是一条或多条记录：每条记录为 4 字节小端无符号长度前缀加该长度的完整 v1 行组文件字节；长度 `0` 是批次结束标记，其后必须立即到达 EOF。长度前缀或载荷按任意大小分片到达都按精确读取重组，结果相同。导入进程在读取和校验期间不持有目录锁，因此慢速发送者停在任意记录之间时，普通 `recover`、`append` 和 `scan` 仍可完成；只有最后的提交阶段持有排他锁。

每个行组在缓冲前都按目标表模式完整校验：头部与 footer 定位、footer CRC、模式 SHA256 与列数、页目录范围与编码名、每个页的 CRC、全部页解码（含 `raw`/`delta`/`dict`/`empty` 以及与当前写出形式不同但合法的页编码），并把重算的列统计与 footer 统计逐项比对。任一记录失败、长度超过 8 MiB 行组上限、长度字段或行组截断、缺少零长度结束标记、结束后还有数据、空批次、模式不符、页无法解码或统计不实，都以退出码 1 和明确的标准错误信息拒绝，且不发布任何行组：全部记录先在内存中校验，提交时在排他锁内重新读取活动清单、复核 256 组上限与 128 MiB 预算和组标识去重，再按既有候选文件→原子改名→暂存清单→原子替换清单的协议一次性追加全部引用。最终清单顺序为提交时已有的全部引用（普通追加等）在前，导入行组严格按输入顺序在后；因此调用方要么查到整批，要么完全查不到。成功时标准输出为一条 `{"ok":true,"generation":N,"groups":K,"rows":R,"bytes":B}` 记录。

Python 等价入口为 `Store(path).import_stream(binary_file)`，`binary_file` 只需提供 `read(n)`（如 `sys.stdin.buffer`、`io.BytesIO` 或自定义分片流），返回同一成功记录。导入写出的组文件就是输入记录的原始字节，不重新编码；重复组标识、达到已发布组数或受管容量上限时拒绝。提交窗口内被 `SIGKILL` 的残留（`.group-*.pending`、未引用的 `group-*.csg`、`.catalog.pending`）由普通 `recover` 校验活动引用后清理，随后可重新导入同一输入；清单已替换并 fsync 后被杀则整批耐久可见，`recover` 会验证并保留其全部行组。

## 本地文件格式 v1

- 活动清单 `catalog.csc` 由 6 字节 `CSCAT\x01`、UTF-8 JSON 数组 `[代次, 模式, 引用列表]` 和 4 字节小端 CRC32 组成。CRC32 覆盖此前字节。引用为 `[组标识, 行数, 文件长度]`。清单最多 2 MiB，代次等于无删除的有序引用数。
- `group-<32位小写十六进制标识>.csg` 以下述顺序存放 8 字节头 `CSGROUP\x01`、各列的页负载、footer 和 16 字节尾定位信息。整数和二进制字段使用小端序。页按列顺序连续存放，每页 256 行，末页可以更短。每页前 `ceil(行数/8)` 字节为有效值位图，低位对应较早的行，1 表示非空，尾位为零。
- 全空页只有位图。整数原值为连续 `int64`，差分编码用 `int64` 基值、1 字节位宽和连续低位优先的无符号差值。位宽可以是 0 至 64，差值范围是 0 至 `2^64−1`，加回基值后的结果必须落在 `int64` 内。尾部未用位为零。文本原值由 `uint16` 字节长度和 UTF-8 字节组成。字典页以 `uint16` 字典项数开头，随后用同一长度格式存放字典，每个非空行跟随一个从 0 开始的单字节索引。只有较小的编码形式才替代原值形式。
- Footer 是最多 2 MiB 的 UTF-8 JSON 数组 `[1, 组标识, 模式SHA256, 行数, 列描述列表]`。模式指纹基于规范化列声明的紧凑 JSON。列描述为 `[统计, 页列表]`，统计为 `[空值数, 非空最小值, 非空最大值]`，全空时极值为 `null`。页条目为 `[起始行, 行数, 偏移, 长度, 编码名, CRC32]`，页 CRC 覆盖位图与编码负载。尾部依次为 8 字节 `CSFOOT\x01\x00`、`uint32` footer 长度和 `uint32` CRC32。尾部校验覆盖 footer 和尾部前 12 字节。文件上限为 8 MiB。校验旨在检测文件损坏。

## 并发与恢复

固定 `.columnar.lock` 保护清单捕获和目录修改。扫描只在捕获清单期间持有共享锁，旧读者随后可继续读取不可变文件。追加与恢复持独占锁，默认最多等待 10 秒。上限是 256 个已发布组、128 MiB 的受管文件。追加预检把现有文件、残留、候选和新清单空间计入预算。目录内的输入与备份应放在表目录之外。

追加先写候选组并同步文件，再安装组并同步表目录。随后写暂存清单并同步文件，原子替换活动清单，同步表目录，最后确认成功。替换之前旧清单决定可见性。替换之后、目录同步之前，读者重新打开时以当时可见清单为准，断电后的持久结果可能不确定。目录同步成功后，新代次已经提交，即使确认回复丢失也应重新打开目录核对，避免盲目重投。若表目录本身是新建的且必须抵御断电，调用方须确保其父目录项也已持久化。

恢复先逐个验证活动清单引用，再清理未引用的组文件及暂存文件，并同步目录。校验失败时保留现场并报错。未知文件保留。重复恢复可安全执行。

## 离线测试与基线

```sh
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_import.py
python3 -B tools/generate.py "$work/generated" --groups 36 --seed 64109
```

`tools/verify_import.py` 是行组导入的离线验收回归，在本机已有的 2 CPU / 2048 MiB cgroup 限额下运行：先编译全部模块并运行完整 `unittest` 套件（含导入拒绝矩阵、分片读取、并发快照、两类 SIGKILL 发布边界），再用种子 64109 的仓库生成负载构造 24 个导入行组（第 0 批 `key` 首个 256 行窗口为合法 raw 原值页），目标先普通追加第 24 批；每轮启动一个真实 `import` 进程，慢速发送者在第 23 个完整行组后停住，暂停点依次执行普通 `recover`、普通追加第 25 批和新查询，并放行暂停前捕获旧代次的扫描在导入确认后读完；导入成功后校验新扫描按 `[24,25] + 第0..23批` 顺序得到全部 24576 条导入行及完整哈希，再追加第 26 批、重开执行 `recover` 与有序扫描。预热 1 轮、实测 3 轮，每轮用 inotify+1 ms 轮询的空间计量器统计导入产生文件的逻辑字节峰值（按导入组标识与导入清单精确归属，排除发送端数据、目标原有文件和普通追加文件，并自带短暂创建后删除文件的计量自检），峰值必须不超过 2359296 字节；另跑 11 类 CLI 拒绝（含两类外层校验正确的非法页数据/统计不实样本和接近批末才被拒绝的 24 好+1 坏输入）、失败后普通追加与完整导入恢复，以及真实 CLI 进程中途 SIGKILL 后重开、`recover` 清理和同输入重导。日志写标准错误，标准输出末行是 `systems-import-v1` JSON 报告，任一检查失败退出码为 1。

基线将编译产物和运行数据写到临时目录。负载使用同一生产接口，独立摘要检查读取结果的行数、顺序、值和代次。两种扫描各从捕获目录前计时至消费成功终结记录，扣除测试屏障等待。扫描吞吐是返回行数除以同类扫描用时之和。p95 使用最近秩。混合窗口从首波放行计到末波三个结果返回，统计扫描数与耐久追加行数。每个扫描 PID 由其直接父进程通过 `wait4` 回收，报告实测轮独立扫描进程全生命周期 `ru_maxrss` 最大值，单位 KiB，包含解释器和流式输出消费。日志写到标准错误，标准输出末行是 `systems-baseline-v1` JSON。环境变量 `BASELINE_HOST_PLATFORM`、`BASELINE_IMAGE` 和 `BASELINE_IMAGE_DIGEST` 可由执行环境提供，缺失时记为 `unknown`。
