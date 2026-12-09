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
python3 -B -m columnar_scan_store --dir "$work/table" bounded --query "$work/query.json" --budget 10000
python3 -B -m columnar_scan_store --dir "$work/table" recover
```

初始化返回代次 0。追加返回 `generation`、`group` 和 `rows`。恢复返回当前代次、引用数和已清理文件名。扫描输出 `{"row":[...]}` JSONL，列值按投影顺序排列，重复行保留。最后一条记录包含 `ok: true`、捕获的 `generation` 和扫描计数。缺少成功终结记录的扫描输出应丢弃。成功退出码为 0，数据、文件或锁错误为 1，命令用法错误为 2。错误说明写到标准错误。

### 有读取额度的投影查询

`bounded`（Python 入口 `Store(path).bounded_scan(query, budget, *, cursor=None)`）只支持投影查询，谓词与投影语义与普通 `scan` 完全一致，但每次调用实际读取的源列页负载不超过 `budget` 字节（正整数）。它返回**一条**成功终结记录，而不是行流：

- `generation`：捕获代次；`confirmed`：按全表行位置（代次内从 0 开始、跨组连续）递增的已确认记录，每项为 `{"position": 位置, "row": [投影值...]}`，列顺序与重复值语义同普通扫描。
- `corrupt`：所需页已损坏的未确认位置，`reason` 为 `"corrupt"`；`unconfirmed`：因读取额度不足而未交付的位置，`reason` 为 `"budget"`。能被任何健康谓词排除的位置不计入任何缺口。
- `cursor`：不透明续查令牌；额度缺口全部解决时为 `null`。`page_bytes` 等页负载计数与清单、文件头、组目录等 `metadata_bytes` 分列。

页 CRC 失败，或页通过完整性校验却无法按声明类型完整解码（例如差分位宽超出 0–64、文本不是合法 UTF-8），都计为坏页：该页不交付任何部分解码值，相关位置记为损坏，但查询正常终结。读取在调用前按页门控，因此 `page_bytes` 永不超过 `budget`；畸形页、重复读取和随后丢弃的字节都计入。即使某谓词页损坏，其余健康谓词仍继续评估并可排除位置。清单或组目录无法安全解析时操作明确报错，不产生可续查结果。普通 `scan` 与 `recover` 保持严格行为，遇到坏页仍报错。

续查把上一轮的 `cursor` 交回 `bounded_scan`。令牌固定首轮代次、表引用历史、查询指纹，以及此前已经读取并结算过的物理页集合：续查沿用原代次，对之后追加的组不可见；同一表目录在续查前可以普通 `append`。续查会重新评估完整谓词，只有仍满足全部健康谓词的待处理位置才会被确认；已结算页可被重新打开用于谓词判断，但其负载字节不再计入本轮额度，已交付结果所用、且本轮无需访问的页不会被重新打开。令牌只能用于同一张表（引用历史前缀一致）和同一个查询，畸形或越界的令牌明确拒绝。若额度小到连最小的所需页都无法读取、续查无法推进，会明确报错而不是返回不可推进的令牌。不带 `cursor` 的新查询捕获当前代次，能看到所有已追加的行。


查询提供 `project` 或 `aggregate`，可附 `where` 数组，其中的条件取逻辑与。`range` 是整数闭区间，空值不匹配。`is_null` 和 `is_not_null` 支持两种列类型。以下查询只输出一条包含 `aggregate` 数组及扫描计数的成功记录。

```json
{"aggregate":[{"op":"count"},{"op":"count","column":"label"},{"op":"sum","column":"id"}]}
```

`count` 省略 `column` 时计数匹配行。带列的 `count` 与 `sum` 忽略空值。无非空输入时 `sum` 返回 `null`，计数返回 0。整数和精确计算。查询最多支持 128 个谓词和 32 个输出项。

Python 入口为 `from columnar_scan_store import Store`。使用 `Store(path).init(schema)`、`append(rows)`、`scan(query)`、`bounded_scan(query, budget, cursor=None)` 和 `recover()`。`append` 接受字典迭代对象，`scan` 返回惰性迭代器，在首次消费时捕获目录；`bounded_scan` 返回单条终结记录（见上节）。提前中止扫描时可调用迭代器的 `close()` 释放文件。操作错误通过 `StoreError` 或底层 `OSError` 报告。每批 1 至 4096 行且最多 2 MiB，文本限制为每值 4096 个 UTF-8 字节，模式限制为 1 至 32 个唯一列。`int` 为有符号 64 位整数，`text` 为 UTF-8。CLI 对原始 JSONL 检查大小和重复字段，Python 接口按紧凑 UTF-8 JSONL 检查大小。

扫描计数包括候选和跳过行组数、读取和解码页数、页负载字节、单独的元数据字节数以及匹配行数。候选数为捕获清单中的组数。扫描先核验页目录及组统计，再按谓词和投影读页。只对读取的页验证负载校验和。恢复验证所有引用的页，并重算统计。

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
python3 -B tools/generate.py "$work/generated" --groups 36 --seed 64109
```

基线将编译产物和运行数据写到临时目录。负载使用同一生产接口，独立摘要检查读取结果的行数、顺序、值和代次。两种扫描各从捕获目录前计时至消费成功终结记录，扣除测试屏障等待。扫描吞吐是返回行数除以同类扫描用时之和。p95 使用最近秩。混合窗口从首波放行计到末波三个结果返回，统计扫描数与耐久追加行数。每个扫描 PID 由其直接父进程通过 `wait4` 回收，报告实测轮独立扫描进程全生命周期 `ru_maxrss` 最大值，单位 KiB，包含解释器和流式输出消费。日志写到标准错误，标准输出末行是 `systems-baseline-v1` JSON。环境变量 `BASELINE_HOST_PLATFORM`、`BASELINE_IMAGE` 和 `BASELINE_IMAGE_DIGEST` 可由执行环境提供，缺失时记为 `unknown`。
