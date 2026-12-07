# Rustclone

Rust 编写的数据拷贝工具，原生支持本地文件、S3、华为云 OBS、TOS 原生协议、WebDAV、FTP/FTPS、SFTP、Azure Blob 和 Google Cloud Storage，支持原版 `crypt` 加密格式，并提供持久化的多机任务调度。其他 Rclone 后端通过可选兼容桥接使用，也可以加入分布式任务。

当前交付包含可编译代码和进程级验证。**尚未把 Rclone 全部后端、命令和选项逐项改写为 Rust。** 兼容桥接仍需原版 Rclone；原生传输和调度器不依赖 Go。

## 列表目录输入与多进程迁移

v0.27 增加 `--list-directory`，可递归扫描本地目录或已配置远端的前缀。Master 读取列表文件并生成逐文件任务，各 Worker 领取任务、读取源数据并写入目标，数据不经过 Master。单机 `--processes` 会启动独立操作系统进程；多机则在各节点启动同样的 Worker。

```bash
# 列表目录包含多个文本文件，每行一个相对于源目录的文件名。
# 单机启动 2 个进程，每个进程同时复制 4 个完整文件。
./bin/rustclone filecopy /data/source/ /backup/ \
  --list-directory /data/lists --list-format keys \
  --processes 2 --jobs 4 --db /var/lib/rustclone/list-copy.db

# 对象存储同样支持列表目录；inv: 指向存放列表的桶。
./bin/rustclone --config /etc/rustclone/storage.toml submit src:prefix/ dst:prefix/ \
  --list-directory inv:export/ --coordinator http://master-host:7878
```

迁移任务由 Master 持久化，Worker 只负责执行分到的文件：

```mermaid
flowchart LR
    A[桶 LIST 或列表目录] --> B[Master 扫描与解析]
    B --> C[(持久化任务队列)]
    C --> D[节点 A：多个 Worker 进程]
    C --> E[节点 B：多个 Worker 进程]
    D --> F[目标存储]
    E --> F
    R[运行配置] --> B
    B -.并发上限.-> D
    B -.并发上限.-> E
```

默认 `--list-format auto`：`.json` 按 Manifest 解析，`.csv`、`.csv.gz` 按 CSV 解析，其他文件按逐行文件名解析；`.checksum` 跳过，Parquet/ORC 明确拒绝。gzip 按文件内容识别，文本列表也可以压缩。目录会递归扫描，应专门存放迁移列表，避免把说明文件当作文件名。列表之间以及 Manifest 与明细之间的重复对象只生成一次任务。

| 输入 | 用法与对象键规则 |
| --- | --- |
| 文本 | `--list-format keys`，每行一个原始键，默认相对源目录/前缀；空行跳过 |
| 有表头 CSV | 自动识别 `Key`、`Bucket`、`Size` 等常用列；只有 Key 时默认相对源前缀，有 Bucket 时按完整对象键处理 |
| 无表头 CSV | 指定 `--list-format csv --list-schema 'Bucket,Key,Size'`；也支持无扩展名的分片文件 |
| Manifest | 自动发现 CSV/CSV.gz 明细，沿用 S3/OSS/COS/BOS/OBS/TOS 的字段及校验适配；无表头明细先被发现时，暂存后等待 Manifest 提供 schema |

CSV 的 Key 默认按桶清单规则解码一次。普通原始键 CSV 可加 `--list-raw-keys`，保留字面 `%` 和 `+`。`--list-key-mode relative/absolute` 可覆盖键规则。Manifest 明细位置可用 `--list-root` 覆盖，远端默认从桶根目录解析，本地默认从 Manifest 所在目录解析。清单只描述对象，存储连接和凭证仍由配置提供；迁移前会逐对象 HEAD 冻结源身份，不对源桶执行 LIST。

列表文件逐个读取，解析用有界缓冲区，任务分批写入 SQLite；无需把所有列表读完才开始复制。`--dry-run` 只生成所选对象的计划，不启动 Worker、不写目标。`GET /v1/jobs/JOB_ID/inputs` 可查看已发现文件的状态、摘要和记录数，每页最多 128 项，返回的 `next` 通过 `?after=` 继续分页。

## 边列举边复制

v0.27 的迁移默认边扫描边执行，适用于普通桶 LIST、Manifest 和列表目录。首个对象即可发布，后续普通列表每批最多 128 项或约 100 毫秒提交。`submit` 返回持久化的作业编号和 `scanning: true`，扫描和复制在 Master 中继续，提交端退出不影响任务；最终数量以 `status` 为准。普通 `copy`、`move`、`sync` 和 `filecopy` 也使用这一流程。

`sync` 删除多余目标、`move` 删除源文件，都要等完整扫描和全部复制成功。后续扫描失败时，已复制的目标保留，作业显示 `failed` 和 `scan_error`，未执行任务停止领取。**未完成扫描的作业需要先停止相关 Worker、取消旧作业，再重新提交扫描；不能用 retry 假装列表已经完整。** 已完成扫描的作业继续支持原有重试和恢复。

需要原有“完整扫描成功后统一发布”的流程时，可显式添加 `--atomic-scan`；列表目录输入只支持流式流程。`check` 和 SUM 检查继续完整规划后执行。大规模 `--dry-run` 会把完整计划装入内存。

## 运行中调整并发

Master 和 Worker 都可通过 `--runtime-config /etc/rustclone/runtime.toml` 读取运行参数；使用 TOML 存储配置时，也会自动监测其中的 `[runtime]`。示例见 `examples/runtime.toml`。

```toml
[runtime]
worker_transfers = 4
job_transfers = 16

[runtime.jobs."JOB_ID"]
transfers = 8

[runtime.workers."node-a"]
transfers = 2
```

`worker_transfers` 是每个 Worker 进程的文件并发数，范围 0–256。`job_transfers` 是单个作业在所有进程、所有节点上的总上限，范围 0–65536；省略则不增加该上限。`jobs` 可覆盖指定作业，`workers` 可覆盖指定 Worker；`node-a` 的配置也作用于 `node-a.0` 等子进程。

文件每 500 毫秒检查一次，Worker 再拉取 Master 的最新设置，通常约 0.5–1 秒生效。提高并发会增加执行槽；降低并发等待正在复制的文件结束；0 暂停领取新文件。文件写坏、删除或格式错误时保留上一份有效配置，并在日志中说明。建议写好临时文件再原子替换。

Worker 并发设置的优先级为：Master 指定 Worker 的覆盖值、本机指定 Worker 的覆盖值、本机默认值、Master 默认值、启动参数。作业总上限始终由 Master 统一执行。启用配置热更新时逐文件领取，避免预领文件占满并发额度；未启用时保留原有文件分组。运行参数不改变存储配置指纹，修改凭证、源目标或筛选规则仍需重新启动或提交。`--processes` 为启动参数，修改进程数量需要重启；运行中可动态调整每个进程和每个作业的文件并发。流式提交需要协议 19 的新 Master；对旧 Master 可用 `--atomic-scan` 提交其已有能力范围内的任务。新 Worker 连接旧 Master 时仅支持启动并发值，日志会说明热更新关闭；已有非空 runtime 设置则要求升级 Master。

## 后台运行 Master 和 Worker

```bash
export RUSTCLONE_CLUSTER_TOKEN='replace-with-a-long-random-token'
# Master 先创建数据库目录，再启动；日志和 PID 路径必须可写。
./bin/rustclone --config /etc/rustclone/storage.toml \
  --runtime-config /etc/rustclone/runtime.toml master \
  --listen 0.0.0.0:7878 --db /var/lib/rustclone/jobs.db \
  --daemon --log-file /var/log/rustclone-master.log --pid-file /var/run/rustclone-master.pid

# 每台节点运行；2 个独立进程，每个进程初始并发 4。
./bin/rustclone --config /etc/rustclone/storage.toml worker \
  --coordinator http://master-host:7878 --worker-id node-a \
  --processes 2 --transfers 4 --daemon \
  --log-file /var/log/rustclone-worker.log --pid-file /var/run/rustclone-worker.pid

./bin/rustclone process status --pid-file /var/run/rustclone-worker.pid
./bin/rustclone process stop --pid-file /var/run/rustclone-worker.pid
```

`master` 是 `serve` 的别名，`--background` 是 `--daemon` 的别名。后台启动成功后返回 PID、日志路径和就绪状态；PID 文件锁防止重复启动。单机迁移也可加 `--daemon`，建议明确指定 `--db`、日志和 PID 文件。后台模式当前适用于 Unix。

Worker 的任务跟随 Worker 在后台执行；Master 持有扫描任务。停止进程会通知其子进程退出，强杀父进程后子进程也会检测父进程退出。文件系统任务要求各节点挂载相同路径，并看到一致的 inode、大小和修改时间；对象存储任务要求各 Worker 使用匹配的连接配置及凭证。当前已验证同一主机上的独立进程，物理多机及真实共享文件系统仍需部署验收。

## 构建和本地使用

需要 Rust 1.96 或更新版本。随包的 `bin/rustclone` 为本次构建的 macOS Apple Silicon 可执行文件，其他系统请自行构建。

```bash
cargo build --locked --release
./target/release/rustclone copy /absolute/source /absolute/destination --transfers 4
./target/release/rustclone sync /absolute/source /absolute/destination --dry-run
./target/release/rustclone check /absolute/source /absolute/destination
./target/release/rustclone list /absolute/source
./target/release/rustclone copy /absolute/source/file.bin /absolute/destination
./target/release/rustclone copyto /absolute/source/file.bin /absolute/destination/new-name.bin
./target/release/rustclone lsjson /absolute/source --recursive --files-only
./target/release/rustclone lsf /absolute/source --recursive --format sp
./target/release/rustclone size /absolute/source --json
./target/release/rustclone cat /absolute/source/file.bin --offset -16 --count 8
./target/release/rustclone hashsum SHA-256 /absolute/source --download
```

原生路径支持文件、目录和 `名称:前缀或对象键`。`copy` 保留目标额外文件，文件源拷贝到目标目录；`copyto` 在文件源场景指定完整目标文件名，目录源场景按 `copy` 处理。`sync` 在全部拷贝成功后删除额外文件；文件源只处理同名目标，不删除其他文件。`check` 默认先核对大小，再比较双方共有的后端哈希；没有可用哈希时只核对大小。`check --download` 读取两端内容并流式计算 SHA-256。目录源默认也检查额外目标文件，`--one-way` 可忽略这些文件。

v0.23 起，默认 copy/copyto/move/moveto/sync 按大小、修改时间和可用 MD5 决定是否传输。大小相同且时间在后端精度窗口内就跳过；时间不同时，MD5 相同则只修正目标时间，无共同哈希或逐对象哈希不可用则实际传输。实际传输继续完整读取并核对 SHA-256。**默认跳过可能保留内容不同、大小和时间相同的目标；move/moveto 仍会删除源文件。** 这是 Rclone 的默认比较语义，不是完整内容验证。

原生检查命令包括 `ls`、`lsf`、`lsjson`、`size`、`cat`、`hashsum`、`md5sum` 和 `sha1sum`。`lsf` 当前支持 `p/s/t/m` 格式；`lsjson` 支持递归、文件/目录筛选、`--stat`、`--hash-type`、`--no-modtime` 和 `--no-mimetype`。`--stat` 被筛选条件排除时返回 JSON `null`。v0.24 原生支持原版列出的 14 种哈希算法，输出名称与 v1.76.0 一致。默认读取后端已有哈希，`--download` 才下载计算；本地文件支持全部算法。`cat` 支持首尾截取、负偏移和字节数，并按照原版行为在每个文件之后追加 `--separator`。MIME 类型目前按文件名推断，未完整复刻原版各后端的 MIME 元数据。详细差距见 `COMPATIBILITY.md`。

`--dry-run` 读取并输出计划，不创建目标目录、不写入数据。拷贝、移动和普通检查拒绝源/目标包含关系、路径穿越和本地目录中的符号链接。SUM 检查允许清单位于目标目录内。

## 文件系统到文件系统的并发拷贝

v0.26 增加 `filecopy` 和 `filecopy-submit`，支持文件到指定文件、文件到目录及目录树拷贝。单机和多机使用同一套队列、租约、重试和逐文件执行逻辑，运行时不依赖 rsync、fpsync 或 Go。

```bash
# 单文件可以使用新的目标文件名；目录则对其中的多个文件并发执行。
./bin/rustclone filecopy /data/input.bin /backup/renamed.bin --jobs 4
./bin/rustclone filecopy /data/source/ /backup/ --jobs 8 \
  --batch-files 128 --batch-bytes 104857600 --db /var/lib/rustclone/files.db

# 终端会输出作业编号。保留数据库后，可在中断或失败后恢复。
./bin/rustclone filecopy --resume JOB_ID --db /var/lib/rustclone/files.db --jobs 8
./bin/rustclone filecopy /data/source/ /backup/ --dry-run
```

单机 `--jobs/-n`（也接受 `--transfers`）范围为 1–256，`--processes` 可启动 1–64 个独立进程。并发单位是完整文件；单个文件仍由一个任务处理，不跨线程或机器拆分。文件源遇到已有目录或以 `/` 结尾的目标时，保留源文件名；其他目标按完整文件名处理。目录源带末尾 `/` 时拷贝内容，不带时在目标中保留源目录名。`copy/copyto` 原有的 Rclone 路径语义保持原样。

目录筛选和比较选项沿用已实现的 Rclone 规则，包括 `--include/--exclude`、`--ignore-existing`、`--ignore-times`、`--checksum` 等。默认仍按大小、修改时间和可用 MD5 判断是否跳过，可能保留大小和时间相同而内容不同的目标。实际传输把数据写到目标目录的独立临时文件，核对大小和 SHA-256、再次检查源身份，保存文件权限和修改时间后再原子改名发布。成功传输的大小和 SHA-256 随逐文件结果保存。目标额外文件不删除。

调度参考 [fpsync 的队列与分组实现](https://github.com/martymac/fpart/blob/master/tools/fpsync)，使用文件数和字节数作为分组上限。每组最多 128 个文件、默认最多 100 MiB；超出字节上限的单个文件独占一组。队列会进一步缩小分组，给其他并发槽和机器保留任务。分组在一个事务内领取，每个文件保留独立令牌、完成记录和重试次数；等待执行的组员统一续租，失败恢复后重新组合未完成文件，已完成文件不重传。临时文件验证后提交的方式参考 [rsync receiver](https://github.com/RsyncProject/rsync/blob/v3.4.1/receiver.c)，具体路径规则见 [rsync 手册](https://download.samba.org/pub/rsync/rsync.1)。这是独立 Rust 实现，没有移植它们的源代码。

分布式部署在协调器上保存数据库，各 Worker 挂载相同的源、目标路径，例如 NFS、CephFS 或其他共享文件系统；各节点还需看到一致的 inode、大小和修改时间：

```bash
export RUSTCLONE_CLUSTER_TOKEN='replace-with-a-long-random-token'
# 协调器：数据库放在本机磁盘，目录需事先存在。
./bin/rustclone serve --listen 0.0.0.0:7878 --db /var/lib/rustclone/files.db
# 每台 Worker：--transfers 控制这台机器的并发槽数。
./bin/rustclone worker --coordinator http://coordinator-host:7878 --transfers 8
# 提交端：路径按协调器和 Worker 看到的位置填写。
./bin/rustclone filecopy-submit /mnt/source/ /mnt/destination/ \
  --batch-files 128 --batch-bytes 104857600 \
  --coordinator http://coordinator-host:7878
```

Worker 每个槽一次处理一个分组，组内逐文件执行；多台机器的槽数共同提供并行度。状态中的 `running` 包含已领取、仍在组内等待的文件，实际并行文件数由槽数决定。无需 SSH 自动拉起 rsync 进程，文件数据也不经过协调器。已有的 `status/retry/cancel` 管理命令可用于这些作业。单机持久化数据库也可在停止本地进程后交给 `serve` 管理，沿用同样的配置。

文件任务能力使用协议 18，流式提交和列表目录使用协议 19；Worker 声明 `X-Rustclone-File-Jobs: 1`。真实 v0.25 Worker 不会领取新文件任务，新客户端在提交前拒绝旧协调器。显式 `--atomic-scan` 的普通存储任务保留原有协议。批量领取仍走 `/v1/claim`，主租约后的组员位于 `prefetched` 字段；独立分组接口和续租接口分别为 `/v1/filecopy/claim`、`/v1/filecopy/heartbeat`。

`--db` 必须位于源、目标之外；省略时使用临时数据库，仅适合不需要恢复的运行。恢复使用已保存的范围、筛选和比较规则，可调整 `--jobs`，不能替换源、目标或批次参数。源身份发生变化时会失败，恢复前需要解决该变化；需要迁移新一轮数据时，先停止旧 Worker，使用 `cancel --workers-stopped` 释放旧作业，再重新提交。默认边扫描边执行；扫描中断时保留已复制数据，需取消旧作业并重新提交。`--atomic-scan` 保留扫描完成后统一发布的流程。

当前没有实现 rsync 的网络协议、滚动校验增量传输、稀疏写入、完整的 owner/ACL/xattr、硬链接关系和空目录元数据。符号链接及源目标重叠仍拒绝处理。进程被强杀时可能留下 `.rustclone-file-*` 临时文件；确认旧进程均已停止后再清理。分布式写入仍要求源稳定、目标独占，尚无存储端 fencing；本轮验证使用同一主机上的独立进程，不能代替物理多机与真实共享文件系统验收。

## 华为云 OBS

v0.25 增加 `kind = "obs"`，通过 OBS 的 S3-V4 兼容接口完成读取、上传、分片、删除、时间元数据和列表操作。请求使用 `UNSIGNED-PAYLOAD`，列表使用 V1，并处理分页及返回的 URL 编码。这些差异依据华为云的 [V4 签名说明](https://support.huaweicloud.com/obs_faq/obs_faq_0274.html)适配，不能把任意 S3 客户端默认配置直接视为 OBS 兼容。

配置见 `examples/obs.toml`。支持 AK/SK 和临时会话令牌；也能读取原版 INI 中 `type = s3`、`provider = HuaweiOBS` 的配置。TOML 中每个远端绑定一个桶，原版 INI 仍使用 `远端:桶名/前缀`。

```bash
export OBS_ACCESS_KEY_ID='your-access-key'
export OBS_SECRET_ACCESS_KEY='your-secret-key'
./bin/rustclone --config examples/obs.toml copy /absolute/source obs:backup/
./bin/rustclone --config examples/obs.toml check /absolute/source obs:backup/ --download
```

OBS 复用现有 MD5 和时间比较策略：分片 ETag 不作为完整对象 MD5；没有可用 MD5 时，显式 `--checksum` 按大小退回，`check --download` 才读取实际内容校验。分布式 OBS 任务使用提交协议 17，并要求 Worker 声明 `X-Rustclone-Obs: 1`。旧 Worker 不领取 OBS 任务；新客户端在提交前拒绝缺少 OBS 能力的旧协调器。当前验证使用独立验签网关和存储模拟服务，尚未用真实 OBS 账户验收。

## 根据桶清单迁移

v0.25 支持 S3、OSS、COS、BOS、OBS、TOS 常见的 JSON Manifest 和 CSV/CSV.gz 明细。只需指定 Manifest 的位置，程序会读取 `fileSchema`、发现全部明细文件并解析对象键，无需手工合并 CSV，也无需对源桶执行 LIST。源和目标的账户、端点及权限仍由配置指定；Manifest 不包含访问凭证。

```bash
# inventory: 指向存放清单的桶；Manifest 内的明细路径按该桶根目录解析。
./bin/rustclone --config examples/obs.toml copy obs:source-prefix/ /absolute/destination \
  --inventory-manifest inventory:path/to/manifest.json

# 同一个入口可提交到分布式调度器，明细只由协调器读取。
./bin/rustclone --config examples/obs.toml submit obs:source-prefix/ obs:destination-prefix/ \
  --inventory-manifest inventory:path/to/manifest.json \
  --coordinator http://coordinator-host:7878

# 下载后的清单可指定明细文件根目录，保留 Manifest 中引用的目录结构。
./bin/rustclone --config examples/obs.toml copy obs:source-prefix/ /absolute/destination \
  --inventory-manifest /absolute/export/path/to/manifest.json \
  --inventory-root /absolute/export
```

Manifest 可位于本地或已配置远端，包括另一个桶或账户。远端明细默认按桶根目录解析，本地明细默认按 Manifest 所在目录解析；`--inventory-root` 可覆盖这个位置。明细引用优先匹配原始文件名，不存在时再尝试解码，以兼容 OBS 的整体编码路径并保留其他厂商文件名中的字面 `%`。

| 清单来源 | 已适配的常见差异 | 格式说明 |
| --- | --- | --- |
| AWS S3 | `Bucket/Key`、`MD5checksum`、CSV.gz、可选 Manifest 校验文件 | [S3 Inventory](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory-location.html) |
| 阿里云 OSS | `Bucket/Key`、`MD5checksum`、CSV.gz | [OSS Inventory](https://www.alibabacloud.com/help/en/oss/user-guide/bucket-inventory) |
| 腾讯云 COS | `Appid/Bucket/Key`、桶名与 APPID、`md5Checksum` | [COS 清单](https://cloud.tencent.cn/document/product/436/33703) |
| 百度云 BOS | `etag`、`PutDate/CreateTime` 等列、普通 CSV | [BOS 清单](https://cloud.baidu.com/doc/BOS/s/7keb5k2xg) |
| 华为云 OBS | 编码后的明细路径、`inventoriedRecord`、普通 CSV | [OBS 清单](https://support.huaweicloud.com/intl/zh-cn/usermanual-obs/obs_03_0084.html) |
| 火山引擎 TOS | `BucketName/ObjKey`、`Key/Size/InventoriedRecord`、CSV.gz | [TOS 清单](https://docs.volcengine.com/docs/torch-object-storage/bucket-inventory?lang=zh) |

对象键解码一次，支持中文、空格和字面百分号。`Size/ETag/VersionId` 等可选列存在时，会与源对象当前 HEAD 结果核对；没有这些列时，仍读取当前对象属性并冻结快照。只迁移最新的非删除对象，跳过历史版本、删除标记和目录标记。明确版本号但缺少 `IsLatest` 的行会报错。过滤规则作用于解码、去掉源前缀后的路径；前缀外对象不参与迁移。

清单提供 `manifest.checksum`、明细 MD5、长度或记录数时，逐项核对；MD5 针对下载到的明细文件字节，压缩文件先验 MD5 再解压。明细文件使用磁盘暂存，CSV 逐行解析，任务每批最多 128 项落库；默认边解析边复制，后续报告验证失败会保留已复制目标并停止后续领取。显式 `--atomic-scan` 才在全部报告验证成功后统一发布，失败时不写入目标。协调器同时保存 Manifest SHA-256、明细文件数、总行数、选中数和跳过数。发布后 Worker 使用已冻结任务，Manifest 被删除也不改变迁移范围。

支持 `copy/move/sync/check` 及相应 `submit --mode`。**使用清单执行 sync 时，清单筛选后的对象集合就是源集合；目标中未列入的对象可能被删除。** check 默认也报告目标额外对象，可加 `--one-way`。move 沿用现有复制校验、比较跳过和源删除规则。

清单提交使用协议 17。协调器解析后生成普通对象任务，因此不涉及 OBS 的任务仍可由理解原有比较规则的旧 Worker 执行。规划对每个选中对象执行 HEAD，目前逐项执行；分布式提交避免把全部任务放入内存，但直接命令和 dry-run 仍会组装完整计划。CSV 单条记录及 Manifest 仍有各自的内存开销，明细占用临时磁盘空间。

当前不支持 Parquet/ORC、历史版本还原、HTTP 预签名 Manifest URL，也未覆盖各厂商全部可选字段和清单版本。源端身份过期会中止规划，不会自动把旧清单更新为另一批对象。六种清单格式验证通过，不代表这些厂商的所有 API、权限及加密配置均已通过真实账户验收。

## 默认传输比较和时间元数据

默认策略使用提交协议 15，Worker 必须声明 `X-Rustclone-Default-Comparison: 1`。比较规则和精度随任务保存。旧 Worker 不会领取新任务，新客户端也会在提交前拒绝不支持该规则的旧协调器；升级前已保存的任务继续沿用原来的完整读取比较。

本地文件支持纳秒；SFTP 和支持 MFMT 的 FTP 按秒比较。普通 WebDAV 没有可用修改时间时，默认退回大小比较。S3/TOS 读取 `mtime` 十进制秒，Azure/GCS 读取 RFC3339 时间，GCS 也支持 `goog-reserved-file-mtime`；无有效元数据时使用服务端时间。crypt 使用底层对象的时间，常规加密不声明共同内容哈希。

哈希相同且时间不同，本地只调整时间，S3 使用有条件的对象自复制，Azure 更新元数据，GCS 使用有条件的[服务端对象自复制](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/copy)，TOS 使用 TOS4 签名的 SetObjectMeta 请求。已有用户元数据会保留。TOS 使用 `REPLACE_NEW` 更新方式，依据[官方接口说明](https://docs.volcengine.com/docs/torch-object-storage/set-object-meta?lang=en)和[接口升级说明](https://docs.volcengine.com/docs/torch-object-storage/notice-on-upgrading-torch-object-storage-set-object-meta-api?lang=zh)实现；目前通过独立签名协议测试，尚无真实 TOS 账户验收。

普通上传携带逻辑时间；S3/TOS 大文件分片上传还保存源端可用 MD5，避免把分片 ETag 当作 MD5。分布式断点续传在发起上传时携带这些属性。带时间条件的默认传输筛选读取逻辑时间，但任务身份快照保留服务端时间，供变化检测使用。

尚未覆盖所有后端精度、服务端重命名、SFTP shell 哈希及全部供应商行为。大于 5 GiB 的 S3 时间修正当前退回实际传输。直接命令和 dry-run 仍会在内存中形成完整计划；大规模分批规划的验证只适用于分布式 submit。

## 哈希命令

`hashsum`、`md5sum`、`sha1sum` 默认请求后端哈希。S3/TOS 使用可用 MD5，Azure/GCS 使用系统 MD5，不会为不支持的算法自动下载内容。某个对象缺少 MD5 时输出按原版宽度补空格的空值；后端完全不支持该算法时，记录错误并继续其他对象，命令最终失败。

```bash
./bin/rustclone hashsum
./bin/rustclone hashsum SHA-512 /absolute/source
./bin/rustclone hashsum BLAKE3 tos:backup --download --base64 --output-file BLAKE3SUMS
./bin/rustclone md5sum tos:backup
printf 'example' | ./bin/rustclone hashsum quickxor -
./bin/rustclone hashsum sha512 /absolute/source --checkfile SHA512SUMS
```

支持 `md5`、`sha1`、`whirlpool`、`crc32`、`sha256`、`sha512`、`blake3`、`xxh3`、`xxh128`、`crc32c`、`dropbox`、`hidrive`、`mailru`、`quickxor` 及原版别名。省略路径或从管道读取 `-` 时计算标准输入；`--base64` 使用带填充的 URL 安全 Base64。`--output-file` 覆盖文件，标准输出保持为空。后台哈希请求用 `--checkers` 并行，下载计算用 `--transfers`，当前原生并行数范围为 1–256。

`--checkfile/-C` 调用 SUM 校验，默认把分类结果写到标准输出；此时 `--base64` 和 `--output-file` 不改变检查方式。`lsjson --hash` 默认只列后端支持且对象可用的哈希，`--hash-type` 可选算法；不支持或读取失败的值不输出。读取本地文件时，一次流式读取计算全部请求的算法。即使 crypt 关闭内容加密，也按原版保持对象哈希不可用；加 `--download` 可计算内容哈希。

新增 11 种算法的分布式 SUM 作业使用提交协议 16，并要求 `X-Rustclone-Extended-Hashes: 1`。MD5/SHA1/SHA256 保持协议 14。期望值随任务保存，Worker 不需要再次读取 SUM 文件；新客户端在提交前拒绝缺少相应能力的旧协调器，旧 Worker 仍能处理原有任务。

已用实际 Rclone 对照全部算法的分块边界、标准输入、输出文件、Base64 和 SUM 命令，并用稀疏文件验证 HiDrive 在 256 MiB 处的层级变化。仍未覆盖所有后端原生哈希、SFTP shell/disable-hash 选项、特殊 `none` 算法、交互终端路径和全部错误码。哈希命令仍会在内存中形成对象列表，不等同于分布式 submit 的分批规划。

## 文件检查

v0.20 补齐原生 `check` 的默认哈希选择、`--download` 和 `--one-way`。本地、S3/TOS、Azure Blob、GCS 之间使用 MD5；S3/TOS 读取可用的 ETag 或 MD5 元数据，Azure 使用 `Content-MD5`，GCS 使用 `md5Hash`。WebDAV、FTP/SFTP 和常规 crypt 当前没有原生共同哈希，默认只比较大小。要确认这些后端的实际内容，请加 `--download`。

```bash
./bin/rustclone check /absolute/source tos:backup
./bin/rustclone check /absolute/source tos:backup --download --one-way
./bin/rustclone submit /shared/source tos:backup --mode check --download --coordinator http://coordinator-host:7878
```

大小不一致时直接报错；`--size-only` 优先于 `--download`，不会读取内容。默认哈希读取并行进行，一端确认没有哈希时可取消另一端读取。检查不修改文件，也不受 `--ignore-existing`、`--ignore-times`、`--update`、`--checksum` 或修改时间窗口影响。显式配置的兼容桥接仍交给原版选择哈希。

直接检查会继续检查其余文件，最后一起返回错误。分布式检查把参数和后端哈希能力保存到计划及每个任务，分批扫描中的目标多余文件也会生成检查任务；某个文件失败后仍继续检查其他文件。v0.20 的提交使用协议 12；v0.21 的分类结果扩展见下节。Worker 必须声明 `X-Rustclone-Check: 1`；旧 Worker 无法领取新规则的任务。旧客户端的请求及已有任务没有新标记，继续按旧版完整读取规则执行。

SUM 清单支持范围见下节；原版错误码/统计输出、目录/文件同名冲突处理及目录列表中的哈希缓存仍待补齐。原生 SFTP 不执行远端 shell 取哈希。crypt 按当前原版行为不提供对象哈希，包括 `no_data_encryption=true`；需要哈希时使用 `--download`。真实云账户和物理多机测试仍待验收。这些限制不算作完整兼容。

## 检查报告

v0.21 增加原版的 `--combined`、`--match`、`--differ`、`--missing-on-src`、`--missing-on-dst`、`--error` 六种报告选项。文件路径按原样输出，每行一个；路径写成 `-` 时输出到标准输出，空字符串表示不生成该报告。报告文件会覆盖已有内容，检查发现差异时也会完整写出报告后再返回失败。直接 `check` 的并行检查数量使用 `--checkers`，默认 8。

```bash
./bin/rustclone check /absolute/source tos:backup --combined changes.txt --differ different.txt
./bin/rustclone check /absolute/source tos:backup --download --combined -
```

汇总报告的标记与原版一致：`= 路径` 表示匹配，`- 路径` 表示只在目标端存在，`+ 路径` 表示目标端缺失，`* 路径` 表示大小或内容不同，`! 路径` 表示读取或计算哈希失败。哈希不可用时按大小通过的文件也归入匹配。`--one-way` 不报告只在目标端存在的文件；`--size-only` 不检查同样大小的内容差异。

分布式检查把分类结果和错误说明一起存入队列。报告路径只由导出命令使用，不会下发给 Worker：

```bash
./bin/rustclone submit /shared/source tos:backup --mode check --download --coordinator http://coordinator-host:7878
./bin/rustclone status JOB_ID --wait --combined changes.txt --error unreadable.txt --coordinator http://coordinator-host:7878
```

检查作业完成后，`status` 才能导出。失败作业同样可以导出，其命令仍返回失败状态。报告使用标准输出时，状态 JSON 写入标准错误，避免混入文件清单。检查结果跨协调器重启保留，每页最多 256 条；导出先暂存完整结果，再打开输出文件。若导出期间有人重试作业，分页游标会失效，已有报告文件保持原样。重试只重新执行失败任务，保留已完成的匹配记录；需要从头重新检查时请提交新作业。

新检查提交使用协议 13，Worker 需要独立声明 `X-Rustclone-Check-Reports: 1`。v0.20 客户端和 Worker 仍可运行旧检查任务，但不能领取新任务。旧作业没有分类记录，无法事后生成分类报告，需要重新提交。分类结果导出接口为 `GET /v1/jobs/JOB_ID/checks?after=0`；后续请求携带返回的 `next` 作为 `after`，并携带同一 `generation`。未完成、已取消或没有分类记录的作业不能导出。

原生路径层仍拒绝文件名中的换行等控制字符，因而这类文件的检查和报告尚未达到原版兼容。精确的退出码、统计输出、目录列表哈希缓存仍待补齐。

## SUM 清单校验

v0.22 增加 `checksum HASH SUM文件 目标目录`，以及等价的 `check SUM文件 目标目录 --checkfile HASH`（短选项 `-C`）。v0.24 已扩展到前文列出的 14 种算法；清单可以是本地文件，也可以位于已配置的远端或 crypt 中。

```bash
./bin/rustclone checksum md5 /absolute/MD5SUMS tos:backup --combined changes.txt
./bin/rustclone check /absolute/SHA256SUMS tos:backup --checkfile sha256 --download
./bin/rustclone submit /absolute/MD5SUMS tos:backup --mode check --checkfile md5 --coordinator http://coordinator-host:7878
./bin/rustclone status JOB_ID --wait --combined changes.txt --coordinator http://coordinator-host:7878
```

清单每行使用 `哈希值  路径` 或 `哈希值 *路径`。哈希值不区分大小写，同一路径重复出现时保留第一条；文件名按 Unicode NFC 归一化。空行忽略，格式不正确的行按原版跳过并提示。CRLF、没有末尾换行以及原版的 4096 字节行片段规则均已与实际 Rclone 对照。清单中的文件名只是匹配键；例如 `../outside` 不会触发目标目录之外的读取，只会作为目标缺失项报告。

SUM 校验只比较哈希，`--size-only` 不会关闭哈希检查。`--one-way` 忽略目标中未列入清单的文件，但清单中缺失的文件仍报错。过滤规则作用于目标文件及缺失条目，不会把 SUM 输入文件本身过滤掉。六种检查报告均可使用，清单视为源，待校验的目录视为目标。

默认使用目标后端提供的哈希。本地支持上述 14 种算法；原生 S3/TOS、Azure、GCS 当前提供 MD5。若后端不支持所选算法，命令报错；加 `--download` 可直接读取并计算内容哈希，适用于 SFTP、WebDAV 和加密内容等情况。某个对象单独缺少 MD5 时，原版会把它记为匹配；要确认实际数据，请使用 `--download`。

分布式提交先完整读取 SUM 文件并核对其大小和对象标识，再分批解析、扫描目标和生成任务；全部成功后才发布。每个任务保存期望值，Worker 无需访问或再次下载 SUM 输入；发布后清单被移走不会改变任务基准。对缺失和内容不符的失败任务执行 `retry` 时，会重新读取目标当前状态，但继续使用原先保存的期望值。已完成的匹配任务保留。大规模清单推荐使用 `submit`；直接命令和 `--dry-run` 仍会组装完整计划。

MD5/SHA1/SHA256 SUM 提交继续使用协议 14；新增算法使用协议 16，并额外要求 Extended-Hashes 能力。所有 SUM Worker 都需独立声明 `X-Rustclone-Sum-Checks: 1`；旧 Worker 不能领取这些任务，普通检查的旧客户端行为保留。20 万条清单的暂存、缺失条目规划、清理和发布已做进程级内存测量与领取时机验证，记录的范围只适用于该测试。

仍未补齐特殊 `none` 算法、非 UTF-8 清单、完整的文件名控制字符编码，以及原版全部警告、统计和退出码。`checksum` 属于已实现子集，不能视为完整原生兼容。

## 传输比较选项

v0.15 增加 `--ignore-existing`、`--ignore-times`（`-I`）和 `--size-only`，可用于直接命令及 `submit`。拷贝和移动未设置时继续使用 SHA-256 比较；`check` 的默认规则见下节。三个选项组合时，拷贝和移动按 `ignore-existing`、`ignore-times`、`size-only` 的顺序判断；`check` 只使用 `size-only`，忽略另外两个选项。

```bash
./target/release/rustclone copy /absolute/source tos:backup --ignore-existing
./target/release/rustclone sync /absolute/source tos:backup --size-only --dry-run
./target/release/rustclone copy /absolute/source tos:backup -I
./target/release/rustclone submit /shared/source tos:backup --mode move --size-only --coordinator http://coordinator-host:7878
```

`--ignore-existing` 跳过已存在的目标；移动时也保留对应源文件。`--ignore-times` 强制重新传输，即使目标内容相同。`--size-only` 在大小相同时跳过数据读取和写入，`check` 也只核对大小。**移动使用 `--size-only` 时，大小相同就会保留目标并删除源，即使两边内容不同。** 该行为与原版一致，不提供内容一致性保证。真正发生传输的文件仍做完整 SHA-256 校验。

同步的额外文件删除仍按过滤规则执行，并等待全部复制阶段任务成功；上述选项不会关闭该删除阶段。布尔选项支持 `=false`、`=0` 等原版写法，重复设置以最后一次为准；不带值表示启用。

分布式提交把选项固化在计划和每个对象任务中。协调器必须声明提交协议 7，Worker 必须声明 `X-Rustclone-Transfer: 1` 能力；旧 Worker 不会领取这些任务。Worker 无需再次填写选项，运行 `serve` 或 `worker` 时也不能设置生效的传输比较选项。移动的大小比较记录与 SHA-256 校验记录分开存储；删除前再次核对源、目标的大小、修改时间以及后端提供的 ETag/版本。记录跨重启和重领保留，但无法发现后端元数据没有体现的内容变化。

状态中的 `skipped` 统计被当前默认或显式比较规则跳过的数据传输任务，仍计入 `done`；旧任务保留的 SHA-256 比较跳过不计入这一项。移动提交返回的任务数按每个源最多两个阶段估算；忽略已存在目标时不会生成源删除任务，最终任务数可能较少。已有 S3/TOS 续传记录的任务若本次执行判定可以跳过，会先中止未完成上传并清除记录。

这些明确指定的比较方式按原有规则执行；v0.23 的默认比较使用独立协议，见“默认传输比较和时间元数据”。按时间更新、checksum 和时间窗口见下文。

## 按时间更新

v0.16 增加 `--update`（`-u`），用于 copy、copyto、move、moveto、sync 及对应的分布式提交。它位于 `--ignore-existing` 和 `--ignore-times` 之后判断：目标不存在则复制；目标较新则保留目标；时间落在精度窗口内则比较大小。`check` 忽略 `--update`，按其默认 MD5/大小退回或显式 `--download`、`--size-only` 规则检查。

```bash
./target/release/rustclone copy /absolute/source tos:backup --update
./target/release/rustclone submit /shared/source tos:backup --mode move -u --coordinator http://coordinator-host:7878
```

**移动使用 `--update` 时，被跳过的源文件仍会删除，包括目标较新但大小、内容不同的情况。** 只有同时生效的 `--ignore-existing` 会保留这类源文件。这与原版一致；执行前可先查看 dry-run。

源较新时，有共同哈希的路径继续做内容比较；没有共同哈希则重新传输。叠加 `--size-only` 时，大小相同可跳过。实际传输仍做完整 SHA-256 校验。本地普通目标在更新后保留源修改时间，已存在且哈希相同的较旧本地目标也会修正修改时间；该时间修正目前只适用于 `--update` 的普通本地目标。

计划保存比较精度和是否有共同哈希。原生本地、S3/TOS、Azure、GCS 当前使用 1 ns 的比较窗口；FTP、SFTP、WebDAV 使用 1 秒。crypt 沿用底层精度，但不声明文件内容哈希。显式兼容桥从原版的 backend features 读取精度和哈希集合；不支持修改时间的后端按原版更新规则使用 1 秒窗口。`--modify-window` 见下节；全部本地文件系统精度探测，以及各云后端自定义修改时间元数据和逐对象哈希可用性的完整语义仍待补齐。原生云端判断依据目前适配层返回的时间，可能与原版上传时写入的自定义时间不同。

更新任务要求协调器声明提交协议 8，Worker 同时声明 `X-Rustclone-Transfer: 1` 和 `X-Rustclone-Update: 1`。旧 Worker 可继续处理原有任务，但不会领取更新任务；不生效的 `--update=false` 不要求新协议。协调器负责计算并固化比较设置，客户端不能自行注入这些设置。有未完成的更新任务时，不要降级协调器或用旧版程序操作任务数据库。较新目标、同时间同大小目标各有独立的比较记录，删除源前核对持久化快照；这些记录不证明两边内容相同。`skipped` 同样统计这类跳过的数据传输任务。

## 校验和与时间窗口

v0.17 增加 `--checksum`（`-c`）和 `--modify-window`，可用于直接传输及分布式提交。

```bash
./target/release/rustclone copy /absolute/source tos:backup --checksum
./target/release/rustclone move /absolute/source /absolute/target --modify-window 2s --dry-run
./target/release/rustclone submit /shared/source tos:backup --mode sync --update --checksum --modify-window 2s --coordinator http://coordinator-host:7878
```

`--checksum` 按大小和可用哈希决定是否传输，忽略修改时间。**双方没有共同哈希时，按原版规则退回大小比较，不核对内容；移动仍会删除被跳过的源文件。** crypt 不声明内容哈希，因此也遵循这个退回规则。默认传输先比较时间；显式 `--checksum` 忽略时间，使用其单独固化的哈希与退回规则。

本地/S3/TOS 路径的服务端 MD5 读取见下节；Azure/GCS 的支持见下文；部分兼容路径尚未完整改用各后端保存的原版哈希。因此读取流量、哈希碰撞以及逐对象哈希缺失/错误的行为仍有差距。服务端没有提供可用哈希的全部情况尚未逐项移植，不能把后端声明支持某种哈希等同于每个对象都可用。

`--modify-window 2s` 以双方时间差严格小于有效窗口为“时间相同”，大小也相同即可跳过。窗口取指定值和后端时间精度的较大者。不支持修改时间的后端（例如普通 WebDAV）单独使用窗口选项时按大小判断，忽略时间差；叠加 update 时仍按原版使用 1 秒窗口判断较新或较旧。零值或负值不会降低后端精度。接受普通时长 `ns/us/µs/μs/ms/s/m/h`、小数和组合，如 `1m30s`；支持带符号纳秒的完整范围，重复设置以最后一次为准。与原版这个选项一样，不接受 `d/w/M/y`、日期、科学计数或 `off`。

组合规则与原版对照：`--ignore-existing` 优先，随后是 `--ignore-times`。`--update` 遇到较新目标仍跳过；时间落在窗口内时，未启用 checksum 就按大小比较，启用 checksum 则比较哈希或在无共同哈希时退回大小。源较新时，`--size-only` 可以先按大小跳过。单独组合 checksum 与 size-only 时，size-only 优先。`check` 的独立规则见“文件检查”；默认使用共有 MD5/大小退回，`--download` 才完整读取内容。

普通本地目标的实际传输会保留源时间；窗口之外且内容相同的非 checksum 比较会修正目标时间。checksum 判断内容相同而跳过时保留目标原有时间。上述显式选项仍使用其先前固化的规则。默认传输现已接入本地、SFTP/FTP、S3/TOS、Azure/GCS 和 crypt 底层修改时间；全部供应商时间格式和选项仍未完成。

窗口任务保存窗口、共同哈希能力和比较记录，要求提交协议 9；本版 checksum 的服务端哈希任务使用下节的协议 10。Worker 需为窗口任务声明 `X-Rustclone-Comparison: 1` 和已有传输能力；包含 update 时还需更新能力。旧 Worker 可以继续处理它们理解的任务，但不会领取新比较任务。有未完成任务时不要降级协调器或使用旧版程序操作数据库。窗口匹配、不支持修改时间和无共同哈希退回各有独立记录，重启及重领后仍核对记录；记录只证明比较条件成立，不证明内容相同。

## 读取 S3/TOS 服务端 MD5

v0.18 的 `--checksum` 在本地、S3、TOS S3 接口及 TOS 原生协议之间使用 MD5 比较。本地文件流式计算 MD5；云端通过 HEAD 读取符合格式的 32 位十六进制 ETag，或 Rclone 的 Base64 `md5chksum` 元数据。合法的这项元数据按原版 HEAD 行为覆盖 ETag，非法值则保留 ETag 判断。分片 ETag 本身不能当作完整文件 MD5。

哈希相同即可跳过传输，无需下载云端对象。某个对象没有可用 MD5 时，按原版 checksum 规则退回大小比较；源对象没有哈希时，也不再读取目标哈希。**这种退回可能保留内容不同的目标；移动仍会删除源文件。** 实际发生传输的文件继续做完整 SHA-256 校验。Azure、GCS 的后续支持见下节；部分兼容桥仍保留先前的读取比较流程。

移动把 MD5 匹配或缺失的记录与 SHA-256 复制记录分开保存，记录算法、已读取的哈希、未读取目标哈希的情况和目标快照。全部复制阶段任务成功后，删除阶段再次核对快照及原记录中的哈希；即使 ETag、大小和时间没有变化，只要可用哈希值改变，也会保留尚未删除的源文件。重试继续使用原记录，不能把改变后的值自动认作已验证副本。MD5 记录不提供 SHA-256 的内容保证，也不能替代存储端写入隔离。

v0.18 的 checksum 提交使用协议 10；本版扩展规则使用下节的协议 11。协议 10 的 Worker 需声明 `X-Rustclone-Stored-Hashes: 1` 及已有的比较/传输能力。旧客户端以协议 9 提交的 checksum 任务和升级前的持久化任务沿用原执行规则；当前 Worker 可以处理这些任务。旧 Worker 不会领取新的服务端哈希任务。升级前停用旧协调器，有此类任务时不要降级数据库使用方。

本地元数据查询同时改为只读取文件属性，不要求打开文件内容；返回的 inode、微秒时间和大小 ETag 与当前 object_store 适配一致。需要实际读取内容或计算本地 MD5 时，仍需相应读取权限。已对照纳秒及 Unix 纪元之前的时间，以及原版面对不可读目标的 checksum 跳过行为。

这轮用独立 S3 服务拒绝全部对象 GET，验证 MD5 匹配、对象缺少 MD5、版本化移动和完成回报丢失后的恢复；TOS 原生另用独立签名及 HTTP 传输验证 HEAD 元数据。真实云端、SSE/全部供应商的 ETag 语义仍待验收。当前会重新读取 HEAD；目录列表与 HEAD 中的哈希信息冲突时，尚未完整复刻原版的缓存选择方式。

## Azure/GCS 服务端 MD5

v0.19 把 `--checksum` 的服务端哈希读取扩展到 Azure Blob 和 GCS。Azure 使用 HEAD 返回的 `Content-MD5`；GCS 使用对象 JSON 元数据中的 `md5Hash`。两者都不把 ETag 或用户自定义的 `md5chksum` 属性当作系统 MD5；本地、S3/TOS 与这两个后端之间也可以比较 MD5。

系统哈希相同或按原版规则退回大小比较时，无需读取对象内容。Azure 的无效 Base64 MD5 会报错；GCS 无效 Base64 则按原版作为哈希不可用处理。缺失哈希仍可能让移动保留内容不同的目标并删除源文件。实际传输继续保留完整 SHA-256 校验。当前对解码后长度不符合 MD5 的异常响应会报错，尚未逐项复刻所有异常服务端响应的处理。

这些任务使用提交协议 11，Worker 还需声明 `X-Rustclone-Cloud-Hashes: 1`。任务和 MD5 记录保存这份规则；升级前的任务、协议 10 的旧客户端请求继续沿用先前的范围，Azure/GCS 不会在换 Worker 后自动从 SHA-256 流程切换为 MD5。旧 Worker 可继续执行它理解的任务，但不会领取新规则任务。有未完成任务时不要降级协调器或使用旧版程序操作数据库。

独立 Azurite、GCS 模拟服务及原版 Rclone 对照覆盖本地与云端、Azure 与 GCS 之间的比较，测试在跳过传输时禁止对象数据 GET。两个后端都验证了完成回报丢失、Worker 被杀、协调器重启和 MD5 变化后保留源文件；恢复正确哈希后重试仍使用原记录。模拟服务的元数据响应会被有意修改来验证这些边界，这不能代替真实云端验收。

目前仍会重新读取对象元数据；默认比较已接入上述 MD5 和常用时间元数据，目录列表中的哈希缓存、其他哈希、全部供应商时间格式和选项仍待补齐。

## 移动文件

v0.8 增加原生 `move` 和 `moveto`。`move` 把选中的文件移到目标目录，保留目标额外文件；文件源保留原名。`moveto` 可指定完整目标文件名，目录源按 `move` 处理。过滤规则只决定要移动哪些源文件，被排除的源文件保持原样。

```bash
./target/release/rustclone move /absolute/source /absolute/target --include '*.txt' --dry-run
./target/release/rustclone moveto /absolute/source/file.bin tos:backup/new-name.bin
./target/release/rustclone submit /shared/source tos:backup --mode move --coordinator http://coordinator-host:7878
./target/release/rustclone submit /shared/source/file.bin tos:backup/new-name.bin --mode moveto --coordinator http://coordinator-host:7878
```

移动分两阶段执行。先完成所有选中对象的复制或比较，分别保存 SHA-256 复制记录或比较记录；全部复制阶段任务成功后才开始删除源文件。实际复制的对象在删除前再次核对源快照及两端内容；跳过对象核对当时保存的快照、逻辑时间及已比较的哈希。默认与显式选项的跳过和删除规则见上节；大小和时间匹配的比较记录不保证内容相同。任一复制失败都会阻止整个任务进入源删除阶段；删除阶段发生故障时，可能已有部分源文件删除，已验证的目标副本会保留。

分布式任务把复制校验记录或显式比较记录写入 SQLite，并在同一事务内生成对应的源删除任务；`--ignore-existing` 跳过的文件不生成删除任务。协调器重启、租约重领或完成回报丢失后，Worker 都沿用该记录。若源已删除，重领任务仍须确认目标与记录相符；若源或目标被修改，则任务失败，保留尚未删除的源。`retry` 继续使用原记录，不会把修改后的内容自动认作已验证副本。

协调器为移动任务同时保留源和目标范围。其他队列任务不能读写它正在移动的源目录；普通拷贝任务之间仍可共享只读源。提交返回的任务数包含复制和源删除两个阶段；状态中的删除任务在复制校验成功后创建，计数可能随阶段推进增加。直接执行时只显示移动的文件数。

普通任务继续接受协议 2 Worker；移动任务只分配给协议 3/4 Worker，提交端需先确认协调器支持移动提交协议 4。旧协调器不会收到移动请求。当前 Worker 在支持续传的协调器上使用协议 4，否则协商协议 3；建议与升级后的协调器一起部署。旧 SQLite 数据库启动时自动添加校验记录列，既有任务保留；升级前先停止旧协调器和 Worker，再用同一数据库启动新版本。不要在仍有移动任务时降级数据库使用方。

当前使用逐对象复制、校验和删除，尚未利用服务端重命名来省去传输，也不移除或保留所有空目录。与原版的目录整体移动、逐文件删除时机、时间戳和元数据仍有差别；`--delete-empty-src-dirs`、`--create-empty-src-dirs` 等选项尚未实现。实际发生复制的移动任务会读取源和目标做校验，云端流量需计入评估。按大小和时间跳过时核对元数据；按 MD5 跳过时也复核当时使用的哈希。源和目标在任务期间仍须保持稳定、由本任务独占；应使用一致的物理路径定义源和目标，避免同一存储通过不同挂载或主机别名同时出现。这套校验记录不提供跨整个目录的事务，也不能替代存储端的分布式写入隔离。原版语义参见 [move](https://rclone.org/commands/rclone_move/) 和 [moveto](https://rclone.org/commands/rclone_moveto/)。

## 直接读取 Rclone 配置

v0.6 起，原生命令可以直接读取已有的 Rclone INI 配置。使用 `--config /absolute/rclone.conf` 指定文件，也可设置 `RCLONE_CONFIG`；显式 `--config` 优先。原有 TOML 配置继续支持，按内容识别。`--config ''` 和 `/dev/null` 表示空配置。当前尚不自动搜索用户目录中的默认配置，也不支持只靠环境变量创建未在文件中声明的远端。

```bash
./target/release/rustclone --config examples/rclone.conf listremotes
./target/release/rustclone --config /absolute/rclone.conf copy /absolute/source cloud:existing-bucket/backup
./target/release/rustclone --config /absolute/rclone.conf check /absolute/source cloud:existing-bucket/backup
```

原生 INI 适配覆盖 `local`、`alias`、`s3`、`webdav`、`ftp`、`sftp`、`azureblob`、`google cloud storage` 和 `crypt` 的连接选项子集。S3 沿用 `名称:Bucket/前缀` 路径，一个配置可访问多个 Bucket；Bucket 必须已存在，暂不支持列出或创建 Bucket。TOS 的 S3 兼容地址也可放进该配置；TOS 原生协议继续使用下文的 TOML 配置。`listremotes` 当前提供基本名称列表，保留 INI 声明顺序，尚未实现原版全部展示选项。

WebDAV/FTP/SFTP 的 `pass` 可直接使用原版生成的 obscured 值，S3 密钥按原版格式读取。对于原版加密配置，节点设置 `RCLONE_CONFIG_PASS` 后可在内存中解密；已用原版生成的文件验证，程序不会改写配置文件。当前不支持密码交互、`--password-command`、配置写入或用户 OAuth 登录/刷新。obscured 值本身可还原，不能当作密文保护。

支持远端级 `RCLONE_CONFIG_名称_选项` 和后端级 `RCLONE_后端_选项` 覆盖；优先级已用 v1.76.0 对照，包括后端环境变量与远端变量冲突的情况。非空且尚未实现的配置选项会使该远端拒绝原生执行，不会悄悄切换到 Go。需要使用这些选项时，显式走后文的 `compat` 或桥接入口。

FTP 的 INI 配置目前要求明确设置 `encoding = None` 或 `Raw`，因为原版默认的文件名转换尚未移植；S3/WebDAV/SFTP 的自定义转换也只接受这两项。原生路径仍要求有效 UTF-8，完整文件名编码、全部高级参数、INI 默认段继承和内联连接字符串尚未兼容。示例见 `examples/rclone.conf`。

INI 密钥、密码及解密内容不进入配置序列化或任务数据库。协调器和 Worker 启动时分别读取配置；连接定义需一致，密码或密钥轮换后应重启相关进程。用户名变化会改变连接指纹，单独轮换密码或密钥不会；凭证必须仍指向相同物理账号和存储路径。

## 文件过滤

原生 copy、copyto、move、moveto、sync、check 和检查命令共用过滤规则。支持 `--include`、`--exclude`、`--filter/-f` 及对应的 `--include-from`、`--exclude-from`、`--filter-from`，也支持 `--files-from`、`--files-from-raw`、`--files-from0`、`--min-size`、`--max-size`、`--max-depth`、`--ignore-case`、`--min-age`、`--max-age`、`--hash-filter`。

```bash
./target/release/rustclone copy /absolute/source /absolute/destination --exclude '*.tmp'
./target/release/rustclone sync /absolute/source /absolute/destination --filter-from examples/filter.rules --dry-run
./target/release/rustclone lsjson /absolute/source --recursive --include '*.txt' --max-depth 2
./target/release/rustclone ls /absolute/source --min-age 2d --max-age 30d
./target/release/rustclone submit /shared/source tos:backup --hash-filter 1/3 --max-age 7d --coordinator http://coordinator-host:7878
./target/release/rustclone submit /shared/source tos:backup --mode sync --files-from /absolute/selected.txt --coordinator http://coordinator-host:7878
```

规则按首个匹配结果决定是否保留；`+ 模式` 表示包含，`- 模式` 表示排除，`!` 清空此前规则。`--include` 会在末尾补充排除其余文件的规则；复杂的顺序关系建议统一使用 `--filter`。模式支持 `*`、`**`、`?`、字符组、嵌套花括号、根路径 `/` 和常用 `{{正则表达式}}`。目录规则和文件规则分别处理；例如 `- cache/` 会排除整个目录树。

`--files-from` 使用精确的相对文件名，忽略首尾空白及以 `#`、`;` 开头的注释行。`--files-from-raw` 保留空白和注释字符，`--files-from0` 使用 NUL 分隔。文件清单可组合使用，但不能再叠加仍然生效的模式、大小、时间或哈希过滤。规则文件和清单文件可用 `-` 从标准输入读取。直接指定单个源文件时，按原版行为拒绝文件过滤规则；请改用父目录加过滤规则。

大小单位按二进制计算，`1K`、`1KiB` 表示 1024 字节，`1B` 表示一个字节；不带单位的数字按 KiB 处理，`off` 关闭该大小限制。`--max-depth 1` 只处理顶层文件，0 或负值不限深度。

`--min-age 2d` 选择至少两天前修改的文件，`--max-age 2d` 选择最近两天修改的文件。支持秒数、`ns/us/µs/ms/s/m/h/d/w/M/y`、小数、负值和 `1d12h` 等组合；`M` 按 30 天、`y` 按 365 天计算，`off` 关闭限制。也可填写 RFC3339 或 `YYYY-MM-DD`、`YYYY-MM-DD HH:MM:SS`、`YYYY-MM-DDTHH:MM:SS`。无时区的日期按提交进程本地时区解释，目录不受文件时间过滤影响。筛选依据后端返回的修改时间，尚不包含全部后端自定义时间戳选项。

`--hash-filter K/N` 按相对路径稳定分片。与原版一样，路径先做 Unicode NFC 和简单小写转换，再取 MD5 前八字节的小端整数，对 `N` 取余；`K` 也对 `N` 取余。`0/3`、`1/3`、`2/3` 共同覆盖全部文件，互不重复；`@/3` 在本次命令开始时随机选择一个分片。分片可与时间、模式、大小规则组合。它只决定文件范围；同一目标前缀的并行任务仍受现有占用检查约束，尚未支持按分片豁免整段前缀的占用。

sync 默认保留被排除的目标文件。显式添加 `--delete-excluded` 才会把这些文件纳入删除范围，删除阶段仍等待全部拷贝成功，也受遍历深度限制。建议先查看 `--dry-run` 中的任务和过滤内容，再执行删除。

分布式任务由提交端读取规则文件，把展开后的内容发给协调器。协调器保存过滤配置和选定的对象清单；重启、重试和 Worker 续领都沿用该清单，后续修改本机规则文件不会改变已提交任务。普通过滤先核对提交协议 3；时间或哈希过滤要求协调器明确支持提交协议 5，包含这类规则的移动也使用协议 5。提交端把相对时间换成固定的 UTC 边界，把随机分片换成确定编号，再发给协调器。旧协调器不会收到无法理解的任务。普通任务兼容协议 2 Worker，移动任务至少使用协议 3；已有续传记录的任务要求协议 4。Worker 执行已固化的对象任务，无需规则文件。

当前过滤先读取对象清单再筛选，尚未像原版一样按规则提前裁剪所有后端的遍历。规则和文件名要求 UTF-8；原生路径限制继续适用。元数据、`--exclude-if-present` 等过滤选项尚未实现，时间解析与全部异常边界的兼容也未穷尽，少数正则语法（例如字符组中的双连字符）会明确报错。过滤提交请求受现有 64 KiB HTTP 请求上限约束，尚未支持流式上传海量文件清单。语义基准见 [Rclone 过滤说明](https://rclone.org/filtering/)；实际对照固定为随包记录的 v1.76.0。

## TOS 接入

原生协议使用 `examples/tos-native.toml`，已有 S3 兼容接入继续使用 `examples/tos.toml`。修改 Bucket、地域和域名；密钥从环境读取，不写入任务数据库。

```bash
export TOS_ACCESS_KEY_ID='your-access-key'
export TOS_SECRET_ACCESS_KEY='your-secret-key'
# 使用临时凭证时，在配置中启用 session_token_env，并设置对应环境变量。
./target/release/rustclone --config examples/tos-native.toml copy /absolute/source tos:backup
./target/release/rustclone --config examples/tos-native.toml check /absolute/source tos:backup
./target/release/rustclone --config examples/tos-native.toml copy tos:backup /absolute/restore
```

`kind = "tos-native"` 使用 Rust OpenDAL 的 TOS 适配和 TOS4-HMAC-SHA256 签名，基础域名为 `https://tos-cn-beijing.volces.com`。支持环境变量凭证、临时凭证、分页、版本读取及分片上传；普通传输不调用 Go 程序。使用原生协议时，配置段放在 `[services.名称]`。

`[remotes.名称]` 下的 `kind = "tos"` 继续通过 S3 兼容接口接入，使用 AWS V4 签名，基础域名为 `https://tos-s3-cn-beijing.volces.com`。两种配置都不填写 Bucket 主机前缀，代码会自动添加。内网可使用相应地域的 `ivolces.com`。两种协议的域名不能混用；同地域、同 Bucket 的两种接入及内外网地址会被视为同一存储，防止重叠拷贝。

原生协议通过注入 HTTP 传输的契约测试，并用独立 HMAC 实现核对请求签名。S3 兼容协议通过模拟服务验证。**真实 TOS 的账号权限、服务端行为和跨网络传输仍待实测。** 适配参考 [OpenDAL TOS 文档](https://opendal.apache.org/docs/rust/opendal_service_tos/)；S3 接入参见 [TOS 官方说明](https://docs.volcengine.com/docs/torch-object-storage/accessing-tos-using-awss-3-sdk?lang=zh)。

## WebDAV 接入

编辑 `examples/webdav.toml` 的地址和认证环境变量名。支持 Basic、Bearer 或匿名访问；默认要求 HTTPS，开发环境可显式启用 `allow_http`。

```bash
export WEBDAV_USERNAME='your-user'
export WEBDAV_PASSWORD='your-password'
./target/release/rustclone --config examples/webdav.toml copy /absolute/source dav:backup
./target/release/rustclone --config examples/webdav.toml check /absolute/source dav:backup
```

服务需支持 PROPFIND、MKCOL、GET、PUT、MOVE 和 DELETE。上传先写同目录临时对象，再用 MOVE 发布；大文件先缓存在本机临时目录，随后流式上传。每个并发大文件需要相应大小的临时磁盘空间，可通过 `TMPDIR` 选择磁盘。进程被强制结束可能留下 `.rustclone-upload-UUID.partial`；确认旧 Worker 已停止后再清理。该命名格式由工具保留，不可用作目标文件名。

WebDAV 读写使用 Rust HTTP 实现，保留文件和目录名的首尾空格，并转义保留字符及 XML 内容。独立服务与两个 Worker 的测试覆盖认证、特殊文件名、范围读取、空目录展示及失败时保留目标。WsgiDAV 4.4.1 的 MOVE 会错误截断含分号的目标名，该服务器上的分号文件仅验证了读取；上传发布仍受服务器正确实现 MOVE 的约束。不同服务商的扩展属性、ACL 和全部元数据语义尚未对齐；目录时间可能为合成值，拷贝仍不保证保留空目录。嵌套的 WebDAV 地址会合并路径检查重叠，节点配置需指向同一物理存储。

## FTP 与 FTPS 接入

使用 `examples/ftp.toml` 配置服务器地址和认证环境变量。`ftps://` 表示显式 TLS（AUTH TLS），默认端口为 21，控制连接和数据连接均加密。证书链与主机名都要通过验证；可使用系统信任的证书，也可由部署环境通过 `SSL_CERT_FILE`、`SSL_CERT_DIR` 提供信任根。

```bash
export FTP_USERNAME='your-user'
export FTP_PASSWORD='your-password'
./target/release/rustclone --config examples/ftp.toml copy /absolute/source ftp:backup
./target/release/rustclone --config examples/ftp.toml check /absolute/source ftp:backup
```

普通 FTP 需要 `ftp://` 地址及 `allow_plaintext = true`。当前使用被动数据连接；读取和扫描不会创建目录。上传先写 `.rustclone-upload-UUID.partial`，成功后通过 RNFR/RNTO 发布，覆盖时不先删除原目标。服务必须允许重命名覆盖；若拒绝，任务失败并保留原目标。大文件先缓存在本机临时目录，磁盘空间和临时文件清理要求与 WebDAV 相同。

优先使用 MLSD/MLST 读取目录和元数据；服务器明确不支持时，回退到 LIST，并用 MDTM 获取文件的 UTC 时间。已验证独立 FTP、带证书验证的 FTPS，以及禁用 MLSD/MLST 的服务器。LIST 依赖服务器输出格式，目前支持协议库可解析的 Unix/DOS 格式，未覆盖所有厂商变体。FTP 当前不支持隐式 TLS、主动模式、服务端复制、条件写入、版本读取或对象属性。发现明确标为符号链接的条目会报错；远端账号应限制在任务可访问的目录内。

配置地址中的路径与 `ftp:前缀` 合并使用，例如地址为 `ftps://host/backups`，`ftp:daily` 对应 `/backups/daily`。原生适配保留服务端允许的原始名称；混合桥接任务会关闭原版的额外文件名编码，以读取相同文件。同一主机、端口上的目录按同一存储检查重叠，即使认证环境变量名不同。

## SFTP 接入

使用 `examples/sftp.toml` 配置 SSH 地址、用户名和认证方式。整个传输由 Rust 的 Russh 与 russh-sftp 执行，不启动系统 ssh、sftp 或 Go 程序。支持密码、私钥文件、环境变量中的私钥，以及加密私钥的口令。

```bash
export SFTP_USERNAME='your-user'
export SFTP_PASSWORD='your-password'
./target/release/rustclone --config examples/sftp.toml copy /absolute/source ssh:backup
./target/release/rustclone --config examples/sftp.toml check /absolute/source ssh:backup
```

必须提供已核验的 `known_hosts_file` 或 `host_keys`，主机密钥校验通过后才会发送认证请求。支持精确主机名、端口及 hashed known_hosts；`known_hosts_file` 优先于固定公钥列表。当前不自动信任新主机，也不支持主机证书、通配符或包含 `@revoked`、`@cert-authority` 标记的文件；带标记的文件会被拒绝，不会忽略撤销记录。请使用适合当前主机的专用文件。认证文件路径暂需填写展开后的路径。

TOML 的 `home_relative = true` 表示路径以 SSH 用户主目录为起点；默认 false 表示以服务器根目录为起点。地址中的目录作为基础目录拼入。显式写成 `ssh:/absolute/path` 时直接使用绝对路径。INI 的 `sftp` 远端沿用原版行为：`ssh:path` 相对主目录，`ssh:/path` 为绝对路径；需显式填写 `user`。支持 `pass`、`key_file`、转义换行的 `key_pem`、`key_file_pass`、`known_hosts_file` 和 `host_keys` 等连接选项子集。口令沿用原版 obscured 格式。原生哈希始终下载计算，`shell_type` 只接受空值或 `none`，不执行远程 shell 命令。

规划任务时会读取现有祖先目录，将 SFTP 路径转换成服务器上的绝对路径，并随任务保存。主目录、绝对路径及别名之间据此检查重叠；协调器重启或任务重领后继续使用同一路径。节点仍需连接同一账号和文件系统，主目录及远端目录映射在任务期间应保持稳定。主机别名、不同端口或不同服务器映射到同一物理目录的情况仍需由部署方避免重叠。

上传先缓存在本机临时文件，再写远端同目录的独占临时文件，写入确认并关闭后发布。支持 `posix-rename@openssh.com` 的服务器可原子替换已有目标；未提供扩展时使用标准 RENAME，若服务器拒绝覆盖则任务失败并保留旧目标，不会先删旧文件。断线后从对象开头重试；强制终止可能留下 `.rustclone-upload-UUID.partial`。临时磁盘空间及清理要求与 FTP 相同。

已验证独立 SSH 服务上的认证、特殊文件名、字节范围、首尾空格、空目录展示、覆盖截断、异常 EOF、断线重试、协调器重启及两个 Worker。符号链接和特殊文件会被拒绝。尚不支持 SSH agent、跳板机、代理、SSH 配置文件、交互认证、服务端复制、条件写入、版本和完整元数据保留；本机临时 OpenSSH 10.5p1 服务已通过 Ed25519、加密 RSA、发布和两个 Worker 场景；物理多机与其他服务商环境仍待验收。

实现所用接口参见 [Russh SSH 客户端](https://docs.rs/russh/0.65.2/russh/client/index.html) 和 [russh-sftp](https://docs.rs/russh-sftp/3.0.1/russh_sftp/)。

## Crypt 加密远端

v0.14 增加 Rust 原生 `crypt`，可以读取原版 Rclone 加密的文件，也可写出供原版读取的数据。支持 `standard`、`off`、`obfuscate` 三种文件名模式，`base32`、`base64`、`base32768` 编码，以及目录名加密开关、自定义后缀、仅加密文件名和 `strict_names`。文件名加密与内容加密分别处理；`obfuscate` 只混淆文件名，`no_data_encryption=true` 则明确关闭内容加密。

```bash
export CRYPT_PASSWORD='your-passphrase'
export CRYPT_SALT='your-second-passphrase'
./target/release/rustclone --config examples/crypt.toml copy /absolute/source vault:backup
./target/release/rustclone --config examples/crypt.toml copy vault:backup /absolute/restored
./target/release/rustclone --config examples/crypt.toml check /absolute/source vault:backup
./target/release/rustclone --config examples/crypt.toml backend encode vault: 'folder/file.txt'
./target/release/rustclone --config examples/crypt.toml submit /shared/source vault:backup --coordinator http://coordinator-host:7878
```

TOML 使用 `examples/crypt.toml`，密码通过环境变量引用，值为明文口令；INI 沿用原版 `password`、`password2` 的 obscured 格式。`remote` 可指向本地目录或已配置的原生存储，也支持叠加加密层。仅 `backend encode/decode` 已原生实现，其他 backend 子命令仍需兼容入口。

内容沿用 Rclone 的文件头和 64 KiB 分块认证格式；范围读取只解密所需块。内容加密开启时，大文件先把密文写入本地临时文件，完整接收后才发布到目标；小文件可在内存加密后直接提交。加密层的临时文件不保存明文，每个并行的大文件上传需预留对应密文大小的临时磁盘空间。程序会在领取任务前预先派生密钥，避免首次派生拖延续租。

加密任务使用提交协议 6，提交端先确认协调器支持，再核对双方配置与派生密钥摘要。只有明确声明 `crypt_worker_feature=1` 的 Worker 才会领取这些任务；普通任务继续沿用协议 2/3/4。加密密钥参与任务指纹，**更换加密密码需要迁移已有数据，不能按传输凭证轮换处理**。已有任务保存底层物理路径及密钥、设置的绑定摘要；配置变化时，不会用新的加密映射绕过旧任务占用。恢复原配置后可继续重试，或在旧 Worker 全部停止后取消任务。

提交端、协调器和 Worker 需提供配置中声明的加密密钥。任务数据库不保存密码、obscured 密码或派生密钥，但仍保存明文文件名、大小和 SHA-256 校验记录；远端加密不会隐藏这些调度元数据。

测试使用实际 Rclone v1.76.0 双向读写，覆盖块边界、版本化名称、Unicode、损坏数据、错误密钥、重启与两个 Worker。S3 由独立 Moto/Boto3 验证；TOS 原生协议另用独立签名校验与注入的 HTTP 服务验证密文分片和范围读取。真实云端、物理多机及其他厂商仍待验收。格式说明参见 [Rclone crypt](https://rclone.org/crypt/)。

当前不支持原生 crypt 包装兼容桥接端点、跨配置的服务端拷贝优化、`pass_bad_blocks` 恢复模式、`show_mapping` 日志，以及完整元数据和空目录语义。加密目标的上传会话尚未持久化，中断后重新加密并上传该对象；明文 S3/TOS 目标仍可使用现有分片日志。默认忽略无法解密的文件名，开启 `strict_names` 后才将其作为错误。

## Google Cloud Storage 接入

v0.13 增加 Rust 原生 GCS。使用 `examples/gcs.toml` 配置固定 Bucket，也可直接读取原版 `google cloud storage` INI 配置，路径为 `名称:Bucket/前缀`。Bucket 需预先存在；传输、检查和分布式任务不依赖原版 Rclone。

```bash
./target/release/rustclone --config examples/gcs.toml copy /absolute/source gcs:backup
./target/release/rustclone --config examples/gcs.toml check /absolute/source gcs:backup
./target/release/rustclone --config /absolute/rclone.conf submit cloud:source-bucket/data cloud:target-bucket/backup --coordinator http://coordinator-host:7878
```

认证需明确选择服务账号 JSON 文件、包含完整 JSON 的环境变量、静态访问令牌或匿名模式。服务账号通过签名 JWT 换取短期令牌，并在进程内缓存和刷新；静态令牌不自动刷新。INI 支持 `service_account_file`、`service_account_credentials`、`access_token` 和 `anonymous`，凭证优先级及环境覆盖已与固定版本的 Rclone 对照。内联服务账号优先于文件，匿名模式优先于其他认证；只有显式声明的认证方式会生效。私钥、令牌和内联 JSON 不进入任务数据库。

上传先暂存到本地临时文件，再通过 JSON resumable API 按 8 MiB 分段发送，完成前保留原目标。每个并行上传需要相应的临时磁盘空间。发布用 generation 条件防止覆盖上传期间被修改的对象；读取明确选择 metadata 对应的 generation，保留 gzip 对象的原始压缩字节。默认使用原版的 `private` 对象 ACL；统一 Bucket 权限的环境应设置 `bucket_policy_only = true`。可配置已列明的存储类型，包括 `STANDARD`、`NEARLINE`、`COLDLINE` 和 `ARCHIVE`。

独立 fake-gcs-server 与 Google Python SDK 验证了历史版本、超过 1000 个对象的分页、跨 Bucket 拷贝/移动、协调器重启、密钥轮换及两个 Worker。回环认证服务另行验证 RSA 签名、JWT 声明、访问令牌和刷新；模拟器本身不实现 Google IAM。这些结果不能代替真实 GCS 账号和权限验收。

尚未支持用户 OAuth 交互、ADC/环境/实例身份链、Requester Pays、Bucket 列举或创建、目录标记、完整文件名转换和元数据语义。GCS 上传会话尚未持久化，进程中断后重新上传该对象；已有 S3/TOS 的跨 Worker 分片续传不适用于 GCS。自定义端点在 TOML 中使用服务根地址，在 INI 中兼容根地址或 `/storage/v1/`。JSON 版本读取和压缩对象行为参见 [GCS objects.get](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/get) 与 [压缩传输说明](https://docs.cloud.google.com/storage/docs/transcoding)。

## Azure Blob 接入

v0.9 增加 Rust 原生 Azure Blob，使用 `examples/azure.toml` 配置固定容器，也可直接读取原版 `azureblob` INI 配置。容器需预先存在。普通传输、检查和分布式任务均由 Rust 执行，运行时不需要 Node、Azurite 或原版 Rclone。

```bash
export AZURE_STORAGE_ACCOUNT_KEY='your-account-key'
./target/release/rustclone --config examples/azure.toml copy /absolute/source blob:backup
./target/release/rustclone --config examples/azure.toml check /absolute/source blob:backup
./target/release/rustclone --config /absolute/rclone.conf copy /absolute/source azure:existing-container/backup
```

TOML 的 `[services.blob]` 固定 `account`、`container`，`blob:backup` 表示容器内的对象前缀。INI 沿用 `远端名:容器/前缀`，一个配置可访问多个容器；别名也会保留容器边界，并用于重叠和任务占用检查。标准公网与 Private Link 地址会按账号、云环境和容器合并身份；自定义域名、挂载映射及其他别名仍需由部署方保证指向同一物理存储。

认证支持共享密钥、容器或账号级 SAS、匿名读取，以及 TOML 中由环境变量提供的静态 Bearer Token。共享密钥通过 `access_key_env` 读取，SAS 查询串通过 `sas_token_env` 读取。`endpoint` 填写不含查询参数的服务地址；默认使用账号的标准 HTTPS Blob 地址。开发服务可显式启用 `allow_http`，并在地址路径中填写模拟器账号。

原版 INI 支持 `account/key`、`sas_url`、共享密钥或 SAS 连接字符串、`use_emulator` 等连接选项子集。SAS URL 的查询凭证只保留在节点内存中，限定容器的 SAS 不能被重新映射到其他容器；SAS URL 可使用自定义域名。密钥、SAS 和连接字符串不进入任务数据库或配置序列化，存储调试输出也会隐藏凭证。密码或密钥轮换后，各节点需重启加载新值；连接定义保持一致时，轮换不会改变配置指纹。

列表与读取返回的 ETag 统一为 HTTP 格式，源变化检查仍比较同一对象标识。支持分页、字节范围、Block Blob 分片发布、条件读取和已有版本的内部读取；空对象、原始 UTF-8 名称、首尾空格及字面百分号均有测试。上传完成前不会把未提交分片当作完整目标，取消后未提交分片由服务清理。删除已不存在的对象按成功处理，认证或权限错误仍会使任务失败。

测试使用微软 Azurite 的普通账户和开启 Blob 版本管理的账户，并用独立 Python Azure SDK 检查实际字节、SAS 权限与校验记录；覆盖超过 5000 个对象的分页、跨容器拷贝/移动、重启、双 Worker、密钥轮换和 SAS 任务。静态 Bearer 的请求头与错误隐藏通过独立 HTTP 契约验证；尚未实测真实 Azure 账户或身份令牌。

当前不支持默认环境/CLI/MSI 身份链、OAuth 刷新、HNS/ADLS 目录语义、目录标记、容器列举或创建、全部访问层级/元数据/快照策略和完整文件名编码。非空的未知 INI 选项会使该远端拒绝原生执行，已明确开启的 HNS、目录标记等选项也会被拒绝。自定义文件名编码仅接受 `None` 或 `Raw`。需要这些能力时可显式使用兼容入口。行为基准见 [Rclone Azure Blob 说明](https://rclone.org/azureblob/)，传输接口见 [object_store Azure](https://docs.rs/object_store/0.14.2/object_store/azure/struct.MicrosoftAzureBuilder.html)。

## 多机拷贝

协调器负责扫描、持久化计划和分发对象级任务；Worker 直接读写存储，文件内容不经过协调器。

```mermaid
flowchart LR
    CLI[提交任务] --> C[协调器]
    C <--> DB[(SQLite WAL)]
    C <-->|领任务、续租、回报| W1[Worker A]
    C <-->|领任务、续租、回报| W2[Worker B]
    SRC[(源存储)] --> W1 & W2
    W1 & W2 --> DST[(目标存储)]
```

所有节点使用相同配置和环境变量名。原生密钥值可由各节点独立注入。Worker 会核对配置指纹，配置不一致时拒绝执行任务。使用本地目录时，所有节点必须把同一个共享文件系统挂载到同一个绝对路径；单机磁盘上的同名目录不能互相替代。对象存储不需要共享磁盘。

协调器启动示例：

```bash
export RUSTCLONE_CLUSTER_TOKEN="$(openssl rand -hex 32)"
./target/release/rustclone --config examples/tos.toml serve \
  --listen 0.0.0.0:7878 --db /absolute/state/queue.db \
  --lease-seconds 30 --max-attempts 3
```

在各台 Worker 机器设置同一个集群 Token，分别启动：

```bash
./target/release/rustclone --config examples/tos.toml worker \
  --coordinator http://coordinator-host:7878 --transfers 4
```

提交路径由协调器解析。相对本地路径以协调器的工作目录为准，建议全部使用绝对路径。

```bash
./target/release/rustclone submit /shared/source tos:backup \
  --mode copy --coordinator http://coordinator-host:7878
./target/release/rustclone submit /shared/source/file.bin tos:backup/renamed.bin \
  --mode copyto --coordinator http://coordinator-host:7878
# 用返回的 job_id 查询或等待结果。
./target/release/rustclone status JOB_ID --wait --coordinator http://coordinator-host:7878
# 暂时性故障修复后，重新排队失败任务；已成功任务不会重传。
./target/release/rustclone retry JOB_ID --coordinator http://coordinator-host:7878
# 永久失败、需要重新扫描时：先停止旧 Worker 及其 Rclone 子进程，等待正在进行的存储请求结束，
# 再释放旧任务的目标占用。此命令保留已写入数据，不回滚文件。
./target/release/rustclone cancel JOB_ID --workers-stopped --coordinator http://coordinator-host:7878
```

HTTP 请求都需要 Bearer Token。服务默认只监听回环地址；跨不可信网络使用 HTTPS 反向代理和网络访问控制。Token 持有者可以提交读写任务，协调器和 Worker 应由可信人员管理。

v0.2 起的领取任务请求带 `X-Rustclone-Protocol: 2`。旧 Worker 会被拒绝领取，避免忽略新增的目标文件名而写错位置。升级时停止旧协调器和 Worker，再使用同一数据库启动新版本；v0.1 已持久化、没有目标改名字段的任务可以被新 Worker 读取。单文件任务独占该文件，目录任务独占整个前缀。Rustclone 的 `serve` 是任务协调器，与原版 `rclone serve` 的文件协议服务器功能不同。

## 尽量兼容原版 Rclone

需要原版 Rclone 时，使用 `compat`，其后的命令、选项、输出和普通退出码直接交给指定的 Rclone 二进制。不要把原版的 `--config` 放在 `compat` 前面。

```bash
export RUSTCLONE_RCLONE_BIN=/absolute/path/to/rclone
./target/release/rustclone compat --config /absolute/rclone.conf config show
./target/release/rustclone compat copy drive:folder sftp:backup --checksum --exclude '*.tmp'
./target/release/rustclone compat mount drive: /absolute/mountpoint
```

这条入口可以使用该 Rclone 版本已有的后端和命令，但不自动把整条原版命令变成分布式任务。

需要把已有后端加入分布式任务时，参照 `examples/bridge.toml`：

```toml
rclone_config = "/etc/rustclone/rclone.conf"

[bridges.legacy]
path = "existing-remote:base-directory"
```

```bash
./target/release/rustclone --config examples/bridge.toml copy /absolute/source legacy:backup
# 协调器和 Worker 均使用此配置启动后：
./target/release/rustclone submit /shared/source legacy:backup \
  --coordinator http://coordinator-host:7878
```

已有 Rclone 配置文件的路径需在各节点一致，远端定义也需指向同一存储，建议各节点使用同版 Rclone。配置指纹核对 Rust 配置和桥接映射，不核对原版配置文件的内容，以允许 Rclone 正常刷新 OAuth 凭证；桥接远端定义的一致性由部署方保证。含桥接端点的任务由 Rust 调度，单个对象通过 Rclone `copyto` 和 `deletefile` 执行；校验时由 Rclone `cat` 读取内容、Rust 计算 SHA-256，支持源目标文件名不同的情况。原生 S3/TOS/WebDAV/FTP/SFTP/Azure Blob/GCS 可与桥接端点混用；连接密钥通过子进程环境传递，不拼接到命令参数。桥接能力受实际安装的 Rclone 版本、后端权限和后端自身限制约束，当前不接受文件名中的换行符。原生检查命令只直接处理本地/S3/TOS/WebDAV/FTP/SFTP/Azure Blob/GCS；检查桥接后端时使用 `compat` 原版入口。

| 能力 | Rust 原生 | 可选 Rclone 兼容 |
| --- | --- | --- |
| 本地、S3、TOS、WebDAV、FTP/FTPS、SFTP、Azure Blob、GCS | 支持 | 支持 |
| 其他已有后端 | 尚未逐项重写 | 桥接复用原版能力 |
| copy/copyto/move/moveto/sync/check/list | 文件、目录或对象前缀 | 原版命令语义 |
| ls/lsf/lsjson/size/cat/hashsum/md5sum/sha1sum/listremotes | 支持上文列出的选项子集 | 其余选项走 `compat` |
| 原版 INI、alias、加密配置读取 | 支持上文连接子集，原生解密 | 其余配置能力走 `compat` |
| 多机任务 | 支持 | 桥接端点可加入任务队列 |
| crypt 及 backend encode/decode | 支持上文加密子集与分布式执行 | 其余选项走 `compat` |
| mount、bisync、原版 RC、原版配置交互 | 尚未重写 | `compat` 原样调用 |
| 文件过滤 | 支持上文规则、文件清单、大小和深度选项 | 其余选项走 `compat` |
| 带宽限制、元数据/ACL 等原版选项 | 尚未逐项实现 | `compat` 使用原版选项 |

## 故障与扩展范围

- SQLite 使用 WAL 和同步提交，任务状态在协调器重启后保留。数据库放在协调器本地可靠磁盘上；当前为单协调器、多 Worker，尚无协调器选主或高可用切换。
- 每次领取生成独立租约 Token。Worker 定期续租，租约到期后任务可被重领；过期 Token 的续租和完成回报被拒绝。失败任务按退避间隔重试，超过次数后任务失败。
- 调度采用至少一次执行。租约对状态回报做隔离，**没有实现存储端写入的分布式 fencing**。应保持源数据稳定，并独占目标前缀；重新使用目标前缀前，确认旧 Worker 及其 Rclone 子进程都已停止。不要把状态隔离当成存储写入恰好一次。
- 原生读取使用 ETag/版本条件（后端提供时）和大小、修改时间检查；实际上传结束前再次检查源，发布后重新读取目标核对 SHA-256。显式大小比较跳过时只核对元数据。桥接采用原版传输和下载比较，不能提供强于原后端的一致性。
- 所有非删除任务成功后才开始同步删除。拷贝失败会阻止删除；删除前检查目标快照。源/目标在计划期间和任务执行期间应保持稳定，程序不提供跨整个目录的事务快照。
- 分布式提交按批次落库，扫描完成后才开放领取。独立命令和 dry-run 仍会把完整计划放入内存；目录协议也受单目录响应大小影响。分布式拆分粒度仍为对象，尚未跨机器拆同一对象。
- 单文件内存随分片大小变化：起始 8 MiB，按对象大小增长以控制分片数量，每文件最多两个上传分片并发。完整校验会额外读取目标数据，云端流量和请求费用应计入评估。
- Worker 强制终止或网络断开可能留下未完成的分片上传。为 Bucket 配置未完成分片清理规则。原生 S3/TOS 的大文件分布式任务可以跨进程复用已确认分片；其他后端及普通命令行拷贝仍从对象开头重试。
- 不保留原版全部时间戳、目录权限、ACL、扩展属性或空目录语义。原生本地目录要求可信且在任务期间不切换符号链接。外部 Rclone 别名可能指向相同存储，需避免别名之间的重叠读写。

## 大目录任务提交

分布式提交按最多 128 个对象一批写入协调器数据库。v0.27 默认使用 `scanning` 状态，扫描期间即可领取复制任务；完整扫描和全部复制成功后才允许删除。`--atomic-scan` 以及检查命令保留 `planning` 状态，全部规划成功后才统一发布。两种流程都会在扫描期间保留端点占用。

源文件名通过数据库索引保存，同步时在库中查找目标额外文件，避免同时保留两份完整列表和文件名集合。本地、S3、TOS、Azure 与 GCS 使用可逐项读取的列表；WebDAV、FTP 和 SFTP 按目录处理，内存仍受单目录条目数与待遍历目录数影响。兼容桥按 JSON 数组元素逐项解析原版输出，通道最多缓冲 128 个对象；原版本身的内存占用由对应后端决定。

协调器中断后，完成扫描的作业继续按原有租约、校验记录和分片记录恢复。未完成的流式扫描在下次启动时标记失败，保留已完成记录并停止新任务；未完成的原子扫描取消。两者均需重新提交扫描，尚无扫描游标续接。历史记录保留在数据库中，目前没有自动保留期清理。`status --wait` 等待 `planning`、`scanning` 和 `running`。默认 submit 创建作业后立即返回；原子规划仍会等待完整扫描，客户端等待上限为 24 小时，外层代理超时需相应设置。

同一队列文件只允许一个协调器持有启动锁。锁文件位于数据库旁，运行期间应保留；相对路径和可解析的符号链接使用规范化后的数据库路径。多个 Worker 通过 HTTP 连接协调器，SQLite 队列仍不支持多协调器高可用，也不支持把 WAL 数据库放在网络共享文件系统上实现多机写入。

本机测试用独立分页服务扫描 20 万对象，并采样协调器的进程内存；具体数值和适用范围见 `VALIDATION.json`。该结果验证任务生成阶段，不等同于真实 TOS 的吞吐或物理多机压测。

## 大文件续传

v0.11 的分布式 Worker 对原生 S3、TOS S3 兼容接口和 TOS 原生协议自动启用持久化分片上传，适用于至少 16 MiB 的文件。上传编号、分片大小、分片标识和 SHA-256 保存在协调器数据库中；普通命令行拷贝及其他后端仍按原有流程执行。

Worker 中断后，下一次领取沿用上传编号，跳过已确认分片的再次上传。源文件仍会从头读取并计算校验值；已经确认的分片也必须与当前源字节一致，全部源数据验证通过后才合并发布。完成后会完整读取目标校验 SHA-256。续传节省的是重复上传流量，并不省去源读取和最终校验。源文件应在整个任务期间保持稳定。

协调器在接受分片记录时检查任务租约。Worker 先把上传编号写入数据库，再发送分片；记录通过校验后不可改写。Worker 启动时协商协议 4，旧协调器则沿用协议 3 和普通拷贝流程。协议 2/3 Worker 可以继续处理没有续传记录的普通任务，已经产生续传记录的任务只交给协议 4 Worker。移动任务也可续传，源删除仍等待持久化的完整复制校验记录。

完成回包丢失时，重试先检查目标内容，避免重复创建上传。服务端已删除整个未完成上传时，收到不存在的响应后会清除旧记录，并在重试中重新创建。失败或取消后不保证立即清理云端未完成上传；请保留 Bucket 的未完成分片生命周期规则。协调器数据库和配置应一同保留，存在续传任务时不要降级协调器。

续传当前每个文件依次处理分片，分片从 8 MiB 起，按文件大小增长，最多 10000 个。尚未让多台机器同时传同一个文件，也未实现存储端租约隔离；协调器的租约检查不能阻止已经发出的旧网络请求。仍须保持源目标稳定、物理存储映射一致，并在取消并释放任务占用前停止旧 Worker。

## 验证与容器

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
# 已安装原版 Rclone 时执行兼容桥测试：
cargo test --test bridge -- --ignored
python3 scripts/e2e.py --binary target/debug/rustclone
# 在独立 Python 环境安装 moto[server] 和 boto3 后：
python3 scripts/e2e.py --binary target/debug/rustclone --s3
python3 scripts/filecopy_e2e.py --binary target/debug/rustclone --rsync /path/to/rsync-3.4.1 --previous-binary /path/to/rustclone-v0.25.0
python3 scripts/obs_inventory_e2e.py --binary target/debug/rustclone --previous-binary /path/to/rustclone-v0.24.0
python3 scripts/resume_e2e.py --binary target/debug/rustclone --previous-binary /path/to/rustclone-v0.10.0
python3 scripts/manifest_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --objects 200000
python3 scripts/native_parity.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0
python3 scripts/filter_parity.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0
python3 scripts/advanced_filter_parity.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.9.0
python3 scripts/move_parity.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --s3
python3 scripts/comparison_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.14.0 --s3
python3 scripts/update_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.15.0 --s3
python3 scripts/checksum_window_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.16.0 --s3
python3 scripts/checksum_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.21.0
python3 scripts/check_reports_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.20.0
python3 scripts/check_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.19.0
python3 scripts/stored_hash_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.17.0
python3 scripts/cloud_hash_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --azurite /path/to/azurite-blob --fake-gcs-server /path/to/fake-gcs-server --previous-binary /path/to/rustclone-v0.18.0
# 安装 wsgidav==4.4.1 和 cheroot==11.1.2 后：
python3 scripts/webdav_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0
# 安装 pyftpdlib==2.1.0 和 pyopenssl==25.3.0 后：
python3 scripts/ftp_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0
# 安装 paramiko==4.0.0，并提供 ssh-keygen 以生成测试密钥：
# 独立 Paramiko 实现：
python3 scripts/sftp_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0
# 本机允许启动临时 sshd 时，另测实际 OpenSSH；仅监听回环地址：
python3 scripts/openssh_e2e.py --binary target/debug/rustclone --sshd /path/to/sshd --rclone /path/to/rclone-v1.76.0
# 安装 azurite@3.38.0 和 azure-storage-blob==12.31.1 后，验证 Azure：
python3 scripts/azure_e2e.py --binary target/debug/rustclone --azurite /path/to/azurite-blob --rclone /path/to/rclone-v1.76.0
python3 scripts/azure_e2e.py --binary target/debug/rustclone --azurite /path/to/azurite-blob --rclone /path/to/rclone-v1.76.0 --versioning
# 安装 google-cloud-storage==3.9.0，并提供已核对发布校验和的 fake-gcs-server 1.56.1：
python3 scripts/gcs_e2e.py --binary target/debug/rustclone --fake-gcs-server /path/to/fake-gcs-server --rclone /path/to/rclone-v1.76.0
# 验证原版 crypt 格式与独立 S3；上一版程序可选，用于实际旧 Worker/协调器验证：
python3 scripts/crypt_e2e.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0 --previous-binary /path/to/rustclone-v0.13.0 --s3
# 上述独立服务依赖均安装后，验证原版配置和加密文件：
python3 scripts/config_parity.py --binary target/debug/rustclone --rclone /path/to/rclone-v1.76.0
```

`scripts/e2e.py` 启动实际协调器和多个 Worker 子进程，检查协调器崩溃恢复、旧租约拒绝、Worker 被杀后的重领、分片传输和 S3 模拟读写。测试都在本机运行，不等同于真实多机网络或真实 TOS 验收。

`scripts/filecopy_e2e.py` 对照 GNU rsync 3.4.1 的八种文件/目录目标命名，观察单机实际并发写入，验证 SHA-256 结果保存、强杀恢复及源变化时保留原目标。两个独立 Worker 经可阻断代理执行分组任务，完成回报延迟超过原租约时，检查组内续租和重启后的逐文件恢复；实际 v0.25 程序另测能力隔离。原有进程中断测试也使用受控的完成回报阻断，避免文件在状态查询与结束信号之间已经完成的竞争。

`scripts/streaming_runtime_e2e.py` 阻塞第二页 LIST 验证提前复制，测试扫描失败后的删除屏障、并发热更新、暂停与错误配置保留、混合列表目录去重，以及后台 Master 和两个真实 Worker 子进程。运行方式：

```bash
python3 scripts/streaming_runtime_e2e.py --binary target/release/rustclone
```

`scripts/obs_inventory_e2e.py` 使用独立验签网关拒绝 OBS 不支持的载荷模式和 V2 列表，并核对分页、原始键、分片字节和临时令牌。六种清单均在禁止源 LIST 时执行；异常明细、过期身份和扫描中途阻塞验证发布时机。测试网关按 [OBS 列表定义](https://support.huaweicloud.com/intl/en-us/api-obs/obs_04_0022.html)，把 Moto 5.2.5 返回的 V1 不透明分页标记转换为末尾对象名；生产适配器保持对象名分页与无推进保护。真实 v0.24 Worker 验证 OBS 隔离和普通清单任务兼容，两个新 Worker 验证清单删除及协调器重启后的恢复。它验证的是文档格式及协议交互，不能代替真实厂商账户验收。

`scripts/manifest_e2e.py` 用可中途阻断的独立分页服务检查分批落库、占用、扫描失败、重复对象、进程中断及重启恢复，并记录 20 万对象时的内存采样。原版 Rclone 的实际输出与异常子进程分别验证兼容桥的逐项解析、失败取消和退出回收。

`scripts/resume_e2e.py` 通过独立 S3 服务和可控制请求时机的代理，验证 Worker 中途退出、重启、丢失分片或完成回包、上传失效、源变化和移动。可选的实际 v0.10 程序验证旧 Worker 与旧协调器；不提供时在报告中列出跳过范围。TOS 原生协议另用独立 HMAC 和注入的 HTTP 传输验证数据库重开后的分片复用。Moto 5.2.5 在已中止上传的 UploadPart 上会返回内部错误；该分支由代理按 [S3 UploadPart 规范](https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html) 补充 NoSuchUpload/404，并用独立客户端确认上传确已中止。

`scripts/native_parity.py` 用同一组数据对比原生命令与 Rclone v1.76.0 的结果。测试会把兼容桥接二进制指向不存在的路径，确认这些命令没有调用原版。它验证声明的本地命令场景，不证明全部选项或全部后端兼容。CI 固定下载并核对 v1.76.0 的发布归档校验和。

`scripts/filter_parity.py` 与同版 Rclone 对照规则匹配、目录展示、文件清单和同步删除，并验证过滤任务在协调器重启、规则文件变更后仍由两个 Worker 执行原清单。脚本也检查旧协调器不会接收到过滤提交。

`scripts/advanced_filter_parity.py` 对照时间过滤、时区、路径哈希分片和同步删除，并检查固定清单、协议协商及重启。提供实际 v0.9 程序时，还会验证旧协调器、旧客户端和旧 Worker；不提供则跳过这些旧程序场景，并在报告中列明。

`scripts/move_parity.py` 对照选中文件的移动结果，并在复制、源删除的完成回报前杀死实际 Worker，重启协调器后继续执行。它还验证源或目标在保持大小和修改时间时被改动，也无法通过 SHA-256 校验；S3 跨 Bucket 和分布式移动通过独立模拟服务验证。WebDAV、FTP/FTPS、SFTP 和 OpenSSH 脚本另测各自的原生 moveto。

`scripts/comparison_e2e.py` 对照三个传输比较选项及组合、布尔值、重复设置、过滤和同步删除；检查加密层与兼容桥接。独立 S3 网关拒绝对象 GET，验证跳过和大小检查无需读取文件内容；丢失完成回报后杀死 Worker、重启协调器，验证持久化大小比较记录。还测试旧版本能力隔离、未完成上传清理和强制重传大文件。上一版程序可选，缺少时在报告列明跳过的场景。

`scripts/update_e2e.py` 对照纳秒时间边界、单文件和目录更新、组合选项、本地修改时间及 crypt 无共同哈希的重传。独立 S3 网关禁止对象 GET 时，验证较新或同时间同大小目标的跳过；完成回报丢失后杀死 Worker、重启协调器，再由两个 Worker 使用更新记录删除源文件。另测实际 v0.15 能力隔离和 crypt 到 S3 大文件的持久化上传路径。

`scripts/checksum_window_e2e.py` 对照 checksum、窗口和 update/size-only 的组合，核对严格窗口边界、本地时间、纳秒解析上限和错误输入。独立 S3 禁止对象 GET 时验证元数据跳过及完成回报丢失后的移动恢复；crypt 无共同哈希的 checksum 退回在大文件路径也不会创建上传。实际 v0.16 程序另测能力隔离和旧协议更新任务。

`scripts/stored_hash_e2e.py` 对照真实原版的 S3 ETag、分片 MD5 元数据、非法元数据和逐对象哈希缺失，检查匹配时零下载、不匹配时强制写入。它还验证不可读本地目标的源哈希缺失退回、版本化移动、HEAD 错误不冒充缺失、实际 v0.17 兼容，以及完成回报丢失后恢复和 MD5 改变时保留源文件。

`scripts/cloud_hash_e2e.py` 对照 Azure/GCS 的系统哈希、缺失及非法哈希、非标准 Base64 补位，验证跨两种服务的零数据下载比较。它还检查实际 v0.18 的任务兼容、能力隔离和两个 Worker 在完成回报丢失后的恢复；MD5 改变时保留源，恢复后沿原记录重试。

`scripts/upgrade_e2e.py --binary target/release/rustclone --previous-binary /path/to/v0.7/rustclone` 用实际 v0.7 程序建立旧数据库，再验证升级后保留任务、旧 Worker 执行普通任务、新 Worker 执行移动任务。需另行提供上一版程序；本次已在本机运行通过。

`scripts/azure_e2e.py` 启动独立 Azurite Blob 服务，普通与版本化账户分别验证。模拟器显式关闭 API 版本兼容检查；这验证 SDK 的实际协议交互，不能代替真实 Azure、Azure Stack 或其他服务商验收。

`scripts/config_parity.py` 对照 INI 列表、别名、多 Bucket 路径、环境变量优先级和原版生成的加密配置。它使用独立 S3/WebDAV/FTP 服务，还检查协调器重启、凭证轮换、两个 Worker 执行及任务数据库不含配置秘密。测试中的原生路径禁用原版可执行文件。

`scripts/webdav_e2e.py` 启动独立 WebDAV 服务和两个 Worker。原生场景故意禁用 Rclone 二进制；可选桥接场景另用指定的原版程序。Rust 单元测试通过模拟 HTTP 传输验证 TOS 原生请求签名、分页、版本和分片流程，不能替代真实云端测试。

`scripts/ftp_e2e.py` 分别启动 FTP、显式 FTPS 和仅支持 LIST 的服务，校验原生传输、两个 Worker、空文件覆盖和上传取消。FTPS 使用临时 CA 与服务器证书，信任根仅注入测试子进程，同时验证不受信任的证书和主机名不符都会失败。

`scripts/sftp_e2e.py` 启动独立 Paramiko SSH/SFTP 服务，验证主机密钥校验先于认证、密码及加密私钥、主目录与绝对路径、异常 EOF、无覆盖扩展的服务器、上传断线恢复和持久化任务。原版对照仅用于声明的场景，不能代替其他 SSH 服务商验收。

`Dockerfile` 提供原生 Linux 镜像，`compose.yaml` 演示共享目录和多个 Worker：

```bash
mkdir -p demo/source demo/destination
# 确保容器内 UID 65532 可以写入 demo/destination。
export RUSTCLONE_CLUSTER_TOKEN="$(openssl rand -hex 32)"
docker compose up --build --scale worker=2
# 使用宿主机客户端提交 /data/source 到 /data/destination。
```

容器示例不捆绑原版 Rclone，桥接部署需另行提供兼容平台的 Rclone 二进制和配置文件。

## 上游源码

同级 `../rclone-upstream` 保存 Rclone v1.76.0 模块源码，提交为 `e982ff36668f5130d94b4f70409babb3d964df42`。`SOURCE.json` 记录下载来源、归档 SHA-256 和与 `sum.golang.org` 核对的 Go 模块校验和。原版版权声明保留在上游 `COPYING` 中。

本项目参考上游 `fs/operations/copy.go`、`fs/operations/check.go`、`fs/sync/sync.go` 的拷贝、校验及删除阶段语义；存储通过 Apache `object_store`、OpenDAL 和 Rust FTP 协议库 `suppaftp` 实现。第三方声明见 `THIRD_PARTY_NOTICES.md` 和 `licenses/`。原版单机执行流程被拆为计划、持久化队列和 Worker，方便后续逐个替换桥接后端。
