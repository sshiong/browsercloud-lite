# BrowserCloud Lite

[最新实测与复现方法](docs/hot.md) 覆盖重复观察、输入等待和共享进程内存。

[优化报告、回归数据及低资源配置](docs/optimization.md) · [观看与接管](docs/remote.md)

单机创建支持可选 `idempotency_key`，重试时保持调用身份、键和参数相同。多节点调度入口不支持创建回放。压力拒绝时退避重试，不自动重发结果不明的点击或输入。默认每会话独立进程。无头临时任务可用 `isolation_mode="context"` 共享 Chromium，默认每进程最多 4 个同一令牌的会话。关闭、空闲到期、进程崩溃或服务重启时丢弃浏览器状态。见 [BrowserContext 使用边界、内存和延迟实测](docs/context.md)。

大页面可用 `POST /observe` 的 `mode=region` 配合 CSS `query` 和上次 `stateCursor` 作为 `since_cursor`，检查返回模式以识别完整回退。查找截断列表中的目标可用 `mode=deep_find`，将唯一匹配返回的 `action_target` 用作动作的 `target`。详见[调用示例](tests/smoke.py)。

面向 Agent 的 [原生 Rust SDK](sdk/rust/README.md) 支持单机和多节点。REST `POST /api/v1/lite/sessions/{id}/turn` 或 MCP `browser_turn` 可一次完成定位、执行、等待和增量观察。见[实测对照](docs/agent-performance.md)。

多节点部署见 [统一配置与接口](docs/fleet.md)、[TOML 示例](examples/fleet.toml) 和 [双节点实测](docs/fleet-release.json)。以下为未设置 LITE_FLEET_CONFIG 时的单机用法。

独立四 crate 工作区，源自 sshiong/agent-browser-cloud 的 34444ded，包含 d11efbf9、f58bf68a。仅保留 L0，不接入企业 OpenAPI。使用非 root 用户和 Rust stable，运行 cargo build --release -p lite-server。配置绝对路径 CHROMIUM_PATH、私有 LITE_DATA_DIR、LITE_BIND_ADDR（优先于 LITE_PORT，默认回环 8130）。首次启动通过进程环境注入随机 LITE_BOOTSTRAP_TOKEN。只通过受信本机或加密通道使用。

所有会话接口以 /api/v1/lite/sessions/{sessionId} 为前缀，使用 Authorization Bearer 和 JSON。POST /api/v1/lite/sessions 接受 start_url、allowed_private_hosts（管理员）等，POST /observe 接受空对象。GET /healthz 无须认证。

## 画面和输入

单机或 A 节点启动后访问同源 `/`（自动跳转 `/viewer`），通过 HTTPS 或本机回环安全隧道连接。左侧「新建浏览器」分配独立会话，支持可选初始网址与行内关闭确认；选中会话并接管后支持悬停、拖拽、右键、双击、快捷键与中文输入法，以及帧率预设、全屏与断线重连。顶部「＋」只在当前会话开新标签。切换会话会释放上一个会话的人工控制，原浏览器按已有空闲策略继续运行。详见[多会话和标签页](docs/remote.md#多会话和标签页)。

使用独立的 chrome-headless-shell、chromium-headless-shell 或 headless_shell 时，默认无界面启动会显式打开 about:blank 作为初始 CDP 页面。

默认 headless，LITE_HEADED=true 使用本机桌面或已启动的 Xvfb DISPLAY。管理员 GET /screen 升级 WebSocket。默认画面为 JSON jpeg（base64）和 CDP metadata，使用原视口 CSS 坐标。观看上限 20 fps，自动模式下控制者操作后 1500 ms 内上限 60 fps。可用 `?format=jpeg&fps=10` 固定限速并接收二进制 JPEG。静止页面不保证持续有帧。详见[远程观看和输入协议](docs/remote.md)。客户端须处理 ping。写阻塞 500 ms、心跳超时或断开时结束。旧客户端未订阅 tabs 时，跨标签切换仍需重连。画面可能含敏感内容。

按顺序发送 {"op":"takeover"}、{"op":"move","x":30,"y":25}、{"op":"click"}、{"op":"release"}。也支持 down/up 携带 button，key_down/key_up 携带 key，text 携带 text，wheel 携带 dx、dy。每条回复 ok、control。接管及归还释放按键和按钮。控制期间代理动作或导航返回 409 CONTROL_BUSY，交还后调用者重试。原始 /cdp 可绕过文件和动作限制，仅在 LITE_TRUSTED_CDP=true 下允许可信管理员独占控制，使用后断开再接管。

tests/smoke.py 仅作本机验收，需 Python 3、websockets 16、Pillow 和 OpenSSL。每次用独立临时目录和随机凭据。

POST /act 支持 action 为 hover、click、drag，target 使用 element_id。duration_ms 默认分别为 80、64、240，最长 5000。拖动提供 end_target 或 delta_x、delta_y，移动采用平滑插值。

## 临时文件

POST /files 仅允许运行会话的创建 Token 或管理员。上传用 {"op":"upload","name":"ok.txt","target":"元素 ID"}。运维方在 LITE_UPLOAD_ROOT 绝对路径下，按 sessionId 建目录，放置允许读取的普通文件，父路径由可信用户管理。文件名只允许 ASCII 字母、数字、点、下划线和短横线，最长 128，禁止点开头、符号链接及多重硬链接。每次启动最多暂存 4 个，各 8 MiB。原件由调用方管理。

{"op":"list"} 返回 downloads 的 ID 到字节数映射。{"op":"read","id":"下载 ID"} 一次性领取 bytesBase64，响应丢失需重新下载。忽略网页文件名，按 CDP GUID 存放。运行期最多 4 个在途或未领取下载，各 8 MiB，按进度事件取消超额项，瞬时写入可超限，硬限制需要文件系统配额。正常停止或休眠清理临时文件，服务遭强杀后需清理残留 transfer-* 目录。文件功能面向 macOS/Linux。

## 进程资源

release 使用全程序 LTO，构建耗时和构建内存可能增加。服务默认使用至多 4 个 Tokio 工作线程，大并发机器可用 `TOKIO_WORKER_THREADS` 指定正整数。此设置不限制 Chromium 进程或阻塞任务线程。ctl 和 MCP stdio 桥使用单线程异步运行时。实测见[本机验收](docs/acceptance.md)。

## 预热

LITE_WARM_POOL_SIZE 默认为 0，上限 4，受 LITE_MAX_SESSIONS 和机器压力限制。/healthz 的 warmPoolReady 表示可领取数量。仅空白且没有自定义代理的 Profile 消费预热实例，使用后不回池。保留已有 Profile 和代理的请求冷启动。预热不建立外部网站登录。

## 增量观察

POST /observe 或 MCP browser_observe 使用 mode=diff，优先传上次完整 stateCursor 到 since_cursor，兼容 since_state_version。保留最近 8 个不同版本。fullRequired 为真时用 summary 整体替换并记录新游标，否则按 removed_target_refs 删除、upserted_targets 更新。动作使用 element_id，跨文档重新观察。

## 防止重复执行

REST 的 `/act`、`/act-batch`、`/turn` 以及对应的 MCP 工具接受顶层 `idempotency_key`。例如 `{"idempotency_key":"order-42-submit-1","action":"click","target":"元素 ID"}`。可能产生副作用的操作要在首次发送时带键。查询和普通观察无需带键。

同节点、同令牌 ID、同会话内，一个键绑定同一操作和相同的已解析参数，包括游标。键长 1–128，只用 ASCII 字母、数字、下划线、连字符、点或冒号，不含凭证。SDK 提供 [run_once](sdk/rust/README.md)。部署时先升级所有执行节点和 A，旧服务可能忽略普通接口中的新字段。专用 `/turn-once` 强制要求键，在旧服务上会被拒绝。

| 结果 | 调用方处理 |
| --- | --- |
| 收到原始回执 | 检查每步结果。部分失败也会回放。返回的是当时的视图，必要时重新观察 |
| 409 IDEMPOTENCY_CONFLICT | 同键改了操作或参数，检查任务记录 |
| 409 IDEMPOTENCY_RESULT_UNKNOWN | 可能正在执行、回执不可用或调用中断。先查页面和业务结果，勿换键重做 |
| 429 IDEMPOTENCY_QUOTA | 节点保留区已满，拒绝新键，已占用的键仍可查询 |

节点在执行前通过 SQLite 事务占位，24 小时后过期，下次带键请求清理。节点最多保留 32768 个占位。最近 256 个占位可保存各不超过 16 KiB 的 JSON 回执，超出后仍阻止重复执行。请求摘要和回执用凭证库 AES-256-GCM 密封。没收到正常结果时只保留占位。不带键时跳过占位和回执写入。保护范围不跨迁移后的新会话、不同令牌 ID、数据库丢失或过期窗口，无法承诺外部网站事务恰好执行一次。

## 批处理

POST /act-batch 或 browser_act_batch 的 steps 包含 1–20 个动作，支持 {"action":"wait","wait":{"mode":"app_condition","text":"完成","timeout_ms":2000}}。max_duration_ms 默认 60000，上限 180000，包含在途步骤。返回 steps 的零基 index、status、durationMs、error。默认遇错停止，超时或 CONTROL_BUSY 强制停止。单次 /act 上限 30 秒，独立 /wait 由 LITE_DEFAULT_WAIT_TIMEOUT_MS 和 LITE_MAX_WAIT_TIMEOUT_MS 控制，默认 300000 和 900000。

## 生命周期与资源

LITE_MAX_SESSIONS 默认 4（1–64），LITE_IDLE_TIMEOUT_SECONDS 默认 900（30–86400）。在途操作保护空闲期，等待超时后重新计时。POST /close 使用 hibernate=true 休眠。下次操作按原 Profile 启动，完整 Chromium 尝试恢复上次会话。独立 Headless Shell 默认不恢复标签，可信测试站点可显式配置 LITE_SHELL_RESTORE_ORIGINS（逗号分隔的精确 origin）在唤醒时重新 GET 已记录且不含查询或片段的页面，崩溃恢复也按需进行。POST /profile 使用 action=save 或 restore 加 checkpoint_id。站点主动注销、清理浏览数据和突发崩溃前未落盘内容无法保证恢复。

LITE_TAB_LIMIT 默认 8，限制 open_tab，不限制网页自行打开的窗口。仅 Linux 可配置已委派给服务用户的 LITE_CGROUP_ROOT，并启用每浏览器 LITE_CPU_MILLIS、LITE_MEMORY_MIB、LITE_PID_LIMIT（默认 600、1280、192）。未指定委派目录时显式请求硬限制会拒绝启动。macOS 只执行会话、动作开页限制和压力背压。

## 代理与授权

管理员 POST /api/v1/lite/proxies。JSON 字段包括 agent_id、无用户信息的 endpoint、可选 username 和 password（成对传入）、可选 sha256。请通过受信的回环或 TLS 通道在内存中构造请求，避免命令历史、日志和明文配置文件。sha256 为叶证书 DER 的 64 位十六进制摘要。HTTPS 代理默认使用公共根证书，自签名叶证书还须提供指纹，名称、有效期、用途及 TLS 签名仍须验证。指纹错误不会发送认证信息。SOCKS5 的用户名密码认证本身无传输加密，只能用于受信网络或额外加密通道。

将返回的 proxyRef 传给同一 Agent 的创建会话参数 proxy_url。管理员可直传不含凭据的代理 URL。代理配置按 Agent 绑定并由 AES-256-GCM 密封，不能通过网页输入引用。已有库若使用历史内嵌凭据 URL，应停用相关会话并轮换密钥，本版本拒绝再次使用内嵌凭据。DELETE /api/v1/lite/credentials/{引用} 由所属 Agent 撤销，撤销阻止后续启动，需关闭已打开的会话来中止现有连接。

Chromium 仅连接会话的免密回环 HTTP 端口。守卫在本机解析目标，拒绝未授权私网与元数据地址。SOCKS5 和 socks5h 均使用已核准的目标 IP，HTTPS 上游使用到该 IP 的 CONNECT，代理须支持目标端口。普通 HTTP 上游限无认证。上游必须可信，不能仅靠本地检查保证它实际连接的网络、重写规则和公网 IP，建议在代理侧部署相同 ACL。本机其他进程可访问回环端口，服务应运行于独占可信账户或隔离环境。出口绑定保证使用同一代理配置，供应商轮换 IP 需其自身提供粘性。

## 构建与验收

首次启动需要至少 32 字节高熵的 LITE_BOOTSTRAP_TOKEN，SQLite 只保存摘要。后续启动无需该环境变量。这里的 browsercloud-ctl 保留上游命令兼容性，Compose 命令依赖源仓库的部署文件。独立版直接启动 target/release/browsercloud-lite。不要把带真实 Token 的 CLI 输出重定向到日志或明文配置。

在装有 Chrome 的非 root 环境运行 tests/accept.sh。测试工具额外使用 Python 3、websockets 16、Pillow 和 OpenSSL，服务运行不依赖它们。指定 CHROMIUM_PATH 后可单独执行 BUILD=release python3 tests/smoke.py screen。实测数据及复验范围见 [本机验收](docs/acceptance.md)。

## 减少跨机时间和模型输入

已知控件时，一次 `POST /api/v1/lite/sessions/{id}/turn` 提交输入、点击和等待。MCP 使用 `browser_turn`，额外传 session_id。仅在需要定位时观察。给 query 传控件名称片段可以缩小结果集，过滤只影响返回视图。示例用于受控测试页。

```json
{"brief":true,"query":"Submit","steps":[{"action":"type","locator":{"role":"textbox","name":"Editor"},"value":"a0"},{"action":"click","locator":{"role":"button","name":"Submit"},"duration_ms":0},{"action":"wait","wait":{"mode":"app_condition","title_contains":"done-a0-1","timeout_ms":2000}}]}
```

- 默认回复保持兼容。可选 brief 模式把 cursor、title、origin、completed、succeeded 放在顶层。失败仍检查 failed，完整视图用 full，增量用 diff。每行是 `[id, role, name?, attributes?]`。有属性且无名称时，第三项为 null。保留元素 ID、可见性、状态及敏感标志。
- 复用 cursor 作为 since_cursor。full 包括空数组都要整体替换，遇到 reset 丢弃旧视图。否则删除 removed 中的 ID 后按 diff 更新，缺省 diff 表示没有新增或更新的行。more 表示列表不完整。未带 since_cursor 时始终返回 full。
- cursor、耗时和节点路由应由调用程序保存。MCP 客户端只向模型提供一份结果，避免把 content 和 structuredContent 重复放入上下文。Rust SDK 的 `for_model()` 已去掉传输字段。
- 单独计量可用 `uv run --with tiktoken python tests/turn_cost.py 18131 20`，从 stdin 管道提供专用测试令牌，仅对受控回环服务运行。脚本创建并关闭会话，使用 o200k_base 统计原始 REST 响应，不含模型推理、提示词和工具定义。
