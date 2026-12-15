# BrowserCloud Lite

独立四 crate 工作区，源自 sshiong/agent-browser-cloud 的 34444ded，包含 d11efbf9、f58bf68a。仅保留 L0，不接入企业 OpenAPI。使用非 root 用户和 Rust stable，运行 cargo build --release -p lite-server。配置绝对路径 CHROMIUM_PATH、私有 LITE_DATA_DIR、LITE_BIND_ADDR（优先于 LITE_PORT，默认回环 8130）。首次启动通过进程环境注入随机 LITE_BOOTSTRAP_TOKEN。只通过受信本机或加密通道使用。

所有会话接口以 /api/v1/lite/sessions/{sessionId} 为前缀，使用 Authorization Bearer 和 JSON。POST /api/v1/lite/sessions 接受 start_url、allowed_private_hosts（管理员）等，POST /observe 接受空对象。GET /healthz 无须认证。

## 画面和输入

默认 headless，LITE_HEADED=true 使用本机桌面或已启动的 Xvfb DISPLAY。管理员 GET /screen 升级 WebSocket。帧为 JSON jpeg（base64）和 CDP metadata，原视口 CSS 坐标，最高 20 fps，只在有变化时发送，静止时无帧。客户端须处理 ping。写阻塞 500 ms、心跳超时、页面切换或断开时结束。页面切换后请重连。画面可能含敏感内容。

按顺序发送 {"op":"takeover"}、{"op":"move","x":30,"y":25}、{"op":"click"}、{"op":"release"}。也支持 down/up 携带 button，key_down/key_up 携带 key，text 携带 text，wheel 携带 dx、dy。每条回复 ok、control。接管及归还释放按键和按钮。控制期间代理动作或导航返回 409 CONTROL_BUSY，交还后调用者重试。原始 /cdp 可绕过文件和动作限制，仅在 LITE_TRUSTED_CDP=true 下允许可信管理员独占控制，使用后断开再接管。

tests/smoke.py 仅作本机验收，需 Python 3 和 websockets 16。每次用独立临时目录和随机凭据。

POST /act 支持 action 为 hover、click、drag，target 使用 element_id。duration_ms 默认分别为 80、64、240，最长 5000。拖动提供 end_target 或 delta_x、delta_y，移动采用平滑插值。

## 临时文件

POST /files 仅允许运行会话的创建 Token 或管理员。上传用 {"op":"upload","name":"ok.txt","target":"元素 ID"}。运维方在 LITE_UPLOAD_ROOT 绝对路径下，按 sessionId 建目录，放置允许读取的普通文件，父路径由可信用户管理。文件名只允许 ASCII 字母、数字、点、下划线和短横线，最长 128，禁止点开头、符号链接及多重硬链接。每次启动最多暂存 4 个，各 8 MiB。原件由调用方管理。

{"op":"list"} 返回 downloads 的 ID 到字节数映射。{"op":"read","id":"下载 ID"} 一次性领取 bytesBase64，响应丢失需重新下载。忽略网页文件名，按 CDP GUID 存放。运行期最多 4 个在途或未领取下载，各 8 MiB，按进度事件取消超额项，瞬时写入可超限，硬限制需要文件系统配额。正常停止或休眠清理临时文件，服务遭强杀后需清理残留 transfer-* 目录。文件功能面向 macOS/Linux。

## 预热

LITE_WARM_POOL_SIZE 默认为 0，上限 4，受 LITE_MAX_SESSIONS 和机器压力限制。/healthz 的 warmPoolReady 表示可领取数量。仅空白且没有自定义代理的 Profile 消费预热实例，使用后不回池。保留已有 Profile 和代理的请求冷启动。预热不建立外部网站登录。

## 增量观察

POST /observe 或 MCP browser_observe 使用 mode=diff，优先传上次完整 stateCursor 到 since_cursor，兼容 since_state_version。保留最近 8 个不同版本。fullRequired 为真时用 summary 整体替换并记录新游标，否则按 removed_target_refs 删除、upserted_targets 更新。动作使用 element_id，跨文档重新观察。

## 批处理

POST /act-batch 或 browser_act_batch 的 steps 包含 1–20 个动作，支持 {"action":"wait","wait":{"mode":"app_condition","text":"完成","timeout_ms":2000}}。max_duration_ms 默认 60000，上限 180000，包含在途步骤。返回 steps 的零基 index、status、durationMs、error。默认遇错停止，超时或 CONTROL_BUSY 强制停止。单次 /act 上限 30 秒，独立 /wait 由 LITE_DEFAULT_WAIT_TIMEOUT_MS 和 LITE_MAX_WAIT_TIMEOUT_MS 控制，默认 300000 和 900000。

## 生命周期与资源

LITE_MAX_SESSIONS 默认 4（1–64），LITE_IDLE_TIMEOUT_SECONDS 默认 900（30–86400）。在途操作保护空闲期，等待超时后重新计时。POST /close 使用 hibernate=true 休眠。下次操作按原 Profile 启动，Chromium 恢复上次会话，崩溃恢复也按需进行。POST /profile 使用 action=save 或 restore 加 checkpoint_id。站点主动注销、清理浏览数据和突发崩溃前未落盘内容无法保证恢复。

LITE_TAB_LIMIT 默认 8，限制 open_tab，不限制网页自行打开的窗口。仅 Linux 可配置已委派给服务用户的 LITE_CGROUP_ROOT，并启用每浏览器 LITE_CPU_MILLIS、LITE_MEMORY_MIB、LITE_PID_LIMIT（默认 600、1280、192）。未指定委派目录时显式请求硬限制会拒绝启动。macOS 只执行会话、动作开页限制和压力背压。
