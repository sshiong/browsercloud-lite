# BrowserCloud Lite

独立四 crate 工作区，源自 sshiong/agent-browser-cloud 的 34444ded，包含 d11efbf9、f58bf68a。仅保留 L0，不接入企业 OpenAPI。使用非 root 用户和 Rust stable，运行 cargo build --release -p lite-server。配置绝对路径 CHROMIUM_PATH、私有 LITE_DATA_DIR、LITE_BIND_ADDR（优先于 LITE_PORT，默认回环 8130）。首次启动通过进程环境注入随机 LITE_BOOTSTRAP_TOKEN。只通过受信本机或加密通道使用。

所有会话接口以 /api/v1/lite/sessions/{sessionId} 为前缀，使用 Authorization Bearer 和 JSON。POST /api/v1/lite/sessions 接受 start_url、allowed_private_hosts（管理员）等，POST /observe 接受空对象。GET /healthz 无须认证。

## 画面和输入

默认 headless，LITE_HEADED=true 使用本机桌面或已启动的 Xvfb DISPLAY。管理员 GET /screen 升级 WebSocket。帧为 JSON jpeg（base64）和 CDP metadata，原视口 CSS 坐标，最高 20 fps，只在有变化时发送，静止时无帧。客户端须处理 ping。写阻塞 500 ms、心跳超时、页面切换或断开时结束。页面切换后请重连。画面可能含敏感内容。

按顺序发送 {"op":"takeover"}、{"op":"move","x":30,"y":25}、{"op":"click"}、{"op":"release"}。也支持 down/up 携带 button，key_down/key_up 携带 key，text 携带 text，wheel 携带 dx、dy。每条回复 ok、control。接管及归还释放按键和按钮。控制期间代理动作或导航返回 409 CONTROL_BUSY，交还后调用者重试。原始 /cdp 可绕过文件和动作限制，仅在 LITE_TRUSTED_CDP=true 下允许可信管理员独占控制，使用后断开再接管。

tests/smoke.py 仅作本机验收，需 Python 3 和 websockets 16。每次用独立临时目录和随机凭据。

POST /act 支持 action 为 hover、click、drag，target 使用 element_id。duration_ms 默认分别为 80、64、240，最长 5000。拖动提供 end_target 或 delta_x、delta_y，移动采用平滑插值。
