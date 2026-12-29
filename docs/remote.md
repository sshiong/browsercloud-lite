# 远程观看和输入

单机和 A 节点共用 `GET /api/v1/lite/sessions/{id}/screen`，使用管理员 Bearer 认证。跨机使用 WSS，在 A 创建会话时指定 `interactive: true`，选择允许交互的同区域节点。令牌只放在请求头。画面可能含敏感信息。

| 用途 | 查询参数 | 行为 |
| --- | --- | --- |
| 已有客户端 | 无 | 文本 JSON 内有 jpeg 和 metadata。观看上限 20 fps，成功接管或输入后的 1500 ms 内该控制连接上限 60 fps |
| 低延迟控制 | `?format=jpeg` | 同样自动调整帧率。二进制消息只含 JPEG，所有指令回执仍是文本 JSON |
| 节约流量 | `?format=jpeg&fps=5` | 固定上限 5 fps，接管也不提帧。fps 可独立指定 1–60 的整数，format 支持 json 或 jpeg |

静止时可没有新帧。每个活动页按 max_width 和 max_height 组合共享 Chrome 采集流。新观看者可以收到最近画面，每个连接各自限速，落后时只取最新帧。共享流按最高需求调整。低帧率（≤15 FPS）连续快速出帧时也调节 CDP everyNthFrame，静止后恢复逐帧以补末帧。Chrome 采集率仍可能高于发送率。纯观看不阻止空闲休眠。见[采集和传输实测](optimization.md)。客户端也应丢弃过期画面。若需要 CDP 缩放和视口元数据，请保留 JSON 模式。JPEG 客户端须已知原始视口，按显示区域扣除留白后换算为原视口 CSS 坐标。

## 帧率和传输

- 观看端可以固定选择 60 fps。自动模式下，静止时 Chromium 可能完全不发帧，输入后 1.5 秒内上限 60 fps，其他时间上限 20 fps。刷新率和网络吞吐仍会限制实际帧率。
- A 转发 `?format=jpeg&quality=40&max_width=480&max_height=360` 到浏览器节点。画质为 20–95，默认 70。宽度范围 320–3840，高度 240–2160。尺寸仅限制采集图，不改变网页视口。内置界面采用原尺寸映射输入，自动画质仅使用成功输入回执来估算延迟。自行缩小画面的客户端需按原始视口换算输入坐标。
- 同一页保留原尺寸以及最多两种缩放配置，同尺寸共享编码及画质设置，帧率各自独立。超出时拒绝新尺寸的握手，直连返回 429，A 的上游握手失败目前返回 502。单连接可发送 `{"op":"stream","fps":60,"quality":58}`，fps 为 0 恢复自动，省略某项会保留其设置。
- `python3 tests/stream.py` 测试双尺寸与共享上限。`LIMIT_LINK=1 python3 tests/stream.py` 在本机模拟下行上限 16 Mbps，测 WebSocket 握手完成至首张 JPEG 收齐，包含编码及调度，不含显示解码。设 REMOTE_BASE 为旧二进制路径可采集对照。

## 接管示例

逐条发送文本消息。先等待 takeover 返回 ok 和 control 均为 true，再发送输入。

```jsonl
{"op":"takeover","seq":1}
{"op":"click","x":70,"y":40,"seq":2}
{"op":"release","seq":3}
```

- 传入 x 和 y 可在一条命令中移动并点击，省去客户端等待 move 回执的往返。也可同时省略两者以点击当前位置。拖动中不能 click，重复 down 或未按下就 up 会失败。
- seq 可选。推荐同一连接所有命令使用严格递增的非负整数。服务回显 seq，重复或倒序返回 `STALE_SEQUENCE`。失败的命令也会占用序号。无 seq 的消息不参与去重，重连后不保留序号。
- 每个回执包括 ok 和 control。ok 表示输入调用成功，业务结果请检查画面或 observe。收到 `INPUT_ACK_UNKNOWN` 或断线丢失回执时先检查页面，避免重复提交。
- 真人控制期间，同会话 Agent 输入返回 409。观察不会重新绑定输入设备。release 或断线后服务端尝试释放按键和鼠标，Agent 再从最新观察继续。原始 CDP 管理接口不适用此协议。
- 客户端需处理 ping 并持续读取。控制回执优先于下一张未发送画面，无法抢占已在传输的帧。回执队列满、写入阻塞超过 500 ms、心跳超时或未订阅 tabs 时切换页面会断开连接。

## 复验

构建 release 后执行 `python3 tests/remote.py`。用 `REMOTE_JSON=1` 测兼容格式，用 `REMOTE_BASE=/绝对路径/旧版二进制` 测旧版。每轮使用临时 A 和 B、独立 Chromium、动态测试页。连续点击 20 次，每次收到预期变色帧和回执后才发送下一次，最后校验标题计数。画面计时截至匹配帧接收，解码仅用于判定颜色。Agent 路径另测同目标、零移动时长的 10 次 REST 点击。新版还检查双观看者、接管交换、拖动保护和重复序号。暂停读取一秒仅模拟短暂停顿，未覆盖长时间公网拥塞。

## 接管时如何处理未完成的指令

观看端连接、重连和输入地址都不应自行发送 takeover。只有点击控制按钮才发送 takeover 或 release，按钮状态以服务回执为准。独立 WebSocket 的 control 只表示本连接持有控制权。

- 已经拿到输入锁的单步先结束。接管成功时，同会话的 turn、turn-once、act-batch 中尚在等待的步骤或接下来的步骤会以 CONTROL_CHANGED 或 CONTROL_BUSY 停止，即使 stop_on_error=false 也不再发送后续输入。独立 observe 和只读 wait 仍然可用。
- 调用方保留原任务目标和完成记录。turn 的 completed 表示已完成的前缀，failed.index 从 0 开始。不要重放已经执行的动作。使用原幂等键查询的是原结果，不能把它当成交还后的页面。
- Rust SDK 提供 reply.interrupted_by_control() 和 session.observe_after_handoff().await。交还后用后者丢弃旧元素缓存，获取完整最新视图，再按当前页面判断剩余任务是否还需要执行。对不确定的提交先核对业务结果。新的操作使用新的幂等键。服务不自动重放请求，不代替调用方保存业务目标。

tests/remote.py 用真实 Chromium 执行点击、等待、点击序列。在第一步后接管并由真人满足等待条件，交还后以同一个键查询原结果，再重新观察。应只有两次点击，旧批次的最后一步不会执行。

## 多会话和标签页

Rust 二进制内置 `GET /viewer`。单机填写管理员令牌，多节点填写 A 的访问令牌。静态页面本身无会话数据，列表、创建、画面和命令都要鉴权。只使用受信的 HTTPS 或本机回环安全隧道，同源访问，单机须符合 LITE_ALLOWED_HOSTS 和 LITE_ALLOWED_ORIGINS。浏览器 WebSocket 握手用 lite-v1 和第二个子协议携带 Base64URL 无填充的令牌。服务只回显 lite-v1。编码不提供加密，代理不得记录 Authorization 或 Sec-WebSocket-Protocol。页面不把令牌写入 URL 或浏览器存储。原生客户端继续使用 Bearer。

- 左侧新建浏览器为新会话和独立 Profile。A 使用 interactive=true。每个窗口只订阅当前会话。切换时断开旧流并释放人工控制，新会话默认观看。多个窗口分别接管不同会话可并行操作。后台会话仍受空闲回收影响。断开不会删除会话。
- 顶部加号在当前 Chromium 打开 about:blank，沿用当前会话、Profile 和出口。同源页面按 Chromium 规则共享 Cookie 和 localStorage。接管后悬停在标签上即可显示关闭键，键盘聚焦关闭键时也会显示。触屏直接显示关闭键。仅剩一个标签时隐藏关闭键，服务端拒绝关闭最后一个标签。LITE_TAB_LIMIT 默认 8，限制主动开标签。页面脚本弹窗仍由浏览器和现有资源策略处理。
- Agent 可调用 POST /observe 或 MCP browser_observe，传 mode=tabs，仅返回 sessionId、tabs、activeTabId 和 tabLimit。每个标签含 tab_id、title、url 和 active。标签 ID 只在当前运行中的会话内使用。标题和 URL 可能敏感。使用 /act 或 browser_act 的 open_tab + tab_url、switch_tab + tab_id、close_tab + tab_id。跨标签后重新观察，不要沿用原页面元素 ID。
- 观看端在 /screen 建连后发送 tabs 订阅。服务在标签命令完成和控制权变化时通知，也会在 5 秒心跳检查网页自行产生的变化。发出 tabs 后，接管、输入和修改标签必须带 expected_tab，值取最新 activeTabId。release 无需此字段。页面变化时 STALE_TAB 拒绝旧操作。修改标签须先取得控制权。switched=true 时清掉旧图，等待后续新帧再允许点击。跨标签时连接和控制权保留。history 的 delta 为 -1、1、0 时分别后退、前进和刷新当前页。

下例中的 T1、T2 换成回执返回的 ID，每次等待回执后再发下一条。

```jsonl
{"op":"tabs","seq":1}
{"op":"takeover","seq":2,"expected_tab":"T1"}
{"op":"open_tab","seq":3,"expected_tab":"T1"}
{"op":"navigate","seq":4,"expected_tab":"T2","url":"https://example.org"}
{"op":"switch_tab","seq":5,"expected_tab":"T2","tab_id":"T1"}
{"op":"close_tab","seq":6,"expected_tab":"T1","tab_id":"T2"}
{"op":"release","seq":7}
```

运行 `python3 tests/tabs.py` 验证 A/B TLS 转发、会话隔离、同源存储共享、双控制连接、目标页颜色、历史记录、最后标签保护、过期点击及 Agent 切换推送。测试使用独立临时凭证和受控网页，计时包含收到 JPEG 和检查切换帧像素，不代表公网延迟。
