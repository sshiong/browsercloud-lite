# 远程观看和输入

单机和 A 节点共用 `GET /api/v1/lite/sessions/{id}/screen`，使用管理员 Bearer 认证。跨机使用 WSS，在 A 创建会话时指定 `interactive: true`，选择允许交互的同区域节点。令牌只放在请求头。画面可能含敏感信息。

| 用途 | 查询参数 | 行为 |
| --- | --- | --- |
| 已有客户端 | 无 | 文本 JSON 内有 jpeg 和 metadata。观看上限 20 fps，成功接管或输入后的 500 ms 内该控制连接上限 60 fps |
| 低延迟控制 | `?format=jpeg` | 同样自动调整帧率。二进制消息只含 JPEG，所有指令回执仍是文本 JSON |
| 节约流量 | `?format=jpeg&fps=5` | 固定上限 5 fps，接管也不提帧。fps 可独立指定 1–60 的整数，format 支持 json 或 jpeg |

静止时可没有新帧。每个活动页共享一条 Chrome 采集流。新观看者可以收到最近画面，每个连接各自限速，落后时只取最新帧。限速作用在输出端，Chrome 仍可更快地产生帧。客户端也应丢弃过期画面。若需要 CDP 缩放和视口元数据，请保留 JSON 模式。JPEG 客户端须已知原始视口，按显示区域扣除留白后换算为原视口 CSS 坐标。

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
- 客户端需处理 ping 并持续读取。控制回执优先于下一张未发送画面，无法抢占已在传输的帧。回执队列满、写入阻塞超过 500 ms、心跳超时或切换页面会断开连接。

## 复验

构建 release 后执行 `python3 tests/remote.py`。用 `REMOTE_JSON=1` 测兼容格式，用 `REMOTE_BASE=/绝对路径/旧版二进制` 测旧版。每轮使用临时 A 和 B、独立 Chromium、动态测试页。连续点击 20 次，每次收到预期变色帧和回执后才发送下一次，最后校验标题计数。画面计时截至匹配帧接收，解码仅用于判定颜色。Agent 路径另测同目标、零移动时长的 10 次 REST 点击。新版还检查双观看者、接管交换、拖动保护和重复序号。暂停读取一秒仅模拟短暂停顿，未覆盖长时间公网拥塞。

## 接管时如何处理未完成的指令

观看端连接、重连和输入地址都不应自行发送 takeover。只有点击控制按钮才发送 takeover 或 release，按钮状态以服务回执为准。独立 WebSocket 的 control 只表示本连接持有控制权。

- 已经拿到输入锁的单步先结束。接管成功时，同会话的 turn、turn-once、act-batch 中尚在等待的步骤或接下来的步骤会以 CONTROL_CHANGED 或 CONTROL_BUSY 停止，即使 stop_on_error=false 也不再发送后续输入。独立 observe 和只读 wait 仍然可用。
- 调用方保留原任务目标和完成记录。turn 的 completed 表示已完成的前缀，failed.index 从 0 开始。不要重放已经执行的动作。使用原幂等键查询的是原结果，不能把它当成交还后的页面。
- Rust SDK 提供 reply.interrupted_by_control() 和 session.observe_after_handoff().await。交还后用后者丢弃旧元素缓存，获取完整最新视图，再按当前页面判断剩余任务是否还需要执行。对不确定的提交先核对业务结果。新的操作使用新的幂等键。服务不自动重放请求，不代替调用方保存业务目标。

tests/remote.py 用真实 Chromium 执行点击、等待、点击序列。在第一步后接管并由真人满足等待条件，交还后以同一个键查询原结果，再重新观察。应只有两次点击，旧批次的最后一步不会执行。
