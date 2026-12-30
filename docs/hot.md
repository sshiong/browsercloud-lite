# 重复观察、输入和内存实测

基线 9a342fe，优化版 1bdb43d。macOS arm64，非 root，Headless Shell 1234，release，保留 Chromium 沙箱。所有时间均为回环 HTTP 测量，不含 LLM 和跨公网耗时。

## 改动

- state-collector 在同一页面的 CDP 连接上保留一个采集函数引用，使用 Runtime.callFunctionOn 传递目标路径与采集上限。每次重新遍历当前 DOM，前后检查 loader。切换标签、文档、连接或中断采集后舍弃旧引用。首次采集直接执行，复用时才安装。只读失败可以重新采集，点击或输入不会随之重放。
- BrowserContext 复用浏览器连接。每次确认新鲜的 Target.getTargets 结果，只接受匹配的 browserContextId。单标签省去版本查询、握手和列表请求，多标签继续按原顺序显示。失败仍需验证归属。
- 临时共享宿主跳过恢复上次会话，Headless Shell 不再额外启动一个永远不用的默认空白页。独立进程和持久 Profile 的启动方式不变。

## 串行复测

同机分开执行，表中为 P50 / P95 毫秒。

| 请求 | 9a342fe | 1bdb43d |
|---|---:|---:|
| 独立进程重复观察 | 1.721 / 2.052 | 1.140 / 1.451 |
| 共享进程重复观察 | 2.581 / 3.067 | 1.342 / 1.616 |
| 独立进程三步，页面等待 45 ms | 75.11 / 76.12 | 66.61 / 74.24 |
| 共享进程三步，页面等待 45 ms | 74.93 / 76.15 | 66.50 / 67.83 |
| 独立进程三步，同步页面 | 33.22 / 34.28 | 16.82 / 32.76 |
| 共享进程三步，同步页面 | 33.41 / 34.42 | 16.54 / 25.77 |

独立进程默认三步 brief 响应中位数均为 58 tokens。单独运行 100 轮普通 turn，主服务 CPU 时间每轮 4.3 到 4.2 ms，RSS 14432 到 14512 KiB。较短的首次 35 轮测试与其他验收有重叠，CPU 时间从 4.29 到 5.14 ms，同步页三步 P50 从 33.20 到 24.17 ms。原始记录保留在 first_run。不能据此推断稳定的 CPU 降幅或所有页面都能提速两倍。

完整验收、143 项 Rust 测试、严格 Clippy 和共享模式专项测试通过。热路径测试还验证点击生效及导航后返回新标题。实际输入仍包含目标、悬停、焦点和遮挡检查。

## 实测范围

300 轮连续 brief 只读 turn 前先预热 4 轮。新版本通过 `/metrics` 的 `browsercloud_lite_probe_request_bytes_total` 统计 DOM 探测方法请求 JSON 的累计字节。旧版本没有该计数器，使用基线代码的 `snapshot_request(None)` 按普通 200 控件预算生成，得到每次 24746 字节。新版本两种模式首次对照的 300 轮合计分别为 50400 和 50700 字节，每次 168 和 169 字节。两边每种模式的快照通道仍为 900 次 CDP 请求，含文档校验。约 146 倍的差距仅指预热后的单次探测请求体，不包括返回数据、加载时安装脚本、其他 CDP 方法、WebSocket 帧或网络往返。

三步 turn 交替执行普通与 brief 各 50 轮，逐次验证输入、点击、完成标题和返回增量。默认网页点击后设置 45 ms 计时器。同一脚本另测同步页面，保留等待条件和全部输入复核。两种页面单独对照，不能将 45 ms 直接从测量结果中扣除。Token 按 o200k_base 计数。

八会话共享模式，每进程最多 4 个上下文。Chromium 子进程树从 16 个进程、1252048 KiB RSS 合计降到 14 个、1111696 KiB，降幅约 11.2%。单会话从 5 个进程降到 4 个。RSS 会重复计算共享页，不代表物理内存。主服务二进制从 5924752 增到 5957824 字节。未验证有头、Oracle 和 Linux PSS。

## 复现

指定可用的 CHROMIUM_PATH，准备 websockets、Pillow 和 tiktoken。用同一版本测试脚本，分别将 BUILD 设为对应的 target 子目录名称。

```sh
bash tests/accept.sh
bash tests/context.sh
BUILD=release bash tests/hot.sh
BUILD=release PERF_ONLY=1 SAMPLES=100 python3 tests/agent.py
```

[原始记录](hot-results.json) 中 hot 的 ms 为 P50、P95、P99，brief_ms 为 P50、P95，单位毫秒。CPU 时间仅计 Rust 主服务。资源快照数组依次为服务 RSS KiB、服务 CPU 百分比、子进程数、子进程 RSS 合计 KiB 和子进程 CPU 百分比之和。
