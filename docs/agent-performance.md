# Agent 操控开销实测

最新版本与 69c56e7 的同机回归、延迟回退及适用范围见[优化报告](optimization.md)。

在 macOS arm64 上用 Rust stable 1.97.0 release 和 Google Chrome 159.0.8154.59，先后运行 [7f62870](https://github.com/sshiong/browsercloud-lite/commit/7f62870e2028649ad5266f05acf0813dff8f570e) 和当前服务。结果见[原始汇总](agent-release.json)。

同一受控页面包含 52 个控件。每轮输入不同文本，点击提交，等待页面延迟 45 ms 写入包含文本和递增计数的标题，然后检查结果。各模式预热一次，之后 30 次。都使用持久 HTTP 连接、活跃浏览器和零额外鼠标移动时长。时间包含请求、浏览器执行、页面等待和客户端读取。没有调用外部 LLM，不含建会话或模型推理，不代表跨机网络延迟。

| 路径 | 请求数 | P50 | P95 | 每轮响应体中位数 | 服务 CPU 时间均值 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 原版完整观察、批量执行、完整观察 | 3 | 302.12 ms | 317.92 ms | 45,679.5 B | 27.67 ms |
| 新版相同接口 | 3 | 122.38 ms | 137.57 ms | 45,676 B | 18.67 ms |
| 新版 turn，使用增量视图 | 1 | 100.45 ms | 120.82 ms | 194 B | 13.67 ms |
| Rust SDK 调用 turn，包含生成模型输入 | 1 | 100.10 ms | 116.41 ms | 见上行的同协议实测 | 未单独采集 |

新版原接口也受益于等待策略和采集复用。使用 turn 后，首次响应从 45,530 B 降至 2,319 B，后续只报告有变化的控件。SDK 的 for_model() 输出序列化后中位数为 94 B，游标和路由由客户端管理。这里的字节数没有换算为模型 token。新接口只返回任务需要的紧凑视图，默认最多 30 个控件，原版观察包含完整目标结构，二者输出信息量不同。服务 CPU 来自 macOS ps 的进程累计时间差，精度 10 ms，除以 30，排除 Chromium、调用方和模型。

## 实现与回归

- 复用每会话的 CDP 只读快照连接和静态采集脚本。复用前匹配 Page，读取前后验证文档身份。取消或错误时丢弃连接。输入绑定到产生坐标的 Page，消除第二次查询活动标签页的竞态。
- 当前页面状态和最近八个版本通过 Arc 共享。批量等待直接检查上一步确认的快照，成功时返回已采集状态。元素和应用条件从 16 ms 开始检查，长期未满足时放缓到 400 ms。动作前仍单独读取实时几何位置。
- 修复已有文本时 fill 追加内容及 clear 未选中全部文字的问题。真实页面检查清空、替换和提交后的文本。模拟 CDP 收到插入命令后断开，验证服务返回 INPUT_ACK_UNKNOWN 且不重发。
- 等待超时后重新采集页面，检查失败的零基步骤编号、真实标题和后续动作未执行。另测重名控件拒绝、敏感字段省略、过滤范围变化、失效游标恢复和 MCP 入口。

## 复测

在仓库根目录执行 `bash tests/accept.sh` 完成构建和全量回归。使用同一个新版 [tests/agent.py](../tests/agent.py) 对比两份 release 二进制。将 OLD_BINARY 指向独立保存的 7f62870 版 browsercloud-lite。

```sh
SAMPLES=30 BASELINE=1 AGENT_SERVER="$OLD_BINARY" python3 tests/agent.py
SAMPLES=30 python3 tests/agent.py
```

SDK 用法见 [Rust SDK 手册](../sdk/rust/README.md)。

## 2026-12-16 元素标识与稳定性指纹

macOS arm64 release，基线 153564e，同一 Chromium Headless Shell（Playwright build 1234）和本机 HTTP 长连接。旧程序直接启动 Shell 遇到 CDP 无页面，比较时用临时启动脚本补 about:blank。新版直接使用可执行文件。标准 Chromium 启动参数不变。每轮含 45 ms 页面等待，未测跨国网络或模型推理。

| 测量项 | 基线 | 本轮 |
|---|---:|---:|
| 服务二进制，字节 | 8,004,112 | 7,939,600 |
| 52 控件 turn P50 / P95，ms | 78.68 / 84.88 | 76.31 / 83.35 |
| 52 控件 turn 服务 CPU，ms | 9.25 | 7.25 |
| 52 控件三请求 P50 / P95，ms | 92.02 / 94.42 | 92.28 / 95.59 |
| 192 控件 turn P50 / P95，ms | 111.70 / 121.62 | 100.75 / 109.77 |
| 192 控件 turn 服务 CPU，ms | 24.0 | 17.5 |
| 192 控件 turn 后服务 RSS，KiB | 18,368 | 17,856 |
| 192 控件三请求 P50 / P95，ms | 141.45 / 148.70 | 133.93 / 145.69 |

运行 tests/agent.py，52 控件按新旧旧新各 20 次取两组统计量均值。192 控件用 BENCH_OPTIONS=188 PERF_ONLY=1，每版各 20 次。CPU 取服务进程累计时间差，不含浏览器。小页面三请求路径略慢，空闲 RSS 有几十 KiB 波动。52 控件 SDK 返回中位数均为 94 字节。

LITE_MEASURE_IDENTITY=1 cargo test --release -p state-collector snapshot_identity_compatibility -- --nocapture 用 500 个合成元素测 ID、引用和 DOM 指纹，201 次 P50 从 3.144 ms 降至 1.058 ms。直接编码摘要并借用 JSON 字段，旧版输出作为回归断言。真实页面 500 控件时两版均触发 200 候选截断，按名称定位返回 LOCATOR_SNAPSHOT_INCOMPLETE，保留歧义保护。

本机 tests/remote.py 经双进程 TLS，20 次点击到画面更新中位数 17.33 ms，最大 96.71 ms。接管交还、慢观看者、拖动保护和 tests/replay.py 并发及重启幂等检查通过。
