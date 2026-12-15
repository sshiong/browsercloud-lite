# 四 crate 本机验收记录

2026-12-15，macOS arm64，非 root，Google Chrome 159.0.8154.59，Rust stable 1.97.0。独立 Git 仓库的 upstream 指向同级 agentbrower。导出基准为 34444ded3c07269c03cd3b598cb89c4dde93edd5，保留 d11efbf9 的操作保护、迁移和 Profile 锁以及 f58bf68a 的等待配置。未启动 Docker。未使用站点账号、生产代理或真实凭据。

cargo metadata 确认 4 个包和 4 个二进制。cargo tree 无 tonic、prost、object_store、AWS SDK 和 storage-helper。工作区 test 128 项通过，无忽略。fmt、严格 Clippy、check 和 release 构建均通过。

每个阶段以独立临时库和回环测试页进行，经 HTTP 检查健康、创建 RUNNING 会话、观察按钮和文本框的 element_id。初轮记录见 [debug 日志](results.jsonl)，最终验收见 [release 日志](release.jsonl)。早期画面测试从 1 次点击扩为 5 次后旧断言失败，已按真实事件序列修正。预热首次失败的原因是运行时拒绝 warm_ 前缀，已改为 ses_warm_。以下为 release 实测，均为本机短样本。

| 项目 | 结果 |
| --- | --- |
| 画面和接管 | 动态页面无头 19.45 fps，有头 19.38 fps。各 5 次点击至接收并解码变色 JPEG 分别为 33.84–52.80 ms、47.71–105.55 ms。接管阻止同会话输入，独立会话可点击。交还释放 Shift，断开释放 Alt。 |
| 轨迹 | REST 点击 103.05 ms，240 ms 拖动的动作耗时 268 ms，15 次移动，终点 (197,111) 误差 0 像素，事件顺序正确。 |
| 文件 | 表单可读合成文件。路径穿越、符号链接、9 MiB 上传被拒。正常下载字节相同，跨会话和重复领取失败，9 MiB 下载未交付且清理。 |
| 预热 | 预热池 481.6 ms 就绪，热创建 203.2 ms，同轮冷创建 526.1 ms。创建时间包含本地页导航，未包含随后 observe。满 2 个会话后新请求被拒。 |
| 增量观察 | REST 与 MCP 覆盖输入后稳定 ID、增量值、历史淘汰和错误游标全量恢复。 |
| 批处理 | MCP 点击、输入、条件等待、滚动分别 97、21、8、13 ms。REST 错误停在索引 1，350 ms 超时预算实际返回 357 ms。 |
| 持久性与资源 | 会话满额保存和恢复期间另一浏览器完成观察，限制开页生效。杀掉测试 Chrome 后再 observe 用 669.2 ms，服务正常重启后仍读到合成 Cookie 与 localStorage。42.04 秒等待没有被 30 秒空闲阈值打断，结束后 37.24 秒休眠并成功唤醒。两 Agent 配额、管理员加入、重授权、一次和永久私网授权均通过。旧 SQLite 补录及撤销持久化由 store 单测覆盖。 |
| 出站 | 本机 SOCKS5 用户名密码和自签 TLS CONNECT 均经 3 次导航及一次休眠重启保持对应出口标记，错误指纹在认证前被拒。SQLite 未出现合成代理密码。未授权私网和元数据请求不触达 HTTP 上游由 egress 单测覆盖。 |

## 尚未验证与运行限制

- 本机没有验证 Linux Xvfb、cgroup v2 实际 CPU、内存、PID 强制限额、弱网长稳或公网供应商出口。TLS 指纹约束代理身份，实际出口和私网访问还需可信代理执行 ACL。
- 预热与冷启动各为同轮一个样本。登录态仅验证本机合成数据和正常服务重启，未做跨天长稳或服务强杀时预热目录交接验证。
- 下载采用 CDP 进度事件取消，硬磁盘上限需文件系统配额。服务遭强杀可能遗留临时目录。原始 CDP 默认关闭，启用后只能交给受信管理员。
- 接管作用于输入。已开始的动作到达边界后才交出控制，忙时调用者等待交还后重试，不自动重放未完成批次。

## 多节点补充验收

同一 macOS 环境使用 release 二进制分别启动 A、B、C，两个浏览器节点共用 TOML，独立数据目录。执行 tests/accept.sh 通过，包括 130 项 Rust 测试、10 组原有浏览器回归及 tests/fleet.py。另一次独立执行 tests/fleet.py 也通过。全量执行中 B 与 C 同时过屏障耗时 1024 ms，B 登录态迁往 C 并继续操控耗时 1092 ms。通过 A 到 B 的回环 HTTPS 长连接各测 10 次，observe diff 中位数 5.8 ms，act hover 中位数 16.0 ms。站点服务端验证 HttpOnly Cookie，前端验证 localStorage。回执丢失用测试库回退 A 的路由记录模拟，C 已占满 2 个名额，重试取得同一会话。

[结构化结果](fleet-release.json) 还记录了探测超时、停机切换、接管、加密套件、批量动作与 stdio bridge。仅覆盖受控回环站点，未验证跨机公网时延、异构系统 Profile 兼容性或第三方登录策略。

## 原生 Rust SDK 和 Agent 单轮执行

tests/accept.sh 全量通过。服务端 131 项、独立 SDK 1 项 Rust 测试通过，无忽略。单机 10 个阶段、双节点和 Agent 集成测试均通过。SDK 以 A 的证书和令牌并行观察 B、C，单机及 A 均通过 browser_turn 调用。真实 Chrome 验证覆盖 clear、fill、提交、按标题等待、同名拒绝、敏感字段省略、游标重建，以及失败后停止和读取实时状态。见[30 轮性能对照](agent-performance.md)和[验收结果](agent-release.json)。
