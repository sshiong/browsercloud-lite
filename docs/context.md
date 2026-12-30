# 无头临时会话与输入延迟

[最新实测与复现方法](hot.md) 覆盖重复观察、输入等待和共享进程内存。

## 选择运行模式

REST `POST /api/v1/lite/sessions` 和 MCP `browser_create` 接受以下参数。Rust SDK 使用 `client.open_context(options).await?`，操作和关闭沿用 Session 接口。

```json
{"isolation_mode":"context","start":true,"idle_timeout_seconds":120}
```

默认 `process` 保留独立进程、持久 Profile、文件交付和代理能力。`context` 用于可丢弃、同一信任边界内的任务。

- 只在相同 Agent 和令牌内复用进程。每个会话创建真实的 CDP BrowserContext、初始页和独立回环出口守卫。节点总容量和令牌额度按会话计算。`LITE_CONTEXTS_PER_BROWSER` 默认 4，范围 1–16。Linux cgroup 限额按共享进程组生效，组内仍可能争用资源。
- 标签发现同时匹配 context ID 与 target ID，输入直接绑定已确认页面。Cookie 和 localStorage 在同一会话的标签间共享。独立的临时会话不能互相切换、关闭或输入。保留管理员操作权限。对不互信的工作负载使用独立进程。
- 只支持立即启动、无头、默认视口和无自定义上游代理。禁用原生 CDP 代理、下载、文件交付、窗口尺寸修改、持久 Profile、检查点、迁移和休眠。固定代理节点应继续使用 process。内网仍需授权，临时会话的授权随会话结束失效。数据库中的会话记录与审计仍保留。
- 关闭、空闲到期和服务重启后会话结束。最后一个会话退出时停止组进程并清理临时目录。进程崩溃时本组会话失效，其他组可继续使用，新任务可重新分配。调用方须从业务检查点恢复，不重放结果未知的操作。异常断电后的目录清理未验证。进程组分配和释放串行，普通会话操作不取分配锁。

## 同机实测

macOS arm64 非 root，release，沙箱开启，chrome-headless-shell 1234，受控本地页面。表中为一次逐个建会话并观察后的服务子进程树快照，单位为 KiB。RSS 累加会重复统计共享页，不能当作物理内存节省量。

| 会话 | process 进程数 | context 进程数 | process RSS | context RSS |
|---:|---:|---:|---:|---:|
| 1 | 4 | 5 | 250576 | 345296 |
| 2 | 8 | 6 | 522480 | 439200 |
| 4 | 16 | 8 | 1092112 | 625152 |
| 8 | 32 | 16 | 2182080 | 1249296 |

八会话共享模式 RSS 合计下降 42.7%，另一次运行从 2173872 降至 1252544 KiB。单会话共享模式占用更高。未推算 Linux PSS、真实公网延迟或长期吞吐量。服务二进制从 5875120 增至 5924752 字节。

## 三步 turn

同一脚本交替执行普通和 brief 各 50 轮。每轮输入、点击并等待页面延迟 45 ms 改标题。下表使用 process 模式，取 brief HTTP 往返时间。测试不计模型生成时间。

| 版本 | P50 ms | P95 ms | 增量响应 tokens 中位数 |
|---|---:|---:|---:|
| 69c56e7 | 66.73 | 103.34 | 59 |
| a61997e | 100.84 | 108.00 | 58 |
| 本次 | 74.92 | 76.02 | 58 |

相对 a61997e 中位时间减少 25.7%，仍比早期版本慢 8.19 ms。输入复核只对目标与可能重名的候选计算几何信息，保留文档、标签、遮挡、歧义和焦点校验，不再发布中间快照。标题条件在隔离脚本环境内短暂监听变化，超时回退轮询，命中须完整确认。回包使用 o200k_base 计数。共享模式 SDK 另测 20 轮 P50 75.08 ms，P95 75.91 ms。

## 复现

配置绝对路径 CHROMIUM_PATH，使用非 root 用户。需要 Python、websockets、Pillow，成本测试另需 tiktoken。

```sh
bash tests/accept.sh
bash tests/context.sh
BUILD=release python3 tests/smoke.py context_idle
BUILD=release python3 tests/smoke.py tokens
```

[分阶段记录](context-results.json) 中资源数组依次为服务 RSS、服务 CPU 百分比、子进程数、子进程 RSS 合计、子进程 CPU 百分比合计。context 的缓存统计只看普通 cache 目录，不用于对比磁盘。基线测试使用相同脚本，base 指 a61997e，b69 指 69c56e7。

代码版本 1c15382。完整验收退出 0，工作区和 SDK 共 143 项 Rust 测试通过，格式及严格 Clippy 通过。Profile 并行回归曾因固定等待 100 ms 错过保存窗口，改为检测 HIBERNATED 或 RESTORING 再检查另一会话。专项测试覆盖共享进程崩溃、跨会话标签拒绝、Cookie 与本地存储、文件与检查点拒绝、SDK、接管及内网授权。空闲阈值设为 30 秒，实测约 39.86 秒结束空闲会话，另一会话可继续使用。重启后无临时会话和补建 Profile。
