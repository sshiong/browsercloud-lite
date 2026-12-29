# Lite 性能与可靠性回归

macOS arm64，非 root，Rust release，Playwright 缓存的 chrome-headless-shell 1234，保留沙箱，受控回环页面。基线 69c56e7，对照 ae2e14d，后续 6e2c657 增加事件唤醒、MCP 发现和被动观看测试。各阶段结果见[原始数据](optimization-results.json)。样本为单机短测，不预测公网或有头性能。

## 实测

| 测项 | 69c56e7 | ae2e14d |
|---|---:|---:|
| REST observe 50 控件，ms | 4.58 | 4.00 |
| 200 | 11.88 | 9.63 |
| 500 | 15.46 | 9.81 |
| 1000 | 29.20 | 9.74 |
| 3000 | 159.04 | 10.98 |
| 100 轮只读 turn P50/P95/P99，ms | 1.49/1.96/2.03 | 1.59/1.87/2.09 |
| 输入、点击、等待 brief P50/P95，ms | 67.64/112.48 | 99.98/108.41 |
| 双节点 WSS 点击至像素变化中位/最大，ms | 16.21/31.03 | 17.90/35.84 |
| 8 会话 Chromium 进程数 | 32 | 32 |
| 上述进程 RSS 合计，KiB | 2168528 | 2171200 |
| 服务 RSS，KiB | 14144 | 14512 |
| 浏览器合计 CPU 快照 / 服务 CPU 快照，% | 249.4 / 4.2 | 238.6 / 4.5 |
| 每会话实测缓存字节 | 1460 | 1460 |

每档 DOM 预读一次再取 9 次中位数，普通输出上限 200。只读新版本 100 轮记录 300 次快照通道请求，SQLite changed rows 增量 0。CPU 为启动期 ps 瞬时采样，RSS 累加会重复统计共享页，缓存不含整个 Profile。未证明稳态 CPU、内存或磁盘下降。

三步 turn 每种模式各 50 次，页面定时器 45 ms，移动时长设为 0。加上实时目标与焦点检查后中位数回退，6e2c657 事件唤醒复测仍为 100.01/104.58 ms，未隔离各项耗时贡献。o200k_base 对 HTTP 回包计数，非模型账单。基线到复测 brief 增量中位数均为 58 tokens。复测一次 tree 6288、完整 turn 902、brief 746、按 Submit 过滤 78。过滤缩小返回范围，不能替代全页观察。

| 目标 FPS | 原接收 FPS | 新接收 FPS | 新采集 FPS | 原/新 JPEG MB/s |
|---|---:|---:|---:|---:|
| 5 | 5.0 | 4.9 | 11.74 | 0.59/0.59 |
| 15 | 14.9 | 14.6 | 46.58 | 1.77/1.74 |
| 30 | 29.6 | 29.4 | 93.97 | 3.52/3.50 |
| 60 | 57.5 | 58.4 | 90.86 | 6.85/6.96 |

相同 800×600 动画，原版无采集计数。相同画质下带宽基本不变。另测已有缩放选项，800×600 Q70 到 480×360 Q40，约 59 FPS 时 JPEG 从 7.07 降至 1.95 MB/s，损失清晰度。仅统计 JPEG 载荷。被动连接 5 FPS 收到静止末帧，39.8 秒进入休眠，后续 observe 唤醒。

## 修改与边界

以下路径相对 crates，runtime 指 lite-server/src/runtime。

- state-collector/src 下共享 DOM 路径、TreeWalker 与单次 WeakMap，普通候选在 201 去重后停止计算，保留边界检查。region 局部结果允许区域外过期，不供输入。条件不满足时重采。deep_find 上限 4096，超限无法确认唯一性时拒绝。turn 的 visible_only 与 omit_values 仅裁剪响应。历史限制 8 份及 4 MiB 预算。MCP 成功结果可指定 params._meta["browsercloud.dev/result"] 为 text 或 structured，默认双格式。
- runtime/mod.rs、rest.rs、fleet/agent.rs 修复失败创建占额、取消交付与迟到分配。CLEANUP_PENDING 后台重试，保留原 Profile。节点迟到回收有 30 秒宽限，崩溃、超出宽限或交付后丢包仍需对账。无偏好节点先收集 35 ms 候选，必要时等后续节点，探测合并与短缓存不改变已有任务绑定。
- backpressure.rs 与 runtime/maintenance.rs 拒绝 QueueOnly 新任务，唤醒校验压力，检查内存、I/O 与磁盘余量。runtime/warm.rs 分离补池锁，固定代理不预热，空闲 300 秒回收。未实现按命中率连续调节。停机后限制本进程追踪的休眠缓存，不扫描删除归属无法确认的历史目录。
- runtime/actions.rs 输入前刷新，移动后复核，焦点重定向时拒绝输入。检查与网页变化仍存在竞态。dialog_monitor.rs 导航提示提前唤醒，条件等待退避至 1 秒，命中后完整确认。视觉稳定仍用原 PNG 比较。健康检查最多并行 4 个，成功探测复用 1 秒，始终检查进程。未统一全部 CDP 通道。
- store.rs 和 store/audit.rs 合并活动写入，普通成功审计有界批写。突然断电可能丢失尚未刷出的非关键事件，部分 SQLite 访问仍同步。runtime/screen.rs 与 viewer.html 按观看需求调整采集，后台降频，保留每连接发送限制和复制。
- runtime-supervisor 按代释放进程统计，回环 HTTP 池空闲寿命缩至 3 秒。500 次开关实验中仅按代统计的 2894693 末次服务 RSS 38112 KiB，另一次加入短连接池寿命后 14896 KiB。不同阶段样本不作纯单变量归因。本次对照版本尚未提供 BrowserContext，后续版本的实现和数据见 [共享模式回归](context.md)。
- /metrics 提供累计计数，可按采样间隔取差。快照与输入 CDP 计数未涵盖所有连接，区域尝试不等于命中。SQLite 变化行数不代表写事务数。进程树、缓存、分位数及 token 由测试工具补测。

## 低资源起步配置与复现

建议先用 LITE_MAX_SESSIONS=1、LITE_WARM_POOL_SIZE=0、LITE_IDLE_TIMEOUT_SECONDS=120，按实际内存与代理情况加量。观看从 JPEG 15 FPS、Q55 开始，交互提升到 30 FPS。按需启用一个预热实例并留出容量。未在 Oracle、Linux cgroup、有头模式或 24 小时连续负载下验证。

设置 CHROMIUM_PATH 为沙箱可用的绝对路径。测试工具需要 Python、websockets、Pillow，tokens 另需 tiktoken。测试站点对白名单 Headless Shell 开启 GET 恢复，不能推断任意站点或多标签自动恢复。

```sh
export BUILD=release
bash tests/accept.sh
for stage in dense region focus passive failure multi churn turns tokens waits soak; do
  python3 tests/smoke.py "$stage" || exit 1
done
FPS_MATRIX=1 python3 tests/stream.py
python3 tests/stream.py
python3 tests/tabs.py
LATE_ALLOC=1 python3 tests/fleet.py
```

## 最终回归

- 29e0781 的 tests/accept.sh 退出 0，工作区 142 项和 SDK 1 项 Rust 测试通过，包含格式、严格 Clippy 和 release 构建。预热领取 33.5 ms，冷启动 144.9 ms。等待 42 秒期间未休眠，空闲后可唤醒。Chromium 崩溃恢复 183 ms，服务重启和幂等回放通过。
- 本机 B/C 并行、B 到 C 迁移后测试站 Cookie 和 localStorage 登录验证、停 B 后选 C 通过。API 保持 UNVERIFIED，只有测试站验证了登录。慢节点超时及延迟回收另测通过。接管与交还、慢观看者并行通过，20 次点击到画面变化中位 16.9 ms，最大 34.99 ms。
- 同一服务代码另测 100 次初始导航失败、500 次开关，结束均无残留浏览器和会话额度占用。500 次用时 81.64 秒，末次服务 RSS 14992 KiB，缓存目录为空，抽样任务数为 7。双会话切换标签后首帧 7.4–15.8 ms，旧输入被拒绝。
- 中间版本 de58d9c 的 31 分钟空闲验证末次服务 RSS 10944 KiB、无浏览器子进程、可重新观察。30/60/300 秒等待实测 30.01/60/300 秒。长测未在末版重复。原始记录中的资源数组依次为服务 RSS KiB、服务 CPU 百分比、子进程数、子进程 RSS 合计 KiB、子进程 CPU 百分比合计。
