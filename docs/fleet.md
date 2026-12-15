# 用同一份 TOML 调用多个浏览器节点

A 运行 browsercloud-lite 的路由角色。B、C 各运行同一二进制的浏览器角色，独立持有 Chrome 进程、SQLite、Profile 和加密凭证库。A 只保存会话到节点、地址和出口引用的映射。各机均可在启动时读取[同一个 TOML](../examples/fleet.toml)。修改配置后重启对应服务，无需注册中心。

## 部署

1. 用 Rust stable 执行 `cargo build --locked --release -p lite-server`。使用非 root 用户，保留 Chromium 沙箱。各角色使用独立、持久、仅服务账号可读写的 LITE_DATA_DIR，不共享文件系统。B、C 的 CHROMIUM_PATH 指向本机 Chrome。建议相同系统和浏览器版本。
2. 示例用回环地址模拟三台机器。跨机时把 B、C 的 address 换成 A 可达的 IPv4 或 DNS 名称，并设置端口、region、tags、capacity 和 warm_pool。address 不包含协议或路径。默认监听自身 address 和 port，可用 LITE_BIND_ADDR 指定本地监听地址含端口。防火墙仅放行 A 到 B、C。A 建议只在本机监听。地域和出口标签由运维方维护。
3. 由密钥管理器向进程注入下表中的环境变量。TOML 只填以 LITE_FLEET_ 开头的变量名。每个角色使用独立随机 Bearer 令牌，最少 32 个可见 ASCII 字符，建议用 32 个以上随机字节的 Base64。每个服务使用独立 TLS 证书，示例测试用自签名叶证书，SAN 必须匹配实际 address。cert_env 为单张 DER 证书的标准 Base64，key_env 为对应 PKCS#8 DER 私钥的标准 Base64。transfer_key_env 为同一份 32 个随机字节的标准 Base64。禁止写入 TOML、命令行参数或日志。
4. 用下列环境启动。先启动 B、C，再启动 A。role 默认值取自 TOML，环境变量可覆盖。任意节点可用相同环境执行 `browsercloud-lite --healthcheck` 验证 HTTPS 和身份。节点第一次启动将自己的 token_env 引用注册为本地管理员，SQLite 只保存令牌散列。复用已有数据目录时需匹配原管理员令牌。

| 角色 | 需要注入的材料 |
| --- | --- |
| A | A 的令牌、证书和私钥，B、C 的令牌和公开证书 |
| B 或 C | 本节点的令牌、证书和私钥，迁移共享密钥 |
| 调用者或 stdio bridge | 仅 A 的令牌和公开证书 |

```sh
export LITE_FLEET_CONFIG=/etc/browsercloud/fleet.toml
export LITE_FLEET_ROLE=B
export LITE_DATA_DIR=/var/lib/browsercloud/B
export CHROMIUM_PATH=/usr/bin/chromium
exec target/release/browsercloud-lite
```

代理可选。先在对应节点通过已认证 HTTPS 的 `POST /api/v1/lite/proxies` 创建代理，agent_id 取 agent_admin。请求形式见[单机说明](../README.md)。将返回的 cred_ 引用填入该节点 proxy_ref 并同步配置。引用由节点的 AES-256-GCM 凭证库解析。无引用时通过本机出站守卫直连。Chromium 只连接本机守卫，启动时移除集群密钥环境变量。预热只供全新且未配置上游代理的 Profile 使用。任务期间固定代理引用，上游服务商自行轮换公网 IP 仍可能改变出口。需要固定 IP 时应选有粘性保证的线路。

## 调用 A

HTTPS、WSS 只使用 TLS 1.3 的 AES-256-GCM 套件。客户端信任 A 的证书并发送 Authorization Bearer，包括 /healthz。A 通过独立的证书信任和令牌连接各节点。A 的令牌允许管理本组所有任务，适用于同一可信域。节点的管理员令牌不能下发给任务。不要把凭据放在 URL。浏览器本地 Profile 仍包含站点数据，应加密磁盘并控制备份访问。

| 请求 | MCP 工具 | 说明 |
| --- | --- | --- |
| POST /api/v1/lite/sessions | browser_create | 下面给出创建参数，返回 node、session.sessionId、skipped |
| GET /api/v1/lite/sessions | browser_list | 并行汇总已路由会话，unavailable 列出无法读取的节点 |
| POST /api/v1/lite/sessions/{id}/observe | browser_observe | 首次获取 stateCursor，后续用 mode=diff 和 since_cursor，fullRequired 时重新读取全量 |
| POST /api/v1/lite/sessions/{id}/act-batch | browser_act_batch | 整批只跨机发送一次，在目标节点按顺序执行并返回逐步结果 |
| POST /api/v1/lite/sessions/{id}/turn | browser_turn | [原生 SDK](../sdk/rust/README.md) 一次提交动作和等待，返回紧凑视图或增量 |
| POST /api/v1/lite/sessions/{id}/migrate | browser_migrate | 指定 destination，成功后改用新的 sessionId |
| GET /api/v1/lite/sessions/{id}/screen | WSS | 只允许同 region 且未标为 automation_only 的节点，支持[独立限速、二进制帧、接管和交还](remote.md) |

```json
{"tags":["web","英国出口"],"interactive":true,"prefer_node":"B","start_url":"https://example.org/"}
```

REST 还支持 navigate、act、wait、screenshot、files、profile、close。MCP 使用 `POST /mcp` 的 tools/list 和 tools/call，参数中携带 session_id。stdio 客户端可直接运行 browsercloud-mcp-bridge，设置 LITE_FLEET_CONFIG 后它自动连接 A。Profile 操作仅支持已绑定会话的 list、save 和 restore。文件根目录位于执行任务的节点。

A 并行探测匹配全部标签的节点。interactive 要求同区域，优先低探测时延。prefer_node 指定首选，其余按剩余容量和本机在途预留排序。capacity 允许 1 到 64，warm_pool 为 0 到 4 且不超过容量。节点本地再次检查容量与资源压力。探测或空白实例分配失败时，尝试下一个可用节点，skipped 逐项报告原因。无可用节点返回 503。probe_ms 和 create_ms 分别限制探测和单节点空白分配耗时。

先持久化路由再执行 start_url。创建时禁止指定其他 Profile 或覆盖代理。已绑定任务直接复用 HTTPS 连接，无需逐步探活。节点故障时返回失败及 replayed=false，保留原路由。失败的操作可能已执行，恢复后先 observe。A 重启保留路由，地址或代理引用不匹配时拒绝改投。旧节点彻底失联且没有完成导出时，无法安全搬走其最新登录态。

## 迁移及失败恢复

向原会话的 migrate 发送 `{"destination":"C"}`。A 检查 C 容量和既有回执。B 持有 Profile 和会话锁，拒绝正在接管或执行动作的迁移。B 获取 Cookie 和活动来源的 localStorage，确认 Chrome 退出后生成带 SHA-256 校验的 v2 checkpoint。B 以随机 nonce 和 AES-256-GCM 封装，认证数据绑定来源、会话和目标。密文最大 64 MiB，解压总量最大 256 MiB。SQLite 同一事务永久封存旧 Profile、关闭其会话、保存待交付密文。A 转发密文，C 验证后恢复到新 Profile，在首次打开活动 URL 前写入 Cookie。localStorage 由 checkpoint 恢复，页面打开后复核活动来源的键值。一次性内网授权不随迁，长期规则仅保留与目标 import_private_hosts 精确匹配的交集。

C 记录幂等回执，A 保存路由后通知 B 清除待交付密文。旧 ID 返回 409 SESSION_MOVED 和后继 ID。若已封存但导入失败，排除容量、密钥或访问策略问题后，用相同的原 ID 和目标重试。不要在源节点重新开放该 Profile。若 acknowledged 为 false，路由已切换，源端仍可能保留密文，管理端可在源恢复后向 B 发送已认证的 `POST /fleet/ack/{原ID}/{目标名}`。迁移前后勿轮换传输密钥或更改节点身份。

checkpointVerified、cookiesMatched 和 localStorageMatched 仅描述数据检查。loginStatus 固定为 UNVERIFIED。domainsAtRisk 包含 Cookie 域与已知标签页主机，不能穷举所有站点。出口变化、设备密钥、过期、服务端风控和跨系统加密均可能影响登录。应在目标站点复查业务状态，必要时重新登录。只主动续开活动 URL，不保证其他标签页及内存中的页面状态。

## 验收

执行 `python3 tests/fleet.py`，或用 `bash tests/accept.sh` 执行全部回归。测试工具需要 Python 3.11+、websockets 16 和 OpenSSL，服务运行只依赖 Rust 二进制及节点的 Chromium。测试动态生成密钥和站点数据。两页点击必须在服务端同时到达屏障才能继续。登录测试要求服务器收到 HttpOnly Cookie，页面读取正确的 localStorage 后才显示继续按钮。故障测试分别暂停、停止 B，并在 C 满载时模拟 A 丢失迁移记录。详见[本机 release 结果](fleet-release.json)。本机时延含两段加密传输和真实浏览器处理，不能代表跨国网络。
