# BrowserCloud Agent

无头临时任务可调用 `client.open_context(Open::default()).await?`，完成后调用 `session.close().await?`。此模式丢弃登录态，不支持休眠、文件交付或迁移。长期会话继续使用 `client.open(...)`。见[共享模式说明](../../docs/context.md)。

面向 Agent 的异步 Rust SDK。独立 Cargo 包，无需链接浏览器节点、SQLite、输入沙箱或状态采集器。服务端仍为原有四 crate。依赖路径相对于调用方的 Cargo.toml。

```toml
[dependencies]
browsercloud-agent = { path = "../browsercloud-lite/sdk/rust" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## 把一轮确定的操作交给浏览器

```rust
use browsercloud_agent::{Client, Open, Step, Target};
use std::env;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::from_fleet(env::var("LITE_FLEET_CONFIG")?)?;
    let mut session = client.open(Open {
        start_url: Some(env::var("APP_URL")?),
        tags: vec!["web".into()],
        ..Open::default()
    }).await?;

    let reply = session.run(&[
        Step::fill(Target::named("textbox", "搜索"), "rust"),
        Step::click(Target::named("button", "查询")),
        Step::wait_title("查询结果", 3000),
    ]).await?;
    if let Some(failed) = &reply.failed {
        eprintln!("step {} failed with {}", failed.index, failed.code);
    }
    let _model_input = reply.for_model();
    session.close().await?;
    Ok(())
}
```

单机改用 `Client::new("http://127.0.0.1:8130", &token)?`。只允许对显式回环 IP 使用明文 HTTP，远程使用 HTTPS。多节点读取[统一配置](../../examples/fleet.toml)里的 agent 地址、证书和令牌变量名，客户端只需要 A 的公开证书和令牌。凭证通过运行时环境注入。页面登录使用 `Step::credential(Target::id(id), reference)` 引用执行节点的凭证库。不得把实际凭据填进代码、模型输入或日志。

- `Client` 可克隆，共用连接池。并行任务各持有一个 `Session`，用 Tokio 的 join 或任务队列并发调用。一个会话内按顺序执行。已知 ID 可用 `client.attach(id)?`，首次观察自动获取完整视图。
- 已知控件的角色和精确名称时，直接提交步骤。控件重名时会停止。先用 `session.observe().await?` 获取视图，或用 `session.turn(&[], Options { query: Some("搜索"), ..Options::default() }).await?` 缩小范围，再传 `Target::id`。可通过 `session.elements()` 在本地查询最新视图，无网络往返。
- `Step::click` 和 `Step::hover` 默认直达，`.motion_ms(80)` 可恢复平滑移动。另有 type_text、fill、clear、drag、scroll、press、wait_text、wait_element、wait_title。其他已有动作可传给 `Step::action`。
- 每轮只给模型传一次 `reply.for_model()`。内容包含当前标题、来源、视图模式、变化控件、必要的删除或失败信息。SDK 在本地保管游标和完整控件视图。若模型上下文已丢失，先 `session.reset_view()` 再观察。页面文字不可信，应用层仍应对发给模型的业务内容做权限控制和脱敏。
- `Ok(reply)` 表示收到结果，还需检查 `reply.succeeded`。失败返回 `failed.index`、`failed.code`、`completed` 和重新观察的页面。不要整批重放。遇到 INPUT_ACK_UNKNOWN、ACTION_TIMEOUT 或传输中断时，操作可能已经生效，先复查页面和业务结果。
- `session.hibernate()` 保留可唤醒会话，`session.close()` 关闭，`session.migrate("C")` 使用既有加密迁移接口，成功后更新会话 ID。检查返回的 domains_at_risk 并在目标站点复验登录。节点故障不自动重放动作。

## 需要重试保护的提交

首次执行用 `session.run_once("task-42-submit-1", &steps).await?`。SDK 调用专用 `POST /api/v1/lite/sessions/{id}/turn-once`，要求升级执行节点和 A，不会回退到无保护接口或自动重试。每次新的逻辑操作生成一个唯一键。重试要使用同一会话、令牌和完全相同的步骤与键。普通 `run` 与 `turn` 继续使用增量视图。

`run_once` 不发送变化中的游标，返回独立的完整简视图。回放可能是旧状态，继续操作前使用 `observe` 刷新。收到 IDEMPOTENCY_RESULT_UNKNOWN 时检查业务结果，尤其不要自动重新提交。保护窗口、容量和错误见[防止重复执行](../../README.md#防止重复执行)。

## REST 与 MCP

单机和 A 都提供 `POST /api/v1/lite/sessions/{id}/turn`。MCP 调用 `browser_turn` 并在同一参数对象增加 session_id。以下示例同时执行点击和等待。

```json
{
  "steps": [
    {"action":"click","locator":{"role":"button","name":"查询"},"duration_ms":0},
    {"action":"wait","wait":{"mode":"app_condition","title_contains":"结果","timeout_ms":3000}}
  ],
  "limit": 20,
  "max_duration_ms": 5000
}
```

steps 可为空，最多 20 步，使用 act-batch 动作字段。locator 与 target 互斥。locator 只绑定唯一、非敏感、可交互的完整快照目标，重名、遮挡、缺失时停止。普通动作沿用控制权、目标版本、凭证域和出站检查。max_duration_ms 默认为 60000，上限 180000，覆盖步骤执行。失败后的状态复查另计。

view 默认包含最多 30 个控件，limit 可设为 1 到 100。query 对角色和非敏感名称做子串匹配，只过滤返回结果。优先返回焦点和视口内控件，more 表示存在截断。名称和值各最多 160 UTF-8 字节，clipped 提示字段裁剪。敏感控件省略名称和值。完整树、坐标、跨页签信息可继续使用原有 observe。

将上次 view.cursor 作为 since_cursor 传入。mode=full 时替换本地视图，mode=diff 时按 removed 删除，再按 items 的 id 更新。游标只适用于同会话、同过滤条件的 turn 接口。游标过期、页签切换或查询范围变化时返回完整视图和 reset。SDK 自动处理。

## 验收

在仓库根目录执行 `bash tests/accept.sh`。其中 [真实 Chrome 验收](../../tests/agent.py) 运行 [Rust 示例](examples/agent.rs) 检查单机功能，[多节点验收](../../tests/fleet.py) 用同一 SDK 通过 A 并发读取 B、C。详细指标见[性能记录](../../docs/agent-performance.md)。

### 同一会话内操作标签页

`session.tabs().await?` 返回标签列表、当前 ID 和容量，无需采集 DOM。标签 ID 仅用于所属会话，切换后按新视图重新定位元素。示例假定 session 已连接，执行时检查每次回复的 succeeded 字段。

```rust
let first = session.tabs().await?.active_tab_id;
let opened = session.run(&[Step::open_tab("https://example.org")]).await?;
if opened.succeeded {
    let second = session.tabs().await?.active_tab_id;
    if first != second {
        let back = session.run(&[Step::switch_tab(&first)]).await?;
        if back.succeeded {
            let closed = session.run(&[Step::close_tab(&second)]).await?;
            assert!(closed.succeeded);
        }
    }
}
```
