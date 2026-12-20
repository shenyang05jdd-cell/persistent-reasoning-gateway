# Persistent Reasoning Gateway (Codex 长任务抗报错 & 自动续跑插件)

一套面向 **Codex（CLI / 桌面端）** 的本地零依赖开源工具（仅需 Python 3.10+，3.11+ 纯标准库），专注解决两个核心痛点：

1. **接 CC Switch / 第三方中转站 API 跑长任务频繁报错中断**：通过本地抗断流容错网关（`host_proxy.py`）+ 断点自动续跑引擎（`daemon.py`），无感吸收中转站 `429 / 500 / 502 / 503 / 504 / 520-525 / 529`、通道过载（如 `no available channel` / `无可用渠道`）、假 200 空流/首包报错、TCP 瞬断，并支持**多中转站自动故障切换**。
2. **官方订阅 5h 限额后自动恢复 & 无人值守持续迭代**：通过托管 `codex exec` + `codex app-server` 官方用量监控，在 5h 限额重置后自动恢复继续跑（支持跨多轮窗口通宵迭代），并可选开启 `auto_iterate` 持续自我优化与验证，真正解放双手。

---

## 工作原理

| 组件 | 作用 | 适用人群 |
|---|---|---|
| **`host_proxy.py`**（本地容错网关） | 串在 Codex 与中转站之间（`127.0.0.1:18766`），并发透传所有 HTTP 方法与 SSE 流，自动重试瞬时报错、拦截假 200 空流/报错首包、支持多上游故障转移 | **CC Switch / 第三方中转站用户** |
| **`daemon.py` + `codex_cli.py`**（常驻守护进程） | 托管运行 `codex exec --json`，自动记录会话 UUID；遇中转站异常退避续跑、遇官方 5h 限额等待重置后自动恢复、支持多轮 `auto_iterate` 持续优化 | **所有用户（中转站 & 官方订阅）** |
| **`mcp_server.py` + `skills/persistent-work/`** | 暴露 MCP 工具和 `$persistent-work` 技能，让你直接在 Codex 对话里一句话派发/查看/取消长任务 | **Codex 对话内直接调用** |
| **`pwork.py`**（统一跨平台 CLI） | 一键完成初始化、挂载代理、还原配置、注册 MCP、启停服务与启动后台长任务（Windows / macOS / Linux 通用） | **所有人（推荐入口）** |

> 安全说明：所有控制端口仅绑定 `127.0.0.1` 并受随机本地 Token 保护；**绝不将 API Key、请求正文或私钥写入配置文件、数据库或日志**。

---

## 一条命令极速上手（30 秒搞定，终身免折腾）

前置要求：**Python 3.11+**（Python 3.10 需额外安装 `tomli`）及已安装的 **Codex CLI**。

在仓库根目录只需运行**这一条命令**：

```bash
python pwork.py setup
```

它会自动完成全部工作（全程自动备份 `~/.codex/config.toml`，绝不丢失原配置）：

1. 自动探测 `~/.codex/config.toml` 中你正在用的 CC Switch / 中转站配置，启动抗报错网关并挂载；
2. 开启 **CC Switch 自动监听**：以后你在 CC Switch 里随时切换任意中转站（直连模式或本地代理模式），**2 秒内自动热更新代理上游并无缝回挂，零手工命令、零断流**；
3. 自动注册 MCP 服务到 `~/.codex/config.toml` 并同步 `$persistent-work` 技能；
4. 自动注册**无黑框开机自启**（Windows / macOS / Linux 全平台，且打开 Codex 时 MCP 也会双重兜底自动拉起守护进程）；
5. 立即启动后台守护进程与容错网关。

> 重启一次 Codex 即可使用！不想开机自启可加 `--no-autostart`；纯官方订阅用户无需任何额外参数，会自动跳过中转站代理步骤；随时执行 `python pwork.py proxy-restore` 和 `python pwork.py autostart remove` 即可彻底撤回。

---

## 怎么让 AI 离开桌面一直迭代项目？

### 方式 1：命令行一键托管长任务（推荐，免抄 UUID，自带防漂移护栏）

```bash
# 示例：锁定禁改边界 + 客观测试门禁 + 防空转持续迭代
python pwork.py run "重构登录模块并修复全部边界缺陷" \
  --workspace /path/to/your-project \
  --non-goal "不要改动数据库表结构" \
  --non-goal "不要升级第三方依赖版本" \
  --verify "pytest" \
  --max-resumes 10 \
  --auto-iterate
```

- **防目标变形**：每轮续跑自动重锚最初的 `goal` 与 `--non-goal` 禁改边界；
- **防无意义边际优化**：连续 2 轮工作区零实质变化自动熔断停机（`stopped_no_progress`）；遇到业务歧义或重复失败时识别 `[BLOCKED]` 立即停机交由人类拍板（`blocked_needs_human`）；
- **防假完成**：配置 `--verify` 后，每轮结束由守护进程客观执行验收命令，未通过时自动拦截假 `[TASK_COMPLETE]` 并把真实报错钉入下一轮优先修复。

查看进度或取消：

```bash
python pwork.py tasks              # 列出所有长任务
python pwork.py task <resume_id>   # 查看详细进度、最新输出与报错
python pwork.py cancel <resume_id> # 取消等待中的任务
```

### 方式 2：在 Codex 对话里直接调用 MCP 工具

注册 MCP 并重启 Codex 后，可以直接对 Codex 说：

- **派发无人值守持续迭代任务**：
  > “用 `pwork_run_codex_task` 在 `D:/Projects/my-app` 后台跑这个优化任务，开启 `auto_iterate=true`，`max_resumes=10`。”
- **监控已有的 Codex CLI 会话（官方 5h 限额自动恢复）**：
  > “用 `pwork_schedule_codex_resume` 监控会话 `<UUID>`，工作区是 `D:/Projects/my-app`，`max_resumes=5`。”
- **查看状态**：
  > “调用 `pwork_service_status` 或 `pwork_list_codex_tasks` 看看后台任务进度。”

---

## 进阶：多中转站自动故障切换（Failover）

如果你有多个中转站，担心主站晚上彻底挂掉，可以在 `host-proxy.json` 里配置 `upstream_fallbacks`（或在 `proxy-setup` 时传 `--fallback`）：

```bash
python pwork.py proxy-setup \
  --upstream https://primary-relay.example/v1 \
  --fallback https://backup-relay-1.example/v1 \
  --fallback https://backup-relay-2.example/v1
```

如果备用中转站使用不同的 API Key，可在 `host-proxy.json` 中这样写（通过环境变量传入，密钥不落盘）：

```json
{
  "upstream_base_url": "https://primary-relay.example/v1",
  "upstream_fallbacks": [
    { "base_url": "https://backup-relay.example/v1", "api_key_env": "BACKUP_RELAY_KEY" }
  ]
}
```

当主中转站返回 `429 / 5xx / 520-529 / 无可用渠道 / 断流` 时，代理会自动切换到下一个备用中转站，Codex 无感继续跑。

---

## 针对中转站解决了哪些报错？

| 中转站常见故障 | 本网关处理方式 |
|---|---|
| `HTTP 429` 限流 / `Retry-After` | 同时解析 HTTP Header 和 JSON 正文里的 `retry_after` / `try again in Xs`，精准冷却后自动重试 |
| `HTTP 408 / 500 / 502 / 503 / 504 / 520-525 / 529` | 指数退避 + 抖动自动重试，最多重试 5 次（可配）或切备用站 |
| `HTTP 400 / 403` 包着 `no available channel` / `无可用渠道` / `overloaded` | 识别中转站软过载文案，自动重试或切备用站 |
| **假 200 空流 / 首包直接吐 error**（OneAPI / NewAPI 高发） | 收到 `text/event-stream` 先预读首包，确认无报错才向 Codex 吐 HTTP 200 头；首包异常直接无感重放 |
| 建连拒绝 / TLS 抖动 / 响应前 TCP 断连（`RemoteDisconnected`） | 响应头发送前自动有界重试；已向客户端输出半截流后断连则标记 `uncertain` 避免污染输出 |
| 并发请求阻塞 / `GET /v1/models` 404 / `Transfer-Encoding: chunked` 413 | 彻底去全局锁并发转发，全 HTTP 方法透传，支持 chunked 请求体 |
| 极端长断连导致单轮 `codex exec` 退出 | 守护进程捕获失败，指数退避后自动执行 `codex exec resume` 断点续跑 |

---

## 常用命令速查

```bash
python pwork.py setup                 # 一键全配（挂代理 + CC Switch自动跟随 + MCP/Skill + 开机自启 + 启动）
python pwork.py status                # 查看 daemon、代理、CC Switch 自动监听与开机自启状态
python pwork.py run "<目标>" --auto-iterate --max-resumes 15   # 启动无人值守持续迭代任务
python pwork.py tasks                 # 查看后台长任务列表
python pwork.py proxy-restore         # 关闭自动代理、还原原始中转站地址并停止代理
python pwork.py autostart remove      # 取消系统开机自启
python pwork.py start / stop          # 手动启停后台服务
```

> Windows PowerShell 兼容脚本 `start-daemon.ps1`、`start-host-proxy.ps1`、`configure-host-proxy.ps1` 仍保留，内部统一调用 `pwork.py`。

---

## 常见报错自查

1. **在 CC Switch 切换了中转站后需要手动操作吗？**
   不需要！只要 daemon 处于运行状态（`pwork.py setup` 默认已开启），切换后 2 秒内会自动热更新代理上游并回挂，无需重启代理或敲任何命令。可在 `python pwork.py status` 的 `proxy_watcher` 字段里看到最近一次自动同步记录。
2. **启动报错 `upstream_base_url points to the proxy itself`**：
   说明 `host-proxy.json` 里的 `upstream_base_url` 被误填成了 `127.0.0.1:18766`。执行 `python pwork.py proxy-setup --upstream https://你的真实中转站/v1` 修复。
3. **官方订阅模式提示无法读取 5h 用量**：
   需确保已用官方账号登录 `codex`，且当前 Codex CLI 版本支持 `codex app-server` 的 `account/rateLimits/read` 与 `thread/turns/list`。
4. **查看日志定位启动异常**：
   默认日志路径在 `~/.persistent-work/runtime/daemon.log` 与 `~/.persistent-work/host-proxy-runtime/host-proxy.log`。

---

## 运行测试

```bash
python -m unittest discover -s tests -v
```

测试全部使用临时目录和本地 Mock HTTP 服务，不访问任何外部网络。

## License

MIT License — see [LICENSE](LICENSE).
