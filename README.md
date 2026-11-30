![这是图片](./images/title.png)

<div align="center">

**异步化 + 预算可控的跨平台 Codex MCP Server（基于 `GuDaStudio/codexmcp` 二开增强）**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT) [![Python Version](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/) [![MCP Compatible](https://img.shields.io/badge/MCP-Compatible-green.svg)](https://modelcontextprotocol.io)

</div>

---

## 一、核心升级特性

本分支基于 [`GuDaStudio/codexmcp`](https://github.com/GuDaStudio/codexmcp) 进行深度改造，面向 **Google Antigravity / Claude Code / Cursor** 与 **ChatGPT Plus Codex CLI 订阅** 工作流，解决长任务 180 秒硬超时、子进程残留、死循环与额度空烧问题：

- **4 工具双通道异步架构**：
  - `codex`：兼容原版 10 参数的短任务快路径；超过 `sync_timeout_sec`（默认 120s）自动升格为后台任务并返回 `task_id`，不撞客户端 180 秒超时墙。
  - `codex_start`：长任务 / 并行任务入口，自带前置额度预检与单任务预算红线，毫秒级返回 `task_id`。
  - `codex_status`：支持有界长轮询（`wait_seconds=25`，硬顶 45s）与增量 `cursor` 分页（运行态响应严格压缩在 1.5 KB 以内），传 `task_id=None` 总览活跃与近期任务。
  - `codex_cancel`：幂等中止并原子清理整棵子进程树，回收 `SESSION_ID`、已改文件列表与额度增幅。
- **跨平台进程树隔离与活性感知**：
  - **Windows**：绕过 `codex.cmd` 直启 `node.exe + codex.js`（`CREATE_SUSPENDED | CREATE_NO_WINDOW`），单任务独占 Windows Job Object（`KILL_ON_JOB_CLOSE`），中止或崩溃时内核级原子清空全部孙进程。
  - **macOS（Apple Silicon / Intel）& Linux**：独立进程组（`start_new_session=True`），`SIGTERM` 优雅缓冲后 `SIGKILL` 回收；自动探测 Homebrew（`/opt/homebrew/bin`）、`/usr/local/bin`、`~/.local/bin`、`~/.npm-global/bin`、`volta`、`bun`、`pnpm` 与 `nvm` 安装路径；通过 `/proc`（Linux）或 `ps`（macOS）采样进程组真实 CPU/I/O，不可读取时自动关闭静默误杀。
- **实时 Rollout 额度追踪与三维主动看门狗**：
  - 增量监听 `~/.codex/sessions/**/rollout-*.jsonl`（支持跨零点、续接文件、半行缓冲、`window_minutes` 归一化及防震荡保护）。
  - 内置死循环检测（L1–L4）、4 阶段 OS 活性静默检测及 P0–P3 额度/折算 Token 熔断；`exit_code == 0` 但缺失 `turn.completed` 时严格标为 `stall`。
- **开箱即用 CLI 辅助命令**：
  - `codexmcp --quota`：跨平台输出当前本地 Codex 账号的 5 小时与 7 天窗口用量 JSON。
  - `codexmcp --init-profiles`：一键在 `~/.codex/` 生成 5 套关闭桌面插件与内部多代理的瘦身配置（`mcp-luna` / `mcp-sol` / `mcp-astra` / `mcp-terra` / `astra-xhigh`）。

---

## 二、跨平台快速开始（Windows / macOS / Linux）

### 1. 前置依赖
1. 安装并登录 **Codex CLI**（使用 ChatGPT 订阅即可，无需配置 `OPENAI_API_KEY`）：
   ```bash
   npm install -g @openai/codex
   codex login
   codex login status
   ```
2. 安装 **uv**（自带/自动管理 Python 3.12+）：
   - **macOS / Linux**：
     ```bash
     curl -LsSf https://astral.sh/uv/install.sh | sh
     ```
   - **Windows (PowerShell)**：
     ```powershell
     powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
     ```

### 2. 克隆仓库并安装依赖
```bash
git clone https://github.com/Aki894/codexmcp.git
cd codexmcp
git checkout feat/async-watchdog-budget   # 若已合并到 main 可跳过此行
uv sync
```

### 3. 初始化瘦身 Profile 与验证额度探针
```bash
# 在 ~/.codex/ 生成 mcp-luna / mcp-sol / mcp-astra / mcp-terra / astra-xhigh（已存在则跳过，加 --force 覆盖）
uv run codexmcp --init-profiles

# 查看当前本地缓存的 5 小时与 7 天额度快照
uv run codexmcp --quota
```

> 建议同时在 `~/.codex/config.toml` 关闭日常交互后台守护进程：`[features]` 下设置 `daemon_auto_start = false`。

### 4. 配置 Antigravity `mcp_config.json`

先用 `which uv`（macOS/Linux）或 `(Get-Command uv).Source`（Windows）查出 `uv` 绝对路径，写入全局配置：

- **Windows**（`%USERPROFILE%\.gemini\config\mcp_config.json`）：
  ```json
  {
    "mcpServers": {
      "codex": {
        "command": "C:\\Users\\<你的用户名>\\.local\\bin\\uv.exe",
        "args": ["--directory", "D:\\Documents\\Github\\codexmcp", "run", "codexmcp"],
        "timeoutSeconds": 240,
        "env": {
          "PATH": "C:\\Users\\<你的用户名>\\AppData\\Roaming\\npm;C:\\Program Files\\nodejs;C:\\Users\\<你的用户名>\\.local\\bin;C:\\Program Files\\Git\\cmd;C:\\WINDOWS\\system32;C:\\WINDOWS",
          "CODEXMCP_DEFAULT_PROFILE": "mcp-sol",
          "CODEXMCP_MAX_5H_DELTA_PCT": "15.0",
          "CODEXMCP_MAX_7D_DELTA_PCT": "5.0"
        }
      }
    }
  }
  ```

- **macOS（Apple Silicon / Intel）& Linux**（`~/.gemini/config/mcp_config.json`）：
  ```json
  {
    "mcpServers": {
      "codex": {
        "command": "/Users/<你的用户名>/.local/bin/uv",
        "args": ["--directory", "/Users/<你的用户名>/codexmcp", "run", "codexmcp"],
        "timeoutSeconds": 240,
        "env": {
          "PATH": "/opt/homebrew/bin:/usr/local/bin:/Users/<你的用户名>/.local/bin:/usr/bin:/bin",
          "CODEXMCP_DEFAULT_PROFILE": "mcp-sol",
          "CODEXMCP_MAX_5H_DELTA_PCT": "15.0",
          "CODEXMCP_MAX_7D_DELTA_PCT": "5.0"
        }
      }
    }
  }
  ```

---

## 三、工具说明

### 1. `codex`（短任务同步 + 超时自动升格）
- 完整保留原版 10 参数：`PROMPT`、`cd`、`sandbox`（默认 `"read-only"`）、`SESSION_ID`、`skip_git_repo_check`、`return_all_messages`、`image`、`model`、`yolo`、`profile`。
- 新增参数：
  - `sync_timeout_sec`（默认 `120`）：同步等待上限；
  - `promote_on_timeout`（默认 `True`）：超时仍在运行则不中断进程，直接返回 `{"status": "promoted_to_async", "task_id": "...", "SESSION_ID": "..."}` 供 `codex_status` 接管。

### 2. `codex_start`（长任务 / 并行任务启动）
- 在 `codex` 参数基础上支持：`max_runtime_sec`（默认 `900`）、`max_5h_quota_delta_pct`（默认 `15.0`）、`max_7d_quota_delta_pct`（默认 `5.0`）、`max_commands`（默认 `40`）、`initial_wait_sec`（默认 `0`）。
- 启动前先检查最新账户快照，若 5h ≥ 92% 或触发服务端限流直接返回 `status: "quota_exhausted"`。

### 3. `codex_status`（有界长轮询与增量游标）
- 参数：`task_id`（`None` 时返回 `active` / `recent` 总览）、`wait_seconds`（默认 `25`，硬顶 `45`）、`cursor`（传入上次返回的 `next_cursor`）、`include_all_messages`（仅终态返回完整事件）。
- 状态机终态包含：`done`、`stall`（`exit_code == 0` 但缺失 `turn.completed`）、`failed`、`cancelled`、`aborted_loop`、`aborted_silence`、`aborted_quota`、`aborted_timeout`。

### 4. `codex_cancel`（原子清理取消）
- 参数：`task_id`、`reason`（默认 `"user_requested"`）。幂等终止进程树并返回 `SESSION_ID`、`changed_files` 与 `quota` 增量。

---

## 四、常用环境变量

| 变量名 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `CODEXMCP_DEFAULT_PROFILE` | 未显式传 `profile` 时的默认配置名（仅当本地存在该配置时生效） | 未设置 |
| `CODEXMCP_MAX_5H_DELTA_PCT` | 单任务 5 小时窗口增幅红线（%） | `15.0` |
| `CODEXMCP_MAX_7D_DELTA_PCT` | 单任务 7 天窗口增幅红线（%） | `5.0` |
| `CODEX_BIN_PATH` | POSIX 下手动指定 `codex` 可执行文件绝对路径 | 自动探测 |
| `CODEX_JS_PATH` | 手动指定 `@openai/codex/bin/codex.js` 路径 | 自动探测 |
| `CODEX_HOME` | 自定义 Codex 配置与 `sessions` 目录 | `~/.codex` |

---

## 五、开发与测试

```bash
uv run pytest -v
```

---

## 📄 许可证

本项目基于 [GuDaStudio/codexmcp](https://github.com/GuDaStudio/codexmcp) 遵循 [MIT License](LICENSE) 开源。
