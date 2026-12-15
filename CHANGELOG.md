# 更新日志

## v0.2.0 (2026-12-15)

### 🔒 安全加固
- **配置加载 fail-closed**：配置文件读取或 TOML 解析失败时直接报错退出，避免鉴权 `token` 静默失效；未设置 `token` 且监听非回环地址时输出安全警告。
- **接口与鉴权加固**：移除无条件宽松 CORS 与 Cookie 认证，将 `/auth` 路由移出鉴权中间件；Token 校验改为常量时间比较，新增登录失败速率限制（60 秒窗口最多 10 次失败）与错误延迟。
- **Web UI XSS 修复**：补全 `esc()` 对单双引号的转义，统一转义状态徽章、任务详情 JSON 配置及按钮参数，历史错误信息改为先截断再转义；支持编辑任务时显式清空命令或 Webhook 配置。
- **错误脱敏**：内部异常统一记录详细服务端日志，对外返回通用错误提示。

### ⚙️ 调度与执行稳定性
- **消除调度竞态与丢任务**：引入世代号与 `in_flight` 集合，修复 `Reload` 与在途任务完成回调重复入堆问题；瞬时数据库错误后自动延迟重排；`fixed_rate` 间隔改用 O(1) 对齐计算，避免零值或溢出异常。
- **精确执行状态与子进程回收**：引入 `ExecError` 与 `TaskOutput.success`，修复超时状态恒误判为失败及 Unix 信号终止误判为成功的问题；子进程启用 `kill_on_drop` 并在超时后显式终止回收。
- **优雅停机与启动恢复**：通过 `JoinSet` 跟踪在途任务并在停机时等待排空；服务端重启时自动将遗留 `running` 历史记录恢复为 `cancelled`。

### 🗄️ 存储与接口校验
- **SQLite 连接池与迁移加固**：为连接池每个新建连接配置 `foreign_keys = ON`、`busy_timeout = 5000` 和 `synchronous = NORMAL`；旧表迁移在事务内安全执行，确保外键级联删除稳定生效。
- **强类型模型与全量校验**：`CommandConfig` 与 `WebhookConfig` 强类型化并接入 `validate_task_spec` 校验；`UpdateTaskRequest` 支持双层 `Option` 区分省略与显式 `null` 清空；补充 `trigger` 任务存在性检查。
- **历史查询与分页优化**：历史列表分页排除 `stdout`/`stderr` 大字段，新增 `(task_id, started_at DESC)` 联合索引，修复分页参数溢出与 `LIKE` 通配符未转义问题；支持独立定时器定期清理历史记录。

### ⚡ 性能与构建优化
- **资源边界保护**：命令输出与 Webhook 响应体上限控制为 `1 MiB`（超限截断并排空管道），通过 `Semaphore` 限制最大并发任务数（32）；模板渲染改为单遍扫描，避免二次替换。
- **依赖精简与自动发布**：移除 `rust-embed` 与 `mime_guess`，改用 `include_bytes!` 零拷贝内嵌静态资源；收窄 `tokio`/`reqwest`/`tower-http` 特性并启用 Release LTO/Strip；新增 GitHub Actions CI 检查与 Linux / macOS / Windows 多平台自动发布工作流。
