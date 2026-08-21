# dsh-plugin-quota-resume

dsh 插件的**额度打满延时自动续跑**：当一次 agent 运行因 API **额度耗尽（QUOTA）** 中断时，插件记住该会话，等额度窗口重置后自动唤醒 agent 继续被中断的任务，省去手动重启。

## 为什么单独一个插件

- 延时执行的**行为**（监听 `agent/request-error`、持久化待续跑记录、定时唤醒、`Agent.followup()` 续跑）与具体厂商无关，独立开发/开关/测试；
- 配额数据的**获取**（各厂商接口、凭据、窗口归一化、`resetsAt`）由 [dsh-plugin-deepseek-usage](https://github.com/RogueServitor-495/dsh-plugin-deepseek-usage) 以 cordis 服务 `deepseekUsageQuota` 提供，本插件只消费，不重复实现。

## 工作原理

1. 监听每个 agent 的 `agent/request-error`；当失败码为 `QUOTA`（dsh 官方对额度/余额耗尽的标准分类）时，落盘一条持久化待续跑记录；
2. 续跑时刻优先取 `deepseekUsageQuota` 服务返回的**最近未来额度重置时间**（智谱 `nextResetTime` / Kimi `resetTime`）；服务未安装或拿不到时回退到 `defaultRetryDelayMs`；
3. 到点后若 agent 空闲且额度确已恢复，注入一条「[额度重置 · 自动续跑]」消息，模型依据完整会话历史与工作区现状继续任务；
4. **不修改任何 dsh 核心流程**：只用公开的 `agent/request-error` 事件与 `Agent.followup()` API（与官方 `@deepseek-ai/dsh-schedule` 同一套机制）。

## 安装

```sh
# 1) 安装到 web profile（仓库根目录执行）
dsh plugin --profile web add file:/absolute/path/to/dsh-plugin-quota-resume

# 2) 在 ~/.dsh/profiles/web/cordis.patch.yml 追加（注意：必须排在 deepseek-usage 之后）
# - insert:
#     - id: quota-resume
#       name: 'dsh-plugin-quota-resume'
#       config: { enabled: true }

# 3) 重启 web 服务
dsh web
```

## 配置（cordis.patch.yml 行的 `config:`）

| 字段 | 说明 | 默认值 |
|---|---|---|
| `enabled` | 是否开启自动续跑（**默认关闭**，开启前请确认这是你想要的行为） | `false` |
| `maxAttempts` | 每个会话最多自动续跑次数（防循环） | `2` |
| `defaultRetryDelayMs` | 拿不到额度重置时间时的回退等待时长 | `1800000`（30 分钟） |

## 数据依赖

- **推荐**：与 `dsh-plugin-deepseek-usage` 的 `feat/quota-data-service` 分支（或其后续合入版）同装，自动读取精确的额度重置时间；
- **可选**：不装 usage 插件也能运行，只是退化为固定延迟重试。

## 行为细节与限制

- 记录持久化在 dsh home 下的 `quota-resume-records.json`（原子写），dsh web 重启后自动扫描恢复；
- 续跑只作用于**当前仍打开/已恢复的会话**；会话关闭期间记录保持待续跑状态，重新打开会话时自动续上（与官方 schedule 的冷会话限制一致）；
- 到点时会先复查配额是否真的恢复（避免把模型叫醒后立刻再次失败），未恢复则继续等待重查；
- 若会话正在被用户使用（agent 处于运行中），自动续跑会推迟，绝不打断进行中的对话；
- 请**不要**给带额度套餐的提供商配置 `retryPolicy.mode: always`——always 模式会无限重试包括额度在内的一切失败，使会话一直卡在重试中，自动续跑将永远等不到 idle。

## 开发

```sh
node --check lib/index.js
node --check lib/resume.js
```

本插件为纯服务端插件（无浏览器端），不需要 `dsh.client` 声明。
