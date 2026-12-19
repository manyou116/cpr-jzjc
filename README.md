> [!IMPORTANT]
> **提示：**
>
> **26/12/15：** 降智号目前均路由到 **`gpt-5.6-luna`** 模型，代号为 `gpt-x-xx-degrade2-luna-1p-codexswic-ev3`。降智账号指纹检测结果一定为 **`5.6luna`**，模型信号非常强烈。
>
> **26/12/14：** 目前降智账号极其容易触发 **`overloaded`**，**强烈建议开启日志触发功能！**

# CPR 账号降智检测

**二开 2.1.40** 复检期间可按上次有效结论和当前进度组合筛选。提交前按新增任务数和字节数自动回收旧报告，修复定时批量提交失败。直接在账户列表和报告中[查看同账户历史趋势](docs/usage.md#账户与检测报告)。[极速调度](docs/usage.md#极速调度)不再复用任何账户的检测结果，每次新检测都请求模型。支持 [糖果题快检](docs/usage.md#糖果题快检)、批量移组与 CPR `3.67.0-alpha.1`。默认仍使用模型指纹检测，保留 83 个模型和[限时降智保护与恢复复检](docs/usage.md#确认后处理)。[升级说明](docs/releases/v2.1.40.md)。本地安装包见 `dist/`，上游 Release 链接不包含本次改动。

[![Release](https://img.shields.io/github/v/release/Victor-Tau/cpr-jzjc)](https://github.com/Victor-Tau/cpr-jzjc/releases/latest)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![CPR 正式版 3.54.0 起](https://img.shields.io/badge/CPR-3.54.0%2B-2563eb.svg)](CHANGELOG.md#宿主兼容性)

在 **Codex Proxy RS（CPR）** 管理页面中，批量检测账户的模型输出、查看指纹匹配结果，并按自定义规则执行复测、定时检查和账户处理。项目使用 [lm-detector](https://github.com/Ikaleio/lm-detector) 的数字指纹方法与参考库


## 功能

| 功能 | 说明 |
| --- | --- |
| 单号与批量检测 | 支持 OpenAI 账户，按订阅、状态、分组、关键词和检测结果筛选；并行数可设为 1–16 |
| 糖果题快检 | 每轮一道题；数字 21 通过，其他数字按连续确认轮数处理；不调用指纹检测 |
| 极速调度 | 可选共享并发池、过载退避、进行中任务去重和实时队列统计 |
| 失败处理 | 常规模式每轮失败后重试 0–99 次；指纹模式下认证、Key 权限或模型参数拒绝后，可选择停止账户调度或保留调度等待下次自动检测 |
| 自动复测 | 判定规则二选一（出现降级模型 / 与目标模型不匹配），配置每轮挑战数（1–3）、置信度阈值和连续确认轮数，低置信度结果可自动复测 |
| 定时检查 | 按固定间隔或指定时区的每日时刻执行，可多选订阅类型和分组动态筛选，也可指定固定账户列表 |
| 请求日志触发 | 匹配 `503` 等 HTTP 状态码或 `server_is_overloaded` 等上游错误码，可独立多选订阅类型和分组，自动为符合条件的账户排队检测 |
| 历史保留 | 按账户保留最近 N 条检测记录（默认 10，可设 1–100） |
| 检测报告 | 查看每轮候选模型置信度或排名分、家族概率、请求记录、配置快照与指纹库版本 |
| 账户处理 | 可在确认降智后自动关闭调度、移入指定分组，也可手动「移回正常」或「移入降智」 |
| 指纹库更新 | 检查并应用上游指纹库，支持回退上一版本和恢复内置库 |
| 配置备份 | 导出、校验和导入 JSON 配置；更新现有实例时保留配置及历史 |

## 界面预览

以下截图使用模拟账户和模型响应，展示插件交互与报告形式。

![账户检测：筛选、批量选择、定时状态与检测结果](docs/screenshots/accounts.png)

<details>
<summary>查看检测报告</summary>

![检测报告：每轮候选模型概率与请求记录](docs/screenshots/report.png)

</details>

## 安装与升级

### 环境要求

| 项目 | 当前发布版本要求 |
| --- | --- |
| 插件版本 | **2.1.40（二开）** |
| CPR 宿主 | 正式版 `>=3.54.0`，不设上限；预发布版按数字版本线选包。使用 3.66.0-rc.1 SDK 构建 |
| 平台 | **Linux x86_64 / ARM64，glibc 2.36+** |
| 运行模式 | `trustedProcess` |
| 评分内核 | lm-detector Rust 原生实现，内置参考库与检测器，无需 Python 或额外服务 |

其他宿主版本请查看 [版本兼容表](CHANGELOG.md#宿主兼容性)，下载对应插件版本。

### 首次安装

1. 正式版按宿主 CPU 选择 `personal.modeltrace-health-2.1.40-x86_64-unknown-linux-gnu.tar.gz` 或 `personal.modeltrace-health-2.1.40-aarch64-unknown-linux-gnu.tar.gz`，可用同名 `.sha256` 文件校验。预发布宿主按数字部分选择 `-cpr-X.Y.Z-pre.tar.gz` 后缀，例如 `3.66.1-rc.1` 选 `-cpr-3.66.1-pre.tar.gz`，`3.67.0-alpha.1` 选 `-cpr-3.67.0-pre.tar.gz`。同一实例只装匹配的一份。
2. 在 CPR 中打开「插件管理 → 安装插件 → 上传包」，上传下载的安装包并启用。
3. 打开「账号降智检测 → 参数配置」，选择已有计量 Key，确认请求模型及判定规则，点击「保存全部参数」。
4. 回到「账户检测」，先选择一个账户执行检测，在报告中查看结果，再按需启用批量检测或定时检查。

在高级设置中核对调度范围及失败策略。调度绑定不可重叠；新增调度能力可能默认全局绑定并在回调失败时拒绝请求。业务优先时建议只绑定目标 OpenAI 范围并选择委托。

检测请求由宿主绑定到账户 ID，沿用该账户的代理，并计入所选 Key 的用量。Key 的账户分组和模型权限由宿主校验，插件页面只读取 Key ID 和名称。

评分在插件进程内完成：首次解码后缓存检测器，不需要额外运行时或子进程。旧版内置库配置兼容时自动切换；已选择在线库的实例可在「参数配置 → 指纹库 → 恢复内置库」离线切换。

### 更新现有实例

在 CPR 中将现有实例切换到 2.1.40，保留原有配置、检测历史和暂停记录。使用 3.67.0-alpha.1 的宿主需要切换到兼容的新包后启动，旧包的版本声明不会随代码更新。新安装默认关闭临时暂停，核对调度绑定后，可在「参数配置 → 降智处理」开启。

[2.1.19](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.19) 支持日志触发检测未降智后自动移回正常分组（默认关闭）。账户列表支持表头排序和订阅配色，参数配置改为单卡片切换。详见[发行说明](docs/releases/v2.1.19.md)。

[2.1.18](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.18) 新增日志触发检测前移组，默认关闭。参数页可按分区导航，手机上可直接查看检测结果和操作账户。详见[发行说明](docs/releases/v2.1.18.md)。

[2.1.17](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.17) 支持提交后立即请求检测、连续采样和到期重试。详见[发行说明](docs/releases/v2.1.17.md)和[候选版调度验证](docs/verification-dispatch.md)。

[2.1.16](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.16) 基于 2.1.15 适配 CPR 3.66.0 RC，清单也接受 3.66.0 正式版。检测逻辑和配置结构与 2.1.15 相同。

从 2.1.15 升级时，在宿主插件管理中上传对应架构的安装包，更新并切换**现有插件实例**即可保留配置、计划、检测历史和指纹库。若原实例使用过更高版本，请先查看[切换说明](docs/releases/v2.1.16.md)。

[2.1.15](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.15) 支持为请求日志触发和定时检测分别多选订阅类型与分组，升级时保留原有定时分组。

[2.1.14](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.14) 为 CPR 3.64.1 的 `rc.N` 预留兼容范围；宿主自身的启动确认规则不变。

[2.1.13](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.13) 适配 CPR 3.64.0，修复指纹库更新超过存储预算的问题，并新增默认过载错误码。

[2.1.12](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.12) 支持 `server_is_overloaded` 等字符串触发码，并在检测等待重试时显示错误码，兼容 CPR 3.54.x 至 3.63.x。

[2.1.11](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.11) 新增「移入降智」并在插件内展示检测失败详情，兼容 CPR 3.54.x 至 3.63.x。

[2.1.10](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.10) 适配 CPR 3.63.0，兼容范围为 CPR 3.54.x 至 3.63.x。

[2.1.2](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.2) 适配 CPR 3.55.3，兼容 CPR 3.54.x 和 3.55.x。

[2.1.1](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.1) 适配 CPR 3.54.0。[2.1.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.1.0) 新增「移回正常」与两种降智判定规则，宿主范围不变。[2.0.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v2.0.0) 将检测内核切换为 lm-detector 并移除 Python 运行时，宿主范围与 1.28.0 相同（CPR 3.53.1）；升级会替换旧指纹库并结束进行中的检测，详见 [发行说明](docs/releases/v2.0.0.md)。[1.28.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.28.0) 适配 CPR 3.53.1；[1.27.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.27.0) 适配 CPR 3.52.2；[1.26.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.26.0) 适配 CPR 3.51.0；[1.25.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.25.0) 适配 CPR 3.49.0；[1.24.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.24.0) 适配 CPR 3.48.0；[1.23.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.23.0) 适配 CPR 3.47.0。同实例升级保留配置、计划、历史和指纹库，x86_64 与 ARM64 分别下载对应安装包。

[1.21.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.21.0) 新增 Linux ARM64（aarch64）安装包，宿主范围与 1.20.0 相同（CPR 3.44.0）。同实例升级保留配置、计划、历史和指纹库；更新时选择与宿主架构一致的安装包。

[1.14.0](https://github.com/Victor-Tau/cpr-jzjc/releases/tag/v1.14.0) 修复 CPR 3.38.1 下请求日志错误码未触发检测的问题，新增触发冷却，并改进账户页、报告和参数配置界面；宿主范围与 1.13.0 相同。详细变更见 [CHANGELOG](CHANGELOG.md)。

## 如何理解结果

默认请求模型为 `gpt-6.1-sol`，降级模型名单为 `gpt-5.6-luna`，每轮 1 个挑战，低置信度阈值为 20%，降智阈值为 90%，连续确认 1 轮。可根据实际模型目录与检测目标调整这些参数。

| 结果 | 含义 |
| --- | --- |
| 确认降智 | 请求模型经别名映射后不在降级名单内，最高候选命中降级名单，并达到概率阈值（每轮 3 个挑战时）与连续确认轮数 |
| 未降智 | 最高候选达到判定概率阈值，且未触发降智规则 |
| 低置信度 / 证据不足 | 当前回答不足以满足已配置的判定条件；是否复测取决于预算 |
| 检测失败 / 已中断 | 请求、凭据、参数或执行过程出现问题，原因可在报告中查看 |

lm-detector 只在每轮 3 个有效回答时给出校准置信度，它是参考库内的封闭集合概率。每轮 1–2 个挑战时只有排名，不显示置信度：此时最高候选命中降级名单并达到连续确认轮数即判定降智，概率阈值与低置信度复测不生效；回答不像语言模型输出时不给排名，按低置信度复测。库外模型也会被归入现有候选；「降智」表示命中用户配置的规则，不能据此认证实际模型身份或测量智商。

定时检测、自动关闭调度、自动移组和后台检查指纹库更新均默认关闭。开启移组后，目标分组会替换账户原有的全部分组。完整默认值、复测规则和处理行为见 [使用指南](docs/usage.md)。

## 文档与反馈

| 文档 | 内容 |
| --- | --- |
| [使用指南](docs/usage.md) | 参数、复测与超时、自动计划、账户处理、配置备份、指纹库更新及排障 |
| [更新日志](CHANGELOG.md) | 各版本变化、发布日期与宿主兼容范围 |
| [开发与构建](docs/development.md) | 源码结构、开发环境、单核构建、测试与管理接口 |
| [验证记录](docs/verification.md) | 当前发行包的构建和回归结果、验证范围与复现命令 |

欢迎通过 [Issues](https://github.com/Victor-Tau/cpr-jzjc/issues) 反馈问题或提出建议，也欢迎提交 Pull Request。问题报告请附上插件版本、CPR 版本、部署环境、复现步骤与预期/实际结果；检测相关问题可附脱敏后的错误信息、请求耗时与指纹库版本。请移除密钥、账户令牌、代理认证信息和个人数据。

## 开源许可与致谢

本项目采用 [MIT License](LICENSE)。感谢 [lm-detector](https://github.com/Ikaleio/lm-detector) 提供检测方法、参考库与 Rust SDK，感谢 [ModelTrace](https://github.com/xqy2006/ModelTrace) 提供最初的数字指纹方法，以及 [Codex Proxy RS](https://github.com/zyycn/codex-proxy-rs) 提供插件 SDK。

第三方组件遵循各自许可证，原始声明见 [NOTICE](legal/NOTICE.md)、[第三方许可证汇总](legal/THIRD_PARTY.txt) 和 [lm-detector 许可证](vendor/lmfpd/LICENSE)。
