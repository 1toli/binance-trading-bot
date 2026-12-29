# AI 自动分析交易平台 V2 架构

## 产品目标
构建面向 Binance USDⓈ-M USDT 永续合约的全自动分析、决策、风险评估、执行、对账和手机端监控平台。AI 负责理解市场与提出交易决策；确定性风险引擎拥有最终否决权；执行服务只接受经过风险门控的订单意图。

## 分层架构
1. **Market Data**：REST 快照 + WebSocket 行情/标记价格/账户事件；统一 UTC 时间、序列号、断线重连、数据新鲜度和 K 线闭合状态。
2. **Feature & Strategy**：多周期特征、趋势/波动/成交量/资金费率/持仓量；量化策略输出结构化证据，不直接下单。
3. **AI Decision**：模型接收去密钥化市场快照和策略证据，输出 LONG/SHORT/HOLD/CLOSE、置信度、理由、模型版本和输入指纹；JSON schema 校验，超时/预算/服务失败一律 HOLD。
4. **Risk Gate**：独立确定性规则，检查授权、交易总开关、模式、账户对账、数据新鲜度、每日亏损、仓位名义价值、杠杆、订单频率、最小下单量和保护单状态。风险门控有最终否决权。
5. **Execution**：订单意图幂等化；提交后查询确认；处理部分成交、超时未知结果、重复请求、撤单、reduce-only 平仓和保护单；禁止把请求成功当成成交成功。
6. **Portfolio & Reconciliation**：定期 REST 对账账户余额、持仓、未成交单和保护单；私有流重连后必须先对账再允许新开仓。
7. **Persistence & Audit**：保存行情引用、特征、AI 输入/输出、风险拒绝原因、订单生命周期、成交、仓位快照和配置变更。
8. **API & Mobile UI**：FastAPI 提供账户/行情/AI 决策/风控/订单/持仓/设置接口；WebSocket 推送实时状态；移动端只展示后端确认的数据。

## 自动交易闭环
行情接收 -> 数据质量门 -> 特征计算 -> 策略证据 -> AI 决策 -> schema 校验 -> 风控门 -> 幂等订单意图 -> 交易所执行 -> 成交确认 -> 保护单确认 -> 账户对账 -> 审计与推送

任一环节失败：禁止新开仓并记录原因；已有仓位的退出/保护流程独立于新开仓开关。HOLD 不生成订单。平仓只允许 reduce-only，数量以交易所真实仓位为准。

## 运行模式
- paper：本地模拟成交，不访问真实下单接口。
- testnet：Binance Futures Demo，验证订单生命周期。
- live：必须单独配置主网凭据、显式用户授权、交易开关、账户对账成功、风控参数和保护单能力；API key 禁止提现权限。授权不能绕过风控，也不能把测试网配置误用于主网。
默认启动为 paper。禁止部署时默认切换 live。密钥只从环境变量/密钥管理器读取，永不进入 AI prompt、前端或日志。

## V2 目录边界
- src/platform_v2/contracts.py：领域对象与验证
- src/platform_v2/ports.py：外部系统接口
- src/platform_v2/decision.py：AI 输出校验与共识
- src/platform_v2/risk.py：确定性风控门
- src/platform_v2/binance_market_data.py：Binance USD-M 公共 REST 行情快照适配器（测试网/主网行情域名）
- src/platform_v2/binance_market_stream.py：可重连公共 WebSocket 行情流（K 线与标记价格）
- src/platform_v2/strategy.py：闭合 K 线多周期 EMA 趋势策略
- src/platform_v2/anthropic_analyst.py：Anthropic 结构化分析适配器
- src/platform_v2/paper_execution.py：本地纸面合约执行器（幂等、加仓、reduce-only 减仓、日内已实现盈亏）
- src/platform_v2/paper_risk_context.py：纸面账户风险上下文提供器
- src/platform_v2/binance_demo_execution.py：Binance Futures Demo 专用执行适配器（Demo 域名固定、幂等市价单、reduce-only 平仓、Algo 止损/止盈保护单）
- src/platform_v2/binance_demo_risk_context.py：Demo 账户/仓位/日内损益/近一分钟订单数风险上下文
- src/platform_v2/audit.py：SQLite 审计记录及敏感字段递归脱敏
- src/platform_v2/orchestrator.py：分析、风控、幂等提交和异常审计编排
- src/platform_v2/runtime.py：隔离的 paper / Futures Demo 依赖组装
- src/platform_v2/autonomous.py：明确授权后运行的顺序式 Demo 自主分析循环
- src/platform_v2/market_stream_hub.py：公共主网 mark price/kline WebSocket 缓存，断线自动重连，REST 价格回退
- src/platform_v2/web.py + templates/mobile_v2/index.html：Bearer 密码保护的手机后台，Demo 独立授权/撤销和分析执行入口
- templates/mobile_v2/manifest.webmanifest + sw.js：可安装 PWA manifest 与通知 service worker（目前前台/已打开控制台提醒，不含离线 Web Push）
- 后续 API/UI：src/api/v2/、templates/mobile_v2/

## 交付阶段
A. 领域契约、端口、决策校验、风控门和单元测试。
B. Binance 市场数据适配器与断线恢复。
C. AI 多周期分析提供器、结构化决策和持久化审计。
D. paper 执行器、订单状态机、部分成交与幂等。
E. Futures Demo 适配器并完成端到端测试。
F. 账户对账、保护单和手机后台。
G. 主网适配器仅在前述测试全部通过后接入；部署仍由用户显式授权。

## 当前状态
已完成领域契约、AI 决策校验、确定性风险门、多周期 EMA 策略、Binance USD-M 公共行情 REST 适配器、Anthropic 分析适配器、纸面执行适配器、纸面风险上下文、SQLite 脱敏审计、统一编排服务及基础单元测试。当前已增加独立 Futures Demo runtime、Demo 状态/分析执行 API，以及手机端授权与撤销按钮。Demo 默认关闭；只有服务器设置 V2_DEMO_ENABLED=true 并配置 BINANCE_FUTURES_DEMO_API_KEY / BINANCE_FUTURES_DEMO_API_SECRET 后才会初始化；用户仍须在手机后台明确点击“授权并启动 Demo 自动交易”，默认 user_authorized=false。授权后，顺序式循环按 V2_DEMO_SYMBOLS（默认 BTCUSDT）、V2_DEMO_ORDER_NOTIONAL（默认 25 USDT）和 V2_DEMO_SCAN_INTERVAL_SECONDS（默认 60 秒）周期执行 AI 评估；点击授权时会先逐个检查并在无持仓/挂单时将交易对切换为逐仓、设置目标杠杆并复核；若账户为双向持仓/多资产模式或存在不允许修改的持仓/挂单，会拒绝启动。撤销授权会先关闭授权，再停止循环，并只取消本平台以 `v2_` 前缀创建的未完成开仓普通订单；不取消手动订单、平仓单或保护单。为防止周期性重复加仓，已有持仓时禁止 scale-in，只有 AI CLOSE 路径可以自动 reduce-only 平仓；未完成的交易所订单会阻止新开仓，避免网络异常后重复提交。V2_DEMO_LEVERAGE 必须与交易所该交易对实际杠杆一致，且当前风险上下文仅支持单向持仓、逐仓和单资产保证金。当前已实现成交后安装并核验 close-all 止损/止盈 Algo 订单；若任一保护腿失败会返回人工介入状态，并在已有仓位缺少两类保护单时拒绝新开仓。仍未完成：Demo 端到端真实订单验证、持久化订单生命周期/部分成交和断线未知订单恢复、WebSocket K 线事件序列一致性校验、私有账户流重连后完整对账、持久化订单生命周期/未知提交恢复、长期运行与异常恢复验收、后台部署验收及主网执行。当前虽已具备 Demo 自主循环、AI CLOSE 和成交后保护单的代码路径，但尚未在真实 Demo 账户完成端到端验证，也未完成长期运行与恢复验收，因此不能用于实盘。


## Paper 模式启动
安装项目运行依赖后，在环境变量中设置 `ANTHROPIC_API_KEY` 和至少 24 字符的随机 `V2_DASHBOARD_TOKEN`。可选设置 `V2_MAX_POSITION_NOTIONAL`、`V2_MAX_DAILY_LOSS`、`V2_MAX_LEVERAGE`、`V2_PAPER_BALANCE`、`V2_PAPER_LEVERAGE`、`V2_AUDIT_PATH`。然后运行：

```bash
uvicorn src.platform_v2.web:app --host 0.0.0.0 --port 8000
```

手机打开服务地址后输入 `V2_DASHBOARD_TOKEN`。该入口只会创建 paper runtime，代码不接受 Binance 下单密钥，也不会发送真实订单。部署时必须通过 HTTPS 访问并保护环境变量。


## Futures Demo（仅测试环境）
默认保持关闭。服务器管理员明确配置以下环境变量后，才会创建 Demo runtime：

- `V2_DEMO_ENABLED=true`
- `BINANCE_FUTURES_DEMO_API_KEY`
- `BINANCE_FUTURES_DEMO_API_SECRET`
- `V2_DEMO_LEVERAGE=1`（必须与 Demo 账户该交易对实际杠杆一致）
- 同时仍需 `ANTHROPIC_API_KEY`、`V2_DASHBOARD_TOKEN` 和风险参数

密钥只能存放在 Codespaces/部署环境的 Secrets 或环境变量中，不能写入代码、提交到 GitHub 或输入手机网页。Demo 签名交易执行 URL 固定为 `https://demo-fapi.binance.com`，不能通过配置切换到主网；行情分析读取公开主网行情 `https://fapi.binance.com`，不需要交易密钥；公开行情 WebSocket 使用新版 `wss://fstream.binance.com/market/stream` 路由，mark price 有 5 秒新鲜度检查，过期时回退 REST。

启动后，在手机控制台先读取 Demo 状态，再点击“授权 AI 在 Demo 自动下单”。授权状态默认关闭，撤销授权会阻止新的 AI 评估/开仓请求，但不会自动平掉已有仓位；已有仓位仍需单独管理。Demo 目前仍处于集成开发阶段，未经订单生命周期、保护单和恢复测试，不得当作可持续运行的自动交易服务。


## Demo 保护单说明
成交确认后，编排器会根据成交后交易所仓位的真实 entryPrice，按 `V2_DEMO_STOP_LOSS_PCT`（默认 1%）与 `V2_DEMO_TAKE_PROFIT_PCT`（默认 2%）计算保护价，并调用 USDⓈ-M Algo Order API 创建 `STOP_MARKET` 与 `TAKE_PROFIT_MARKET`，使用 `closePosition=true` 和 `workingType=MARK_PRICE`。两条保护单都必须返回 `algoStatus=NEW` 才视为安装成功。若第二条失败，会尝试撤销第一条；撤销也失败时明确要求人工介入。该逻辑尚未完成触发后后台持续清理与断线恢复验收，不能视为生产级保护服务。


Demo 自主循环只在手机端明确授权后启动。撤销授权会把风控上下文的授权标志先设为 false，再请求循环停止；编排器还会在下单前重新读取授权和账户状态。每个交易对同一时间只允许一个持仓，不自动金字塔加仓；AI 输出 CLOSE 时会读取交易所真实持仓数量并走 reduce-only 平仓路径。循环运行期间禁用同一交易对的手动重复评估接口。

Demo 自动授权前会调用币安 Futures Demo 接口为无仓位、无挂单的交易对设置逐仓和指定杠杆；如果已有仓位/订单，不会强行修改设置。授权所需的 API key 应只授予 Futures 交易及读取权限，不要开启提现权限。


手機控制台會定期刷新行情及 Demo 狀態。撤銷 Demo 授權會停止新一輪 AI 評估，並嘗試取消本平台尚未完成的開倉訂單；若交易所無法確認取消，接口會回報錯誤，需人工檢查。撤銷授權不會自動平掉現有持倉，也不會移除保護單。


行情 API 會優先使用新鮮的 WebSocket mark price；同時使用 REST 補回多週期 K 線歷史，避免剛連線時只顯示一根即時 K 線。WebSocket 價格超過新鮮度門檻時回退 REST。手機頁面通知目前是瀏覽器頁面通知，需使用支援通知的瀏覽器、允許通知權限並保持控制台頁面開啟；尚未提供關閉頁面後的 Web Push 推播。


若市价单请求超时、成交状态不明或成交/保护状态未确认，平台会在 SQLite 审计库中为该交易对写入持久化未知订单锁。该交易对后续自动循环会停止提交新订单，直到操作员在币安 Demo 账户检查订单、持仓和保护单后，在手机控制台点击“确认交易所对帐并解除未知订单锁”；服务端还会再次核对未完成订单及持仓保护状态。该人工解除动作不会替代交易所核对，也不会直接改写持仓。


Demo 自主循环目前是单进程内的 asyncio task。部署时必须使用单个 Uvicorn worker（不要配置 --workers 2 或更高），否则多个 worker 会各自启动独立循环。多实例/多进程部署需要先完成分布式租约和单实例执行锁。
