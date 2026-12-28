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
- 后续适配器：adapters/binance_market_data.py、adapters/binance_execution.py、adapters/ai_provider.py
- 后续应用服务：services/market_pipeline.py、services/trading_orchestrator.py、services/reconciliation.py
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
本分支是 V2 新架构起点，先建立领域契约、AI 决策校验、风控门控接口和架构说明。尚未接入旧版引擎、币安真实执行或手机 UI，不应视为可实盘运行版本。
