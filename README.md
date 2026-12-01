# 潜在客户挖掘

[潜在客户挖掘 MCP](https://www.handaas.com/) 提供 236 字段高级筛选预览与大批量异步导出、产业链下游与多维反向召回、候选企业工商/标签/工厂/渠道/招投标核验及经营风险排查查询。服务只负责按产品取数；名单、多高筛组合与集合打标策略、查询账本、AI 语义研判与报告交付由客户端 `prospect-mining-skill` 或任务系统管理。

## 主要功能

- **高级筛选引擎（5 个工具）**：236 字段 `filter` 条件组实时预览（总数与首页/翻页样本）、≤100,000 家大批量异步导出任务创建与结果获取，以及 11 参数轻量高筛计数与列表查询。
- **产业链下游与多维反向召回（11 个工具）**：按自身产品推荐下游行业/产品、产业链潜客搜索，以及按产品、招聘岗位、专利、资质证书、制造工厂、经销渠道、招投标公告、展会展商、区域高潜客群反查目标企业。
- **候选核验、风险排查与可选触达（14 个工具）**：覆盖工商照面、企业标签、四档企业指标、关键词检索核验、工厂产线与产能、渠道属性、招聘明细、企业招投标、备案域名与官网功能模块、经营异常、法律诉讼与失信/被执行风险，以及显式授权后的公开联系方式与办公地址明细。

共 **30 个工具对应 30 个旷湖数据产品**。每次调用仅向网关发起一次固定产品或单页查询（可能计费），不自动翻页、不自动重试，不在服务端保存任务计划、客户名单或运行状态。

## 使用场景

1. **精准多高筛圈选客群**：结合国标行业、主营业务词、区域地址、`toB`/生产型与资质专利条件构建高筛白名单组合，实时评估全库匹配量级并拉取合格目标企业。
2. **大名单高筛集合低成本打标**：大名单场景下，客户端可通过少量 236 字段高筛条件组与主池做交集查询，为全池企业批量构建资质、经营属性、人员规模与注册资本分档标签，大幅降低单企明细调用成本。
3. **多信号交叉挖潜与上游洞察**：从招标采购方、招聘扩产岗位、发明专利与高企认证、展会参展等独立信号反向发现高匹配制造与 B2B 客户。
4. **直客工厂 vs 渠道同行甄别**：通过工商经营范围、工厂档案与企业渠道属性数据，区分终端制造直客与经销代理/疑似同行主体，避免拓客误触。
5. **合规与经营风险前置排险**：在分配销售跟进前排查吊销/注销、经营异常及失信/限高/被执行等重大合规风险。
6. **大批量异步池导出**：当精准条件命中超过单次同步 500 条深度限制（尤其是 `> 1,000` 家全量交付）时，通过异步导出任务接口合规拉取全量合规名录。
7. **多形态标准接入**：支持本地 STDIO 子进程与自建 Streamable HTTP 服务（含受控 Bearer 鉴权与 TLS 反向代理接入）。

## 环境要求

- Python 3.10+
- 依赖包：`mcp>=1.26,<2`、`python-dotenv>=1.0`、`httpx>=0.27`、`uvicorn>=0.30`、`anyio>=4.0`、`starlette>=0.37`，见 [`requirements.txt`](requirements.txt)
- 单独调用本 MCP 取数无需安装配套 `prospect-mining-skill`，也无需配置数据库或前端图表依赖。

## 本地快速启动

### 1. 克隆项目

GitHub（公开仓库）：

```bash
git clone https://github.com/handaas/prospect-mining-mcp-server.git
cd prospect-mining-mcp-server
```

也可从 [Gitee 镜像](https://gitee.com/handaas/prospect-mining-mcp-server) 克隆。已在 HandaaS 工作区时，直接进入已有的 `prospect-mining-mcp-server` 目录即可。

### 2. 创建虚拟环境并安装依赖

```bash
python3 -m venv mcp_env
source mcp_env/bin/activate
python -m pip install -r requirements.txt
```

### 3. 环境配置

首次配置时复制模板（已有 `.env` 不覆盖）：

```bash
test -e .env || cp .env.example .env
```

在 `.env` 中填写你在 [HandaaS 平台](https://www.handaas.com/) 开通对应数据产品后获得的旷湖对接器凭据：`INTEGRATOR_ID`、`SECRET_ID`、`SECRET_KEY`（参见 [`.env.example`](.env.example)）。如仅通过 STDIO 启动并交由外部客户端或 `HANDAAS_UNIFIED_ENV` 注入，请勿将凭据提交到仓库、URL、日志或共享配置中。

- 凭据优先从进程环境变量读取，未设置时从本项目 `.env` 读取。启动服务与执行 `tools/list` 不会访问旷湖；实际调用工具才会发起签名请求（可能计费）。
- `PROSPECT_LIVE` 默认为 `1`（开启真实上游查询）；演练联调且不访问上游时可设 `PROSPECT_LIVE=0`。仅接受 `0` 或 `1`，其他值将拒绝启动。

### 4. Streamable HTTP 启动服务

使用 Streamable HTTP 模式时，必须在服务端 `.env` 或进程环境中设置本服务专属令牌 `PROSPECT_MINING_MCP_TOKEN`（至少 **32 个非空白可打印 ASCII 字符**的随机字符串，妥善保管、切勿泄露或写入 URL），然后启动：

```bash
./start_mcp_server.sh streamable-http
```

也可直接启动服务脚本：

```bash
python server/mcp_server.py streamable-http
```

- 默认端点：`http://127.0.0.1:8000/mcp`，所有 HTTP 请求必须在请求头携带 `Authorization: Bearer <token>`（禁止将令牌拼接在 URL 中）。
- 本服务支持 `stdio`（默认）与 `streamable-http`，不支持 SSE。
- 可选监听与安全白名单环境变量：
  - `PROSPECT_HTTP_HOST`（默认 `127.0.0.1`）
  - `PROSPECT_HTTP_PORT`（默认 `8000`）
  - `PROSPECT_ALLOWED_HOSTS` / `PROSPECT_ALLOWED_ORIGINS`（英文逗号分隔可信 Host 或完整 Origin，禁止使用通配符 `*`）

### 5. Cursor / Cherry Studio MCP 配置（Streamable HTTP）

服务启动后，在支持 Streamable HTTP 的客户端配置中填入服务地址与 Bearer 请求头（将 `{service_token}` 替换为你的 `PROSPECT_MINING_MCP_TOKEN`）：

```json
{
  "mcpServers": {
    "prospect-mining-mcp-server": {
      "url": "http://127.0.0.1:8000/mcp",
      "headers": {
        "Authorization": "Bearer {service_token}"
      }
    }
  }
}
```

## STDIO 版安装部署

### 设置 Cursor / Cherry Studio MCP 配置

先完成「本地快速启动」的第 1–3 步，并将以下 `{workdir}` 替换为 `prospect-mining-mcp-server` 目录的绝对路径。STDIO 模式由客户端直接拉起子进程，无需单独启动 HTTP 端口或配置 `PROSPECT_MINING_MCP_TOKEN`：

```json
{
  "mcpServers": {
    "prospect-mining-mcp-server": {
      "command": "{workdir}/mcp_env/bin/python",
      "args": ["{workdir}/server/mcp_server.py", "stdio"]
    }
  }
}
```

手动调试可执行 `./start_mcp_server.sh stdio`。STDIO 的标准输出（`stdout`）专供 MCP JSON-RPC 协议帧通信；配套 `prospect-mining-skill` 启动 STDIO 时会传入 `--query-contract v1` 并校验 30 个工具的 `_meta.prospect_query_contract == "v1"`，普通 MCP 客户端可省略该参数。

## Remote 与自建部署

目前尚未发布经统一核验的官方托管 Remote 端点；GitHub 与 Gitee 地址均为源码仓库，不是可直接连接的 MCP URL。请勿复用其他域 MCP 服务的 Remote 地址或共享令牌。

如需跨机器远程接入，请自行在可信 TLS 反向代理后暴露 Streamable HTTP 实例，配置 `PROSPECT_ALLOWED_HOSTS` / `PROSPECT_ALLOWED_ORIGINS` 白名单并严格通过 `Authorization: Bearer` 鉴权。

## 可用工具

客户端应先通过 `tools/list` 获取实时工具 Schema、必填项与枚举，一切产品路由与 **236 个白名单字段**均内置在 [`server/mcp_server.py`](server/mcp_server.py) 中，客户端不可自传未登记的 `product_id` 或网关 URL。

**统一调用约定：**

- **236 字段高级筛选 `filter` 与跨接口单位规则**：
  - 顶层须包裹在 `{"must": [...]}` 或 `{"should": [...]}`；禁止使用 `must_not` 与 `correlation_dimension`（网关会静默忽略）。
  - **高筛 `filter` 不支持 `unit` 键或带单位字符串**（传参会报 `2007`）：`regCapitalRmb`/`totalPayAmount`/`totalSubscriptionAmount`/`annualTurnoverAlgV2`（字符串数值）及 `totalAssets`/`totalLiabilities`/`totalOperatingIncome`/`netProfit`/`profit`/`totalTax` 等 10 个资本/营收/年报财务字段入参实测均为**万元**；`recruitingAvgWorkingSalary` 为**元/月**；`maxRatio` 为 **`%`（0–100）**。
  - **跨接口单位区分**：轻量高筛 `simple_filter_*` 入参 `regCapitalRmbGte`/`totalPayAmountGte` 网关实测为**万元**（上限 `< 999999`，注：`server/mcp_server.py` 历史参数描述误标“人民币元”，请以网关实测万元口径为准）；`downstream_enterprises` 入参为**万元**而返回 `regCapitalRmb` 为**元**；`enterprise_base`/`factory_info` 返回金额为**元**（部分出参自带 `unit`/`origin`），请勿将出参元值直接填入高筛入参。
  - **`address` 路径格式**：高筛 `filter` 中普通省份推荐不带后缀（如 `[["广东","深圳市"]]`），直辖市必须短名 `[["北京"]]`（写 `[["北京市"]]` 静默返回 0）且下钻区县须写三级 `[["北京","北京市","海淀区"]]`（跳级写 `[["北京","海淀区"]]` 静默返回 0）；而 `simple_filter_*` 轻量高筛带行政区划后缀（如 `[["广东省","深圳市"]]`）。
- **同步翻页与全量异步导出流程**：`prospect_query_advanced_filter_preview` 单条件组同步翻页上限为 `500` 条（`pageSize=50`、`pageIndex=1..10`）；`501–1,000` 条可互斥分片或走异步任务；**超过 `1,000` 条需要全量导出交付时**，应先调用 `prospect_query_advanced_filter_create_task`（高筛条件组创建任务，上限 `100,000` 条）取得 `taskId`，再轮询 `prospect_query_advanced_filter_task_result`（高筛条件组获取名单）查询导出进度 `status`，待任务完成返回 `url` 后下载全量清单文件并合入交付物。
- **主体标识与分页约定**：单企查询通常传入 `matchKeyword`，并用 `keywordType` 明确指定 `name`（默认）/ `nameId` / `regNumber` / `socialCreditCode`；关键词搜索仅返回候选列表，禁止直接默认第一条为确权主体。所有分页接口页码 `pageIndex` 从 `1` 开始，单页不等同全量；不使用的可选字段直接省略，勿传 `null`。
- **响应与空值契约**：成功返回优先读取 `structuredContent`（结构为 `{"data": {...}}`）或解析 `content[0].text`。数值、比例保留网关原始精度，零值返回 `0` 与缺失字段严格区分；未返回数据或返回空对象时切勿自行脑补或推算。
- **授权边界**：`prospect_query_enterprise_contacts` 仅在用户明确授权查询触达信息时调用，并须严格遵守联络合规要求。

### 30 个工具清单

| 工具 | 上游产品 | 分类 | 分页 | 说明 |
| --- | --- | --- | --- | --- |
| `prospect_query_advanced_filter_preview` | 高筛条件组查看名单 | 高级筛选 | 每页最多 50 条 | 236 字段高筛 DSL 实时预览命中总数与名单样本 |
| `prospect_query_advanced_filter_create_task` | 高筛条件组创建任务 | 高级筛选 | — | 创建 236 字段高筛异步导出任务（最多导出 100,000 条） |
| `prospect_query_advanced_filter_task_result` | 高筛条件组获取名单 | 高级筛选 | — | 轮询异步导出任务状态与结果下载链接 |
| `prospect_query_simple_filter_count` | 高筛获取总数 | 高级筛选 | — | 11 参数轻量高筛统计命中总量（回退方案） |
| `prospect_query_simple_filter_list` | 高筛企业列表 | 高级筛选 | 每页最多 10 条 | 11 参数轻量高筛分页查询企业列表 |
| `prospect_query_downstream_products` | 下游产品 | 产业链/反向召回 | — | 根据输入产品词推荐下游应用产品与目标行业词库 |
| `prospect_query_downstream_enterprises` | 潜客搜索 | 产业链/反向召回 | 每页最多 50 条 | 产业链潜客直推（返回企业与关联匹配理由） |
| `prospect_query_search_by_product` | 产品查询企业 | 产业链/反向召回 | 每页最多 50 条 | 按主营产品或服务关键词反查经营企业 |
| `prospect_query_search_by_job` | 岗位查询企业 | 产业链/反向召回 | 每页最多 50 条 | 按招聘岗位关键词反查近期扩编企业 |
| `prospect_query_search_by_patent` | 专利查询企业 | 产业链/反向召回 | 每页最多 50 条 | 按专利名称/技术词反查研发创新主体 |
| `prospect_query_search_by_certificate` | 证书查询企业 | 产业链/反向召回 | 每页最多 50 条 | 按资质证书名称反查持证企业 |
| `prospect_query_search_factories` | 工厂搜索 | 产业链/反向召回 | 每页最多 10 条 | 按产品/工艺/地区条件搜索制造工厂 |
| `prospect_query_search_channels` | 渠道搜索 | 产业链/反向召回 | 每页最多 50 条 | 按产品/地区/内外贸属性搜索经销渠道商 |
| `prospect_query_search_bidding` | 招投标搜索 | 产业链/反向召回 | 每页最多 50 条 | 按招标标的、地区、金额区间与时间反查历史采购记录 |
| `prospect_query_search_exhibitors` | 展商搜索 | 产业链/反向召回 | 每页最多 50 条 | 按展会名称/地区/参展活跃度筛选展商 |
| `prospect_query_high_potential_cohort` | 高潜企业客群 | 产业链/反向召回 | 每页最多 10 条 | 按省市区查询高企/专精特新培育高潜客群 |
| `prospect_query_enterprise_base` | 工商照面 | 核验补全 | — | 查询企业工商基础档案、行业代码与经营范围 |
| `prospect_query_enterprise_tags` | 企业标签 | 核验补全 | — | 查询业务标签、高企/专精特新资质与风险标记 |
| `prospect_query_enterprise_metrics` | 企业指标 | 核验补全 | — | 查询四档规模标签及规上/限上工业标志 |
| `prospect_query_enterprise_search` | 关键词查询企业 | 核验补全 | 每页最多 50 条 | 模糊检索候选主体、核对名称与曾用名 |
| `prospect_query_factory_info` | 工厂信息 | 核验补全 | — | 查询工厂产线数、月产值、设备与代工模式 |
| `prospect_query_enterprise_channels` | 企业渠道信息 | 核验补全 | — | 识别经销/代理渠道商与终端生产企业角色 |
| `prospect_query_recruitment_details` | 招聘明细 | 核验补全 | 每页最多 50 条 | 查询企业近期招聘岗位、薪资与岗位描述 |
| `prospect_query_enterprise_bids` | 企业招投标信息 | 核验补全 | 每页最多 50 条 | 查询企业历史招投标角色（招标/中标）与标的物 |
| `prospect_query_enterprise_domains` | 域名信息 | 核验补全 | 每页最多 50 条 | 查询备案域名、主页网址与审核时间 |
| `prospect_query_enterprise_website` | 企业官网信息 | 核验补全 | — | 查询官网在线客服、案例展示、HTTPS 与解决方案等模块 |
| `prospect_query_enterprise_operating_anomalies` | 经营异常 | 风险排查 | — | 查询工商经营异常列入与移出明细 |
| `prospect_query_enterprise_litigation` | 法律诉讼风险概况 | 风险排查 | — | 查询开庭/裁判/被执行/失信/限高风险数量及明细 |
| `prospect_query_enterprise_contacts` | 联系方式 | 可选触达 | — | 显式授权后查询公开联系方式（`0`手机/`1`座机/`2`邮箱） |
| `prospect_query_office_details` | 办公地址明细 | 可选触达 | 每页最多 10 条 | 查询实际办公地址、来源与所在产业园区 |

## 使用注意事项

- **计费与防重发边界**：每次 `tools/call` 最多向旷湖发起一次签名请求（可能产生计费），服务不会自动翻页、不自动重发；连续查询进度控制与缓存复用应由客户端或 `prospect-mining-skill` 账本负责。
- **错误码约定**（`isError=true` 时返回脱敏错误 `code` 与说明，严禁将其误判为零值或空结果）：
  - `invalid_argument`：入参类型或 236 字段高筛 DSL 校验未通过（未发起上游请求）
  - `live_disabled`：`PROSPECT_LIVE=0` 已关闭真实上游查询
  - `configuration_error`：缺少或无效的网关凭据（`INTEGRATOR_ID`/`SECRET_ID`/`SECRET_KEY`）或 HTTP 令牌配置
  - `upstream_denied`：上游鉴权失败或对接器未开通该数据产品权限
  - `upstream_unavailable`：请求未送达网关或上游限流暂不可用
  - `upstream_rejected`：上游网关明确拒绝当前请求参数
  - `internal_error`：服务内部处理异常且未确认发送上游
  - `billing_unknown`：网络超时、连接中断、上游 5xx 或响应格式不可验证；**是否计费待核，客户端绝对不得自动重发同一请求**
- **时效与证据诚实**：高筛、标签与工商照面反映当前公开快照，招投标/异常反映历史公开事实；结果**不代表购买意向或成交概率预测**。
- **配套全流程客户端**：需要前置调研、多高筛组合、AI 逐企研判、6-Sheet 中文 Excel 与 HUD 作战大屏报告交付时，请搭配 `prospect-mining-skill` 使用。

## 使用提问示例

### `prospect_query_advanced_filter_preview`（多条件精准高筛预览）

> 帮我用高筛预览筛选广东省深圳市、东莞市属于电气机械或专用设备制造业、在营且近两年有“动力电池”或“储能”业务词的 `toB` 生产型企业，返回总命中数与第 1 页前 20 条样本。

### `prospect_query_advanced_filter_create_task` & `task_result`（大池全量异步导出）

> 刚才的高筛组合命中超过 1,000 家，帮我先创建异步导出任务获取 `taskId`，再轮询 `prospect_query_advanced_filter_task_result` 确认导出结果链接。

### `prospect_query_downstream_enterprises`（产业链下游潜客直推）

> 以“工业视觉缺陷检测设备”为核心产品词，调用 `prospect_query_downstream_enterprises` 查看第 1 页推荐的下游潜在制造企业与关联推荐理由。

### `prospect_query_search_bidding` & `search_factories`（招投标甲方与工厂反查）

> 检索近一年广东省内标题含“电池视觉检测”的招标公告记录，并在深圳市筛选锂电装备相关制造工厂前 10 条档案。

### `prospect_query_enterprise_base` & `enterprise_channels`（直客 vs 渠道核验）

> 用准确企业全称或统一社会信用代码核验这家公司的工商经营范围、注册资本（万元），并调用 `prospect_query_enterprise_channels` 确认它属于终端生产厂还是经销代理商。

### `prospect_query_enterprise_operating_anomalies` & `enterprise_litigation`（拓客前置风险排查）

> 检查这家高优目标客户是否存在经营异常未移出记录或失信、限高、被执行风险概况，按原文事实列出，不要推断成单风险结论。

## 测试验证

在服务项目目录中运行离线校验与单元测试：

```bash
python -m py_compile server/*.py
python -m unittest discover -s tests -v
```

`tests/test_prospect_service.py` 使用离线构造参数与 `MockTransport` 验证全部 30 个产品路由与 236 字段高筛校验规则、计费未知故障映射、`PROSPECT_LIVE` 开关及 STDIO / Streamable HTTP 鉴权逻辑。离线测试不请求真实旷湖网关，不代表线上对接器订阅权限或账户余额状态。
