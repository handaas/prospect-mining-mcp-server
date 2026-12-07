"""潜在客户挖掘 MCP 服务：每次工具调用只查询一个旷湖产品，不保存任务状态。"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import logging
import math
import os
import re
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import anyio
import httpx
import uvicorn
from dotenv import load_dotenv
from mcp import types
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.responses import JSONResponse
import threading
import time

GATEWAY_BASE_URL = "https://console.handaas.com/api/v1/integrator/call_api"
REQUEST_TIMEOUT_SECONDS = 30.0
CREDENTIAL_NAMES = ("INTEGRATOR_ID", "SECRET_ID", "SECRET_KEY")

# 官方接口文档模板 code=10000；现有产品网关实测 code=1。只认这两个成功码，
# 不把 0、200 等未记录值当作成功。
_SUCCESS_CODES = frozenset({"1", "10000"})
_EMPTY_CODE = "10001"
_EMPTY_MESSAGE = "查询数据为空"

_DATE_PATTERN = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_MAX_STRING_LEN = 500
_MAX_FILTER_LEN = 65536
_MAX_FILTER_DEPTH = 8

# 非超时的连接失败可确定“尚未把请求送达网关”；任何超时及发送后异常都按计费未知处理。
_NOT_SENT_ERRORS = (
    httpx.ConnectError,
    httpx.ProxyError,
    httpx.UnsupportedProtocol,
)

# 690dcb1b9c9dc8d0ff3c40eb / 690460c084846dd1c939abef 官方 fixed_params.allow_fields（共 236 个字段）。
ADVANCED_FILTER_ALLOW_FIELDS: frozenset[str] = frozenset({
    "name", "desc", "regCapitalRmb", "foundTime", "address", "addressValue",
    "operStatus_v2", "industriesV2", "branchOfficeNumber", "business", "holderTypeList",
    "enterpriseType", "hasAnnualReport", "hasMobile", "hasPhone", "hasEmail",
    "contactSource", "recruitingSource", "recruitingCurrentNo", "recruitingCurrentCount",
    "recruitingLastThreeMonthNo", "recruitingLastThreeMonthCount", "recruitingName",
    "recruitingDesc", "recruitingPublishedTime", "benefitList", "recruitingAvgWorkingSalary",
    "recruitingAddress", "recruitingAvgUpdate", "recruitingTypes", "homepage", "hasICP",
    "ICPListNumber", "filingAuditTimeList", "hasDomainServiceOnLine", "hasDomainHttps",
    "domainServiceOnLineList", "domainHomepageLayout", "domainTitle", "domainKeywords",
    "domainDesc", "icpHomepageContent", "ipOperator", "ipAddress", "weightOnBaidu",
    "weightOn360", "baiduCitedNo", "360CitedNo", "domainTechnologies", "W3CDeviate",
    "avgErrorRate", "avgResponseTime", "domainAge", "domainExpireDate", "mediaCount",
    "businessType", "mediaName", "prmtText", "prmtKeys", "hasMaimai", "hasLinkedin",
    "hasPrmt", "prmtSources", "lastPrmtTime", "prmtLinksNumber", "prmtKeysNumber",
    "prmtCompetitorsNumber", "hasWeibo", "financingNumber", "financingSeries", "hasWeMedia",
    "weiboOrgNumber", "appNumber", "appClass", "appStores", "appAvgRate", "appPublishTime",
    "appUpgradeTime", "appTotalDownloadCount", "appNames", "appDescList", "certTypeList",
    "certNumberThisYear", "certFirstPublishTime", "certLastPublishTime", "hasCertificate",
    "certNumber", "certStandardList", "certIdList", "arAddress", "hasLicenseList",
    "licenseAuthority", "licenseContent", "licenseListCount", "hasTrademark", "tmValidNumber",
    "operBrandList", "hasPatent", "patentTypeList", "patentApplicationNumberThisYear",
    "patentPublicationNumberThisYear", "patentNameList", "patentNumber", "hasSR", "srNumber",
    "srName", "hasCR", "crNumber", "crName", "ecShopProducts", "ecShopBrands", "ecShopNumber",
    "ecSources", "ecShopItemCategories", "ecShopNameList", "ecShopEarliestFoundTime",
    "ecShopAvgRates", "ecShopItemCount", "hasNews", "lastMonthNewsCount", "hasInvestment",
    "hasGoods", "goodsNumber", "enterpriseScaleAlgV2", "isHighTechEnterprise", "isTopEnterprise",
    "isGazelleEnterprise", "isUnicornEnterprise", "hasHighFreqContact", "hasNotHighFreqContact",
    "highFreqContactTypeList", "notHighFreqContactTypeList", "hasBidding", "hasWechat",
    "hasApplication", "goodsNameList", "hasTaxCreditRating", "hasWeiboOrg", "mobileSourceList",
    "phoneSourceList", "emailSourceList", "arInsuranceNumber", "businessTags", "newsTitle",
    "certNameList", "hasCalInvestment", "recruitingNameLastMonth", "certExpireTimeList",
    "tmSpecialTimeList", "tmInvalidNumber", "biddingAnncTitleList", "taxQualificationList",
    "certStaffTypeList", "certStaffMajorList", "ecrCreditType", "ecrBusinessType",
    "ecrIndustry", "hasECRCreditRating", "prmtKeyLastMonth", "certTypeListLastThreeMonth",
    "certTypeListLastSixMonth", "businessKeywords", "hasStock", "isSpecializedAndNew",
    "isSpecializedAndNewGiant", "taxCreditRatingYearList", "hasBrand", "brandCount",
    "brandNameList", "brandIndustryList", "brandProductList", "annualTurnoverAlgV2",
    "biddingRole", "biddingAnncPubTimeList", "biddingAnncTypeList", "recruitingAddress.value",
    "licenseName", "LicenseBeginDateList", "LicenseEndDateList", "certAuthorityList",
    "patentApplicationDateList", "tmApplicationTime", "tmInternationalClass",
    "tmServiceDetail", "toBeRenewedCertTypeList", "patentPublicationDateList",
    "calPatentLegalStatusList", "enterpriseClassification", "lastAddressChangeDate",
    "enterpriseTmAddressChange", "anomalyRemoveReason", "recruitingSourceCount", "arYearList",
    "tmStatusV2", "totalTax", "totalAssets", "totalOperatingIncome", "netProfit", "profit",
    "totalLiabilities", "totalPayAmount", "hasStandard", "stdTitleList", "stdTypeList",
    "stdCount", "stdLatestIssueDate", "holderNumber", "maxRatio", "hasAlter", "financingYears",
    "registerNumber", "formerNames", "revokeReason", "deactivateReason", "deactivateDate",
    "revokeDate", "totalSubscriptionAmount", "alterDateList", "mobileRegion", "mobileNumber",
    "hasRecentlyContact", "hasValidMobile", "contactPositionRelates", "contactPositions",
    "hasAssociateContact", "associateContactTypeList", "hasInvoiceBank",
    "invoiceBankBranchName", "invoiceBankHeadName", "homepageReachability",
    "hasHomepageVerified", "hasFair", "fairTimes", "fairBeginTime", "fairName",
    "isPaperAnnualReport",
})

_FILTER_COMBINATORS = frozenset({"must", "should"})
_FILTER_LIST_OPS = frozenset({"eq", "neq", "in", "nin"})
_FILTER_RANGE_OPS = frozenset({"gte", "lte"})
_FILTER_EXIST_OPS = frozenset({"exist", "not_exist"})
_FILTER_ALL_OPS = _FILTER_LIST_OPS | _FILTER_RANGE_OPS | _FILTER_EXIST_OPS

# 实测 690dcb1b 在 PaaS 网关下：
# 1) must_not 会被静默忽略，排除必须写在 must 内的 nin / neq / not_exist；
# 2) 以下字段在当前 PaaS 索引下会返回 2010 受限错误（Skill 侧已配置实测替代方案，此处保持白名单兼容性但拒绝静默失效的 must_not）。
_CORRELATION_EXTRA_FIELDS: frozenset[str] = frozenset({
    "biddingAnncTitle", "biddingAnncPubTime", "biddingAnncType",
    "patentType", "calPatentLegalStatus", "patentApplicationDate", "patentPublicationDate",
    "certType", "certName", "certAuthority", "certExpireTime", "certStandard", "certId",
    "LicenseBeginDate", "LicenseEndDate", "stdTitle", "stdType",
})
_CORRELATION_ALLOW_FIELDS: frozenset[str] = ADVANCED_FILTER_ALLOW_FIELDS | _CORRELATION_EXTRA_FIELDS

_BIDDING_TYPES = frozenset({"招标预告", "招标公告", "变更补充", "中标公告", "采购意向", "废标终止"})
_PURCHASING_TYPES = frozenset({"政府", "学校", "医院", "公安", "部队", "企业"})


class Fault(Exception):
    """固定文案，不包含用户参数或上游数据。"""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def pack(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _validate_date(name: str, value: str) -> None:
    if not _DATE_PATTERN.fullmatch(value):
        raise Fault("invalid_argument", f"参数 {name} 必须是 YYYY-MM-DD 格式的有效日期。")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise Fault("invalid_argument", f"参数 {name} 不是有效的日历日期。") from None


def _validate_list_of_list(name: str, value: Any) -> None:
    if not isinstance(value, list) or not value or len(value) > 100:
        raise Fault("invalid_argument", f"参数 {name} 必须是非空的二维字符串数组。")
    for item in value:
        if not isinstance(item, list) or not item or len(item) > 4:
            raise Fault("invalid_argument", f"参数 {name} 的每一项必须是非空地区层级数组。")
        for seg in item:
            if not isinstance(seg, str) or not seg.strip() or len(seg) > 64:
                raise Fault("invalid_argument", f"参数 {name} 包含无效的地区字符串。")
            try:
                seg.encode("utf-8")
            except UnicodeEncodeError:
                raise Fault("invalid_argument", f"参数 {name} 含无效字符。") from None


def _validate_filter_operator_list(op_list: Any) -> None:
    if not isinstance(op_list, list) or not op_list:
        raise Fault("invalid_argument", "高筛条件字段值必须是非空操作符数组。")
    for item in op_list:
        if not isinstance(item, dict) or not item:
            raise Fault("invalid_argument", "高筛条件操作符项必须是非空对象。")
        # 允许范围操作符写成单对象双键 {"gte": ..., "lte": ...}，其他操作符须为单键对象
        if len(item) > 1 and not set(item.keys()).issubset(_FILTER_RANGE_OPS):
            raise Fault("invalid_argument", "高筛条件非范围操作符项必须是单键对象。")
        for op, val in item.items():
            if op not in _FILTER_ALL_OPS:
                raise Fault("invalid_argument", "高筛条件包含不支持的操作符。")
            if op in _FILTER_LIST_OPS:
                if not isinstance(val, list) or not val:
                    raise Fault("invalid_argument", "高筛条件列表型操作符值必须是非空数组。")
                for elem in val:
                    if isinstance(elem, list):
                        if not elem or any(not isinstance(sub, str) or not sub.strip() for sub in elem):
                            raise Fault("invalid_argument", "高筛条件二维枚举值包含空项。")
                    elif isinstance(elem, str):
                        if not elem.strip():
                            raise Fault("invalid_argument", "高筛条件字符串列表包含空字符串。")
                    elif type(elem) not in (int, float) or (isinstance(elem, float) and not math.isfinite(elem)):
                        raise Fault("invalid_argument", "高筛条件列表值类型无效。")
            elif op in _FILTER_RANGE_OPS:
                if isinstance(val, str):
                    if not val.strip():
                        raise Fault("invalid_argument", "高筛条件范围值不能为空字符串。")
                elif type(val) not in (int, float) or (isinstance(val, float) and not math.isfinite(val)):
                    raise Fault("invalid_argument", "高筛条件范围操作符值必须是有效数字或字符串。")
            elif op in _FILTER_EXIST_OPS:
                if isinstance(val, str):
                    if not val.strip():
                        raise Fault("invalid_argument", "高筛条件存在性操作符值不能为空。")
                elif type(val) not in (int, bool):
                    raise Fault("invalid_argument", "高筛条件存在性操作符值无效。")


def _validate_filter_node(node: Any, depth: int) -> int:
    """递归校验高筛条件组节点，返回实际包含的叶条件数量。"""
    if depth > _MAX_FILTER_DEPTH:
        raise Fault("invalid_argument", "高筛条件嵌套层级超过上限。")
    if not isinstance(node, dict) or not node:
        raise Fault("invalid_argument", "高筛条件节点必须是非空对象。")

    leaf_count = 0
    if "must_not" in node:
        raise Fault("invalid_argument", "旷湖高筛 PaaS 接口不生效 must_not，请改用 must 内的 nin / neq / not_exist 表达排除条件。")
    combinator_keys = [k for k in node if k in _FILTER_COMBINATORS]
    has_corr = "correlation_dimension" in node
    field_keys = [k for k in node if k not in _FILTER_COMBINATORS and k != "correlation_dimension"]

    if combinator_keys and (field_keys or has_corr):
        raise Fault("invalid_argument", "高筛条件节点不能混用逻辑组合键与字段条件。")
    if has_corr and not field_keys:
        raise Fault("invalid_argument", "高筛条件 correlation_dimension 必须与主字段条件同级。")

    for key in combinator_keys:
        children = node[key]
        if not isinstance(children, list) or not children:
            raise Fault("invalid_argument", "高筛条件逻辑组合数组不能为空。")
        for child in children:
            leaf_count += _validate_filter_node(child, depth + 1)

    for key in field_keys:
        if key not in ADVANCED_FILTER_ALLOW_FIELDS:
            raise Fault("invalid_argument", "高筛条件包含不在 236 字段白名单内的字段。")
        _validate_filter_operator_list(node[key])
        leaf_count += 1

    if has_corr:
        corr = node["correlation_dimension"]
        if not isinstance(corr, list) or not corr:
            raise Fault("invalid_argument", "高筛条件 correlation_dimension 必须是非空数组。")
        for sub in corr:
            if not isinstance(sub, dict) or not sub:
                raise Fault("invalid_argument", "高筛条件关联维度项必须是非空对象。")
            for sub_key, sub_val in sub.items():
                if sub_key not in _CORRELATION_ALLOW_FIELDS:
                    raise Fault("invalid_argument", "高筛条件关联维度包含不在白名单内的字段。")
                _validate_filter_operator_list(sub_val)
                leaf_count += 1

    return leaf_count


def _validate_filter_dsl(value: str) -> None:
    if len(value) > _MAX_FILTER_LEN:
        raise Fault("invalid_argument", "参数 filter 超过允许的最大长度。")
    try:
        parsed = json.loads(value)
    except Exception:
        raise Fault("invalid_argument", "参数 filter 必须是合法的 JSON 字符串。") from None
    leaf_count = _validate_filter_node(parsed, 0)
    if leaf_count < 1:
        raise Fault("invalid_argument", "参数 filter 必须至少包含一个有效筛选条件。")


def _validate_json_list_str(name: str, value: str, *, allow_nested: bool = False, allowed_values: frozenset[str] | None = None) -> None:
    try:
        parsed = json.loads(value)
    except Exception:
        raise Fault("invalid_argument", f"参数 {name} 必须是合法的 JSON 数组字符串。") from None
    if not isinstance(parsed, list) or not parsed:
        raise Fault("invalid_argument", f"参数 {name} 必须是非空 JSON 数组字符串。")
    if allow_nested:
        _validate_list_of_list(name, parsed)
        return
    for item in parsed:
        if not isinstance(item, str) or not item.strip():
            raise Fault("invalid_argument", f"参数 {name} 数组项必须是非空字符串。")
        if allowed_values is not None and item not in allowed_values:
            raise Fault("invalid_argument", f"参数 {name} 包含不在允许枚举内的值。")


def _validate_call(product_id: str, params: Mapping[str, Any]) -> dict[str, Any]:
    if product_id not in _INPUT_FIELDS:
        raise Fault("invalid_argument", "产品不在获准的上游白名单内。")
    route = ROUTES[product_id]
    fields = _INPUT_FIELDS[product_id]
    if not isinstance(params, Mapping) or params.keys() - fields.keys():
        raise Fault("invalid_argument", "参数不符合此工具定义的字段。")

    require_any = route["inputs"].get("require_any")
    if require_any and not any(key in params for key in require_any):
        raise Fault("invalid_argument", "至少需要提供一个有效筛选条件，禁止空条件全库扫描。")

    for name, field in fields.items():
        if name not in params:
            if field.get("required"):
                raise Fault("invalid_argument", f"缺少必填参数 {name}。")
            continue
        value = params[name]
        ftype = field["type"]

        if ftype == "integer":
            minimum = field.get("min", 1)
            maximum = field.get("max")
            if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
                raise Fault("invalid_argument", f"参数 {name} 必须是工具范围内的整数。")
            if "enum" in field and value not in field["enum"]:
                raise Fault("invalid_argument", f"参数 {name} 不在允许的枚举内。")
            continue

        if ftype == "number":
            minimum = field.get("min", 0)
            if type(value) not in (int, float) or (isinstance(value, float) and not math.isfinite(value)) or value < minimum:
                raise Fault("invalid_argument", f"参数 {name} 必须是工具范围内的有效数值。")
            continue

        if ftype == "list_of_list":
            _validate_list_of_list(name, value)
            continue

        # 字符串类型统一校验
        if not isinstance(value, str) or not value.strip():
            raise Fault("invalid_argument", f"参数 {name} 必须是非空字符串。")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise Fault("invalid_argument", f"参数 {name} 含无效字符。") from None

        fmt = field.get("format")
        if fmt == "filter_dsl":
            _validate_filter_dsl(value)
            continue

        if len(value) > field.get("max_length", _MAX_STRING_LEN):
            raise Fault("invalid_argument", f"参数 {name} 超过允许的最大长度。")
        if "enum" in field and value not in field["enum"]:
            raise Fault("invalid_argument", f"参数 {name} 不在允许的枚举内。")
        if fmt == "date":
            _validate_date(name, value)
        elif fmt == "bidding_type_json":
            _validate_json_list_str(name, value, allowed_values=_BIDDING_TYPES)
        elif fmt == "region_json_lol":
            _validate_json_list_str(name, value, allow_nested=True)
        elif fmt == "purchasing_type_csv":
            tokens = [seg.strip() for seg in value.split(",") if seg.strip()]
            if not tokens or any(tok not in _PURCHASING_TYPES for tok in tokens):
                raise Fault("invalid_argument", f"参数 {name} 必须是合法的招标单位类型逗号分隔枚举。")

    return dict(params)


def _credentials() -> tuple[str, str, str]:
    values: dict[str, str] = {}
    missing: list[str] = []
    invalid: list[str] = []
    for name in CREDENTIAL_NAMES:
        value = os.getenv(name, "").strip()
        if not value or value.startswith("your_"):
            missing.append(name)
        elif not value.isprintable() or any(char.isspace() for char in value):
            invalid.append(name)
        else:
            values[name] = value
    if missing:
        raise Fault(
            "configuration_error",
            "缺少上游网关环境变量：" + "、".join(missing) + "；未发起请求。",
        )
    if invalid:
        raise Fault(
            "configuration_error",
            "上游网关环境变量含空白或控制字符：" + "、".join(invalid) + "；未发起请求。",
        )
    return values["INTEGRATOR_ID"], values["SECRET_ID"], values["SECRET_KEY"]


def _signature(form: Mapping[str, str], secret_key: str) -> str:
    plain = "".join(str(form[key]) for key in sorted(form)) + secret_key
    return hashlib.md5(plain.encode("utf-8")).hexdigest()


def _data_dict(data: Any) -> dict[str, Any]:
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise Fault(
            "upstream_schema_error",
            "上游已返回响应但数据结构非对象（非计费未知），未按空结果处理。",
        )
    return data


def _is_denied(message: Any) -> bool:
    if not isinstance(message, str):
        return False
    return any(
        token in message
        for token in (
            "无查询权限",
            "没有查询权限",
            "无权限",
            "没有权限",
            "权限不足",
            "未授权",
            "无权",
            "未开通",
            "未订阅",
            "订阅已过期",
            "未购买",
            "禁止访问",
        )
    )


def _is_gateway_failure_message(message: Any) -> bool:
    """实测旷湖部分下游报错会返回 code=1 但 msgCN='查询失败: 400 Client Error...'，不得误判为空成功。"""
    if not isinstance(message, str):
        return False
    return any(
        token in message
        for token in (
            "查询失败",
            "请求异常",
            "参数错误",
            "格式错误",
            "Client Error",
            "Server Error",
            "BAD REQUEST",
        )
    )


def _raise_for_status(status: int) -> None:
    if status in (401, 403):
        raise Fault("upstream_denied", "上游网关拒绝访问；请检查产品订阅与凭据权限。")
    if status == 408 or 500 <= status <= 599:
        raise Fault(
            "billing_unknown",
            "上游网关未给出确定结果；是否计费待核，不得自动重发。",
        )
    if status == 429:
        raise Fault("upstream_unavailable", "上游网关限流；本次查询未取得结果。")
    if 300 <= status <= 399:
        raise Fault("upstream_unavailable", "上游网关返回重定向；本服务拒绝跟随。")
    if 400 <= status <= 499:
        raise Fault("upstream_rejected", "上游网关拒绝了本次请求。")
    raise Fault(
        "billing_unknown",
        "上游网关返回了非预期响应；是否计费待核，不得自动重发。",
    )


DEFAULT_PRODUCT_QPS = 5.0


def _resolve_product_qps(default: float = DEFAULT_PRODUCT_QPS) -> float:
    raw = os.environ.get("HANDAAS_PRODUCT_QPS")
    if raw is None or not str(raw).strip():
        return default
    try:
        val = float(str(raw).strip())
    except ValueError:
        return default
    if val != val or val == float("inf") or val == float("-inf"):
        return default
    return val


_RATE_LIMIT_SLEEP = time.sleep


class _ProductRateLimiter:
    """相同 product_id 的单机频率限制器（默认 5 QPS，不同商品互不阻塞）。"""

    def __init__(self, qps=None, sleep_fn=None):
        self._fixed_qps = qps
        self._sleep = sleep_fn or _RATE_LIMIT_SLEEP
        self._lock = threading.Lock()
        self._next_allowed = {}

    def _qps(self) -> float:
        return _resolve_product_qps() if self._fixed_qps is None else self._fixed_qps

    def acquire(self, product_id: str) -> float:
        qps = self._qps()
        if qps <= 0 or not product_id:
            return 0.0
        interval = 1.0 / qps
        with self._lock:
            now = time.monotonic()
            if len(self._next_allowed) > 1024:
                self._next_allowed = {k: v for k, v in self._next_allowed.items() if v > now}
            scheduled = self._next_allowed.get(product_id, now)
            if scheduled < now:
                scheduled = now
            self._next_allowed[product_id] = scheduled + interval
            wait = scheduled - now
        if wait > 0:
            self._sleep(wait)
        return wait

    def reset(self, product_id=None) -> None:
        with self._lock:
            if product_id is None:
                self._next_allowed.clear()
            else:
                self._next_allowed.pop(product_id, None)


_PRODUCT_RATE_LIMITER = _ProductRateLimiter()


def call_api(
    product_id: str, params: dict[str, Any], client: httpx.Client, enabled: bool,
) -> dict[str, Any]:
    """校验参数后用现有网关协议发一次签名 POST，不重试。"""
    clean = _validate_call(product_id, params)
    if not enabled:
        raise Fault("live_disabled", "配置 PROSPECT_LIVE=0 禁用了真实查询；未发起请求。")
    if client.is_closed:
        raise Fault("configuration_error", "上游网关客户端已关闭；未发起请求。")
    integrator_id, secret_id, secret_key = _credentials()
    if integrator_id in (".", "..") or "/" in integrator_id or "\\" in integrator_id:
        raise Fault(
            "configuration_error",
            "INTEGRATOR_ID 不是有效的对接器标识；未发起请求。",
        )
    # 实测 69034296 / 690367b5 等接口要求 list_of_list 参数（如 address）以 JSON 字符串形式传入 params，
    # 直接传 JSON 嵌套数组会返回 code=21008 地址格式错误。
    wire_params = dict(clean)
    for fname, fmeta in _INPUT_FIELDS[product_id].items():
        if fmeta["type"] == "list_of_list" and fname in wire_params:
            wire_params[fname] = json.dumps(wire_params[fname], ensure_ascii=False, separators=(",", ":"))
    try:
        params_json = json.dumps(wire_params, ensure_ascii=False)
    except (TypeError, ValueError):
        raise Fault("internal_error", "上游请求参数无法规范化；未发起请求。") from None

    form = {
        "product_id": product_id,
        "secret_id": secret_id,
        "params": params_json,
    }
    form["signature"] = _signature(form, secret_key)
    url = f"{GATEWAY_BASE_URL}/{quote(integrator_id, safe='')}"

    try:
        _PRODUCT_RATE_LIMITER.acquire(product_id)
        response = client.post(url, data=form)
    except httpx.TimeoutException:
        raise Fault(
            "billing_unknown",
            "上游网关请求超时；是否计费待核，不得自动重发。",
        ) from None
    except _NOT_SENT_ERRORS:
        raise Fault("upstream_unavailable", "上游网关未接通；本次请求未送达。") from None
    except httpx.HTTPError:
        raise Fault(
            "billing_unknown",
            "上游网关请求中断；是否计费待核，不得自动重发。",
        ) from None
    except Exception:
        raise Fault(
            "billing_unknown",
            "上游网关请求异常；是否计费待核，不得自动重发。",
        ) from None

    if response.status_code != 200:
        _raise_for_status(response.status_code)
    try:
        payload = response.json()
    except Exception:
        raise Fault(
            "upstream_schema_error",
            "上游已返回 HTTP 200 响应但无法解析为 JSON（非计费未知），未按空结果处理。",
        ) from None
    if not isinstance(payload, dict):
        raise Fault(
            "upstream_schema_error",
            "上游已返回 HTTP 200 响应但信封非对象（非计费未知），未按空结果处理。",
        )

    code = payload.get("code")
    code_text = None if code is None else str(code).strip()
    message = payload.get("msgCN") or payload.get("message")

    if _is_denied(message):
        raise Fault("upstream_denied", "上游网关拒绝访问；请检查产品订阅与凭据权限。")
    if _is_gateway_failure_message(message):
        raise Fault("upstream_rejected", "上游网关返回查询失败或参数错误，请检查字段与操作符格式。")
    if code_text in _SUCCESS_CODES:
        if "data" not in payload and message != _EMPTY_MESSAGE:
            raise Fault(
                "upstream_schema_error",
                "上游已返回成功信封但缺少 data 字段（非计费未知），未按空结果处理。",
            )
        return _data_dict(payload.get("data"))
    if code_text == _EMPTY_CODE or (code_text is None and message == _EMPTY_MESSAGE):
        return {}
    if code_text is None:
        raise Fault(
            "upstream_schema_error",
            "上游已返回 HTTP 200 响应但缺少可识别的状态码（非计费未知），未按空结果处理。",
        )
    raise Fault("upstream_rejected", "上游网关拒绝了本次查询。")


# 结构化子对象字段投影白名单，防止未登记子对象整块透传。
_REGION = "province city district subdistrict name value"
_AMOUNT = "value unit coinType origin"
_INDUSTRY = "firstIndustry firstIndustryCode secondIndustry secondIndustryCode thirdIndustry thirdIndustryCode fourthIndustry fourthIndustryCode originCode originName"
_STRUCTURED_FIELDS: dict[str, str] = {
    "resultList.regCapital": _AMOUNT,
    "regCapital": _AMOUNT,
    "payAmountCount": "amount value coinType origin",
    "businessTerm": "min max",
    "factoryAddress": _REGION,
    "resultList.officeAddress": _REGION,
    "resultList.address": _REGION,
    "resultList.biddingRegion": _REGION,
    "resultList.industry": _INDUSTRY,
    "resultList.factoryRecommendReason": "headWord tailWord reason",
    "resultList.catchReason": (
        "name formerNames socialCreditCode holderList recruitingName address "
        "operBrandList goodsNameList ecShopProducts patentNameList certNameList prmtKeys"
    ),
    "resultList.biddingAgentInfoList": "name nameId",
    "resultList.biddingPurchasingInfoList": "name nameId",
    "resultList.biddingWinningInfoList": "name nameId",
    "resultList.enterpriseInfo": (
        "name nameId foundTime operStatus entityType enterpriseScale legalRepresentative "
        "address.province address.city address.district regCapital.value regCapital.coinType regCapital.origin "
        "industry.firstIndustry industry.secondIndustry industry.thirdIndustry"
    ),
    "resultList.latestFair": "fairId fairName fairBeginTime fairIndustries fairExhibitsRange",
    "mainDeviceList": "equipName brand equipVersion equipNum",
    "resultList.recruitingDistrict": "name value province city",
    "resultList.workingAddress": "value province city",
    "resultList.workingSalary": "min max coinType",
    "resultList.workingSeniority": "min max",
    "resultList.projectRegion": _REGION,
    "resultList.purchasingBidderList": "name nameId",
    "resultList.winningBidderList": "name nameId",
    "anomalyList": "createAuthority createDate createReason removeAuthority removeDate removeReason",
    "caList": "_id caType caPublishDate caRelatedCaseNumber",
    "caLianList": "_id caType caPublishDate caRelatedCaseNumber",
    "caKaitingList": "_id caType caPublishDate caRelatedCaseNumber",
    "jdList": "_id jdCaseNumber jdPublishDate",
    "enforcementList": "_id efCaseNumber efCaseCreateTime",
    "edList": "_id efDishonestCaseNumber efDishonestCaseCreateTime",
    "limitedList": "_id efCaseNumberDetail efCaseCreateTime",
}

_IDENTITY_FIELDS: dict[str, tuple[str, ...]] = {
    "prospect_query_enterprise_base": ("nameId", "entName"),
    "prospect_query_enterprise_search": ("resultList.entName", "resultList.socialCreditCode"),
}


def _projection_error() -> Fault:
    return Fault(
        "upstream_schema_error",
        "上游已返回响应但业务数据结构不符合契约（非计费未知），未按空结果处理。",
    )


def _projection_paths() -> dict[str, set[str]]:
    fields_by_product: dict[str, set[str]] = {}
    for pid, route in ROUTES.items():
        response = route["response"]
        time_cfg = route["time"]
        fields = set(response["evidence"]) | set(response["split_keys"]) | set(time_cfg["fields"])
        fields.update(_IDENTITY_FIELDS.get(route["tool_name"], ()))
        for field in list(fields):
            children = _STRUCTURED_FIELDS.get(field, "").split()
            for child in children:
                fields.add(f"{field}.{child}")
        fields_by_product[pid] = fields
    return fields_by_product


def _field_tree(paths: set[str]) -> dict[str, Any]:
    tree: dict[str, Any] = {}
    for path in paths:
        node = tree
        for part in path.split("."):
            node = node.setdefault(part, {})
    return tree


def _scalar(value: Any) -> bool:
    return value is None or isinstance(value, (bool, str, int, float))


def _include_shape(
    value: Any,
    tree: dict[str, Any],
    path: str,
    leaves: set[str],
    strict_paths: frozenset[str],
) -> Any:
    if isinstance(value, dict):
        if not tree and path != "$":
            if value:
                raise _projection_error()
            return {}
        projected = {
            key: _include_shape(
                value[key], branch, key if path == "$" else f"{path}.{key}", leaves, strict_paths
            )
            for key, branch in tree.items()
            if key in value
        }
        # Only fail when top-level or a record row itself yields zero whitelisted fields;
        # optional nested sub-objects (e.g. catchReason matching only excluded privacy keys)
        # project cleanly to {} without failing the whole query.
        if value and not projected and path in strict_paths:
            raise _projection_error()
        return projected

    if isinstance(value, list):
        items = []
        for item in value:
            if isinstance(item, dict) and tree and item:
                items.append(_include_shape(item, tree, path, leaves, strict_paths))
            elif _scalar(item) and path in leaves:
                items.append(item)
            else:
                raise _projection_error()
        return items

    if _scalar(value) and (value is None or path in leaves):
        return value
    raise _projection_error()


def _is_count(value: Any) -> bool:
    return (
        type(value) is int and value >= 0
        or type(value) is float and value.is_integer() and value >= 0
        or isinstance(value, str) and value.strip().isascii() and value.strip().isdigit()
    )


def project_data(product_id: str, data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise _projection_error()
    record_paths = ROUTES[product_id]["response"]["record_paths"]
    for path in record_paths:
        if path == "$" or path not in data:
            continue
        rows = data[path]
        if not isinstance(rows, list) or any(not isinstance(row, dict) or not row for row in rows):
            raise _projection_error()
    strict_paths = frozenset({"$", *record_paths})
    projected = _include_shape(data, _TREES[product_id], "$", _FIELDS_BY_PRODUCT[product_id], strict_paths)
    if "total" in projected and not _is_count(projected["total"]):
        raise _projection_error()
    if product_id in _PAGED_PRODUCTS and projected:
        if not any(path in projected for path in ROUTES[product_id]["response"]["record_paths"]):
            if "total" not in projected or int(projected["total"]) != 0:
                raise _projection_error()
    return projected


QUERY_CONTRACT = "v1"
OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"data": {"type": "object", "description": "当前单次查询的上游业务数据（只保留声明字段）。"}},
    "required": ["data"],
    "additionalProperties": False,
}

KEYWORD_TYPES = {
    "name": "企业全称",
    "nameId": "旷湖企业 ID（从已核验记录获取）",
    "regNumber": "注册号",
    "socialCreditCode": "统一社会信用代码",
}

FIELD_DESCRIPTIONS: dict[str, str] = {
    "filter": "高筛条件组 JSON 字符串，使用 must/should/must_not 与 236 个白名单字段及 eq/neq/in/nin/gte/lte/exist/not_exist/correlation_dimension；省名不含“省”字。",
    "maxCount": "异步导出任务最大返回条数，整数 1-100000。",
    "taskId": "由 prospect_query_advanced_filter_create_task 返回的任务 ID。",
    "pageIndex": "页码（从 1 开始），每次只返回指定一页；工具不会自动翻页。",
    "pageSize": "每页记录上限，须为整数。",
    "name": "企业名称关键词。",
    "operStatus": "营业状态枚举：营业、吊销、注销、其他。",
    "address": "地区筛选。二维数组格式如 [[\"广东省\",\"广州市\"]]（高筛轻量版/工厂/渠道），或单选逗号字符串如 \"广东省,广州市\"（潜客搜索/办公地址）。",
    "industries": "国标行业名称，例如 制造业。",
    "enterpriseType": "企业类型：民营、国有、外资、农资、港、澳、台、个体户、其他。",
    "foundTimeGte": "成立时间起始日期，格式 YYYY-MM-DD。",
    "foundTimeLte": "成立时间截至日期，格式 YYYY-MM-DD。",
    "regCapitalRmbGte": "注册资本最小值（人民币元/接口口径数值）。",
    "regCapitalRmbLte": "注册资本最大值。",
    "totalPayAmountGte": "实缴资本最小值。",
    "totalPayAmountLte": "实缴资本最大值。",
    "keywords": "主营产品关键词，多个词用英文逗号分隔。",
    "mainProducts": "下游产品关键词，多个词用英文逗号分隔。",
    "isForeignTrade": "是否外贸企业：是 或 否。",
    "factoryInspectionType": "是否验厂：是 或 否。",
    "foundTimeStart": "成立时间开始日期，格式 YYYY-MM-DD。",
    "foundTimeEnd": "成立时间截至日期，格式 YYYY-MM-DD。",
    "isTopEnterprise": "是否 500 强企业：是 或 否。",
    "isHighTechEnterprise": "是否高新企业：是 或 否。",
    "isGazelleEnterprise": "是否瞪羚企业：是 或 否。",
    "isUnicornEnterprise": "是否独角兽企业：是 或 否。",
    "hasStock": "是否上市企业：是 或 否。",
    "hasDevice": "是否机械设备企业：是 或 否。",
    "hasPack": "是否包装包材企业：是 或 否。",
    "regCapitalMin": "注册资本最小值，单位：万人民币。",
    "regCapitalMax": "注册资本最大值，单位：万人民币。",
    "channelTradeType": "销售模式枚举：全部、外贸、内贸。",
    "biddingType": "招标类型 JSON 数组字符串，例如 [\"招标公告\",\"中标公告\"]。",
    "searchMode": "招投标搜索模式：标题匹配、标的物匹配、全文匹配。",
    "biddingRegion": "招投标地区二维 JSON 数组字符串，例如 [[\"广东省\",\"深圳市\"]] 。",
    "biddingAnncPubStartTime": "招投标公告发布开始时间，格式 YYYY-MM-DD。",
    "biddingAnncPubEndTime": "招投标公告发布结束时间，格式 YYYY-MM-DD。",
    "biddingPurchasingType": "招标单位类型，英文逗号分隔，取值自 政府,学校,医院,公安,部队,企业。",
    "biddingProjectMinAmount": "项目金额最小值，单位：万元。",
    "biddingProjectMaxAmount": "项目金额最大值，单位：万元。",
    "fairRegion": "展商所在省/市，单选英文逗号分隔，例如 广东省,广州市。",
    "fairIndustries": "展会专题，单选，例如 教育/职业培训/商业。",
    "fairCount": "参展记录档位：5场以下、5-10场、10-20场、20-50场、50-100场、100场以上。",
    "fairBeginTimes": "展会开始时间起，格式 YYYY-MM-DD。",
    "fairEndTimes": "展会开始时间止，格式 YYYY-MM-DD。",
    "province": "注册省份。",
    "city": "注册城市。",
    "district": "注册区县。",
}


def _param_schema(field: dict[str, Any], route: dict[str, Any]) -> dict[str, Any]:
    name = field["name"]
    ftype = field["type"]
    if ftype == "integer":
        field_schema: dict[str, Any] = {"type": "integer", "minimum": field.get("min", 1)}
    elif ftype == "number":
        field_schema = {"type": "number", "minimum": field.get("min", 0)}
    elif ftype == "list_of_list":
        field_schema = {
            "type": "array",
            "minItems": 1,
            "maxItems": 100,
            "items": {
                "type": "array",
                "minItems": 1,
                "maxItems": 4,
                "items": {"type": "string", "minLength": 1},
            },
        }
    else:
        field_schema = {"type": "string", "minLength": 1, "pattern": r"\S"}

    if field.get("format") == "date":
        field_schema["pattern"] = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"

    if name == "matchKeyword":
        description = field.get("description") or (
            "单个企业标识（与 keywordType 对应）或单个检索关键词；不传产品 ID 或未声明的多企业列表。"
        )
    elif name == "keywordType":
        if set(field.get("enum", [])) <= set(KEYWORD_TYPES):
            description = "匹配类型：" + "；".join(f"{k}={KEYWORD_TYPES[k]}" for k in field["enum"]) + "。"
        else:
            description = "搜索类型枚举：" + "、".join(str(x) for x in field["enum"]) + "。"
    else:
        description = field.get("description") or FIELD_DESCRIPTIONS.get(name, f"参数 {name}。")

    if field.get("enum") is not None:
        field_schema["enum"] = field["enum"]
    if field.get("max") is not None:
        field_schema["maximum"] = field["max"]
        description += f" 最大 {field['max']}。"
    if field.get("default") is not None:
        field_schema["default"] = field["default"]
        description += f" 省略时上游默认 {field['default']}。"
    elif not field.get("required"):
        description += " 不筛选时省略，不传 null。"

    field_schema["description"] = description
    return field_schema


def _tool(product_id: str, route: dict[str, Any]) -> types.Tool:
    fields = route["inputs"]["fields"]
    description_parts = [
        f"查询{route['name']}。",
        route["inputs"].get("note", ""),
        route.get("time", {}).get("note", ""),
    ]
    records = [f"data.{path}" for path in route["response"]["record_paths"] if path != "$"]
    description_parts.append("记录位于 " + "、".join(records) + "。" if records else "业务字段位于 data 对象。")
    description_parts.append("一次调用只查这个产品一次（可能计费）；不自动分页、重试或保存结果。空成功不代表字段值为零。")
    if any(f["name"] == "pageIndex" for f in fields):
        description_parts.append("有页码时只返回一页；没有明确授权不要继续翻页。")
    return types.Tool(
        name=route["tool_name"],
        title=route["name"],
        description=" ".join(filter(None, description_parts)),
        inputSchema={
            "type": "object",
            "properties": {f["name"]: _param_schema(f, route) for f in fields},
            "required": [f["name"] for f in fields if f.get("required")],
            "additionalProperties": False,
        },
        outputSchema=OUTPUT_SCHEMA,
        annotations=types.ToolAnnotations(readOnlyHint=False, idempotentHint=False, openWorldHint=True),
        _meta={"prospect_query_contract": QUERY_CONTRACT, "prospect_product_id": product_id},
    )


LOG = logging.getLogger("prospect")


def error(code: str, message: str) -> types.CallToolResult:
    return types.CallToolResult(
        isError=True,
        content=[types.TextContent(type="text", text=pack({"code": code, "message": message}))],
    )


class BearerGuard:
    def __init__(self, app, token: bytes):
        self.app = app
        self.header = b"Bearer " + token

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            auth = [value for key, value in scope["headers"] if key == b"authorization"]
            if len(auth) != 1 or not hmac.compare_digest(auth[0], self.header):
                response = JSONResponse(
                    {"error": "unauthorized"},
                    status_code=401,
                    headers={"WWW-Authenticate": "Bearer"},
                )
                return await response(scope, receive, send)
        return await self.app(scope, receive, send)


def _allowlist(name: str) -> list[str]:
    values = [value.strip() for value in os.getenv(name, "").split(",") if value.strip()]
    if any("*" in value for value in values):
        raise Fault("configuration_error", f"{name} 只能配置明确的可信地址。")
    return values


class ProspectMiningMCP(FastMCP):
    """保留原始 JSON 参数与 isError 契约，避免 SDK 隐式转换入参。"""

    def __init__(self, *, enabled: bool = True, transport: httpx.BaseTransport | None = None):
        super().__init__(
            "prospect-mining",
            stateless_http=True,
            json_response=True,
            instructions="潜在客户挖掘无状态数据服务：每个工具只查询一个固定旷湖产品或一页，可能计费。筛选策略、预算、进度、去重和报告由调用方 Skill 管理。",
        )
        self.enabled = enabled
        self.client = httpx.Client(
            transport=transport,
            timeout=REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,
            trust_env=False,
        )

    async def list_tools(self) -> list[types.Tool]:
        return TOOLS.copy()

    async def call_tool(  # type: ignore[override]
        self, name: str, arguments: dict[str, Any],
    ) -> types.CallToolResult:
        if (product_id := PRODUCT_IDS.get(name)) is None:
            return error("unknown_tool", "工具不存在，请重新获取工具清单。")
        try:
            raw = await anyio.to_thread.run_sync(call_api, product_id, arguments, self.client, self.enabled)
            result = {"data": project_data(product_id, raw)}
            text = pack(result)
        except Fault as exc:
            return error(exc.code, exc.message)
        except Exception as exc:
            LOG.error("查询结果未知 tool=%s type=%s", name, type(exc).__name__)
            return error("billing_unknown", "未取得可确认的结果；是否计费待核，不得自动重发。")
        return types.CallToolResult(
            structuredContent=result,
            content=[types.TextContent(type="text", text=text)],
        )

    def streamable_http_app(self) -> Starlette:
        token = os.getenv("PROSPECT_MINING_MCP_TOKEN", "")
        if (
            not token.isascii()
            or not token.isprintable()
            or any(ch.isspace() for ch in token)
            or len(token) < 32
        ):
            raise Fault("configuration_error", "HTTP 模式需要配置至少 32 个非空白可打印 ASCII 字符的专用访问令牌 PROSPECT_MINING_MCP_TOKEN。")
        self.settings.transport_security = TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=["127.0.0.1", "127.0.0.1:*", "localhost", "localhost:*", "[::1]", "[::1]:*"]
            + _allowlist("PROSPECT_ALLOWED_HOSTS"),
            allowed_origins=_allowlist("PROSPECT_ALLOWED_ORIGINS"),
        )
        app = super().streamable_http_app()
        app.add_middleware(BearerGuard, token=token.encode("ascii"))
        return app

    def close(self) -> None:
        self.client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="潜在客户挖掘 MCP 服务", allow_abbrev=False)
    parser.add_argument("transport", nargs="?", default="stdio", choices=["stdio", "streamable-http"])
    parser.add_argument("--query-contract", choices=(QUERY_CONTRACT,), help="要求指定的查询契约版本")
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    for logger_name in ("httpx", "httpcore", "mcp"):
        logging.getLogger(logger_name).setLevel(logging.WARNING)

    live = os.getenv("PROSPECT_LIVE", "1")
    if live not in ("0", "1"):
        raise Fault("configuration_error", "PROSPECT_LIVE 必须为 0 或 1。")

    mcp = ProspectMiningMCP(enabled=live == "1")
    try:
        if args.transport == "stdio":
            mcp.run(transport="stdio")
        else:
            port = os.getenv("PROSPECT_HTTP_PORT", "8000")
            if not port.isascii() or not port.isdigit() or len(port) > 5 or not 1 <= int(port) <= 65535:
                raise Fault("configuration_error", "HTTP 端口无效。")
            uvicorn.run(
                mcp.streamable_http_app(),
                host=os.getenv("PROSPECT_HTTP_HOST", "127.0.0.1"),
                port=int(port),
                access_log=False,
            )
    finally:
        mcp.close()


# ==============================================================================
# 固定数据产品定义：29 个旷湖数据产品（高筛引擎 5 + 产业链/反向召回 11 + 补全核验风险 13）
# ==============================================================================
_MATCH_KEYWORD = {"name": "matchKeyword", "type": "string", "required": True}
_KEYWORD_TYPE = {
    "name": "keywordType",
    "type": "string",
    "required": False,
    "default": "name",
    "enum": ["name", "nameId", "regNumber", "socialCreditCode"],
}
_PAGE_INDEX = {"name": "pageIndex", "type": "integer", "required": False, "default": 1}
_PAGE_SIZE_50 = {"name": "pageSize", "type": "integer", "required": False, "default": 50, "max": 50}
_PAGE_SIZE_10 = {"name": "pageSize", "type": "integer", "required": False, "default": 10, "max": 10}
_PAGE_SIZE_50_DEF10 = {"name": "pageSize", "type": "integer", "required": False, "default": 10, "max": 50}
_YES_NO = ["是", "否"]

_SIMPLE_FILTER_FIELDS = [
    {"name": "name", "type": "string", "required": False},
    {"name": "operStatus", "type": "string", "required": False, "enum": ["营业", "吊销", "注销", "其他"]},
    {"name": "address", "type": "list_of_list", "required": False},
    {"name": "industries", "type": "string", "required": False},
    {"name": "enterpriseType", "type": "string", "required": False, "enum": ["民营", "国有", "外资", "农资", "港、澳、台", "个体户", "其他"]},
    {"name": "foundTimeGte", "type": "string", "required": False, "format": "date"},
    {"name": "foundTimeLte", "type": "string", "required": False, "format": "date"},
    {"name": "regCapitalRmbGte", "type": "number", "required": False, "min": 0},
    {"name": "regCapitalRmbLte", "type": "number", "required": False, "min": 0},
    {"name": "totalPayAmountGte", "type": "number", "required": False, "min": 0},
    {"name": "totalPayAmountLte", "type": "number", "required": False, "min": 0},
]
_SIMPLE_FILTER_ANY = [f["name"] for f in _SIMPLE_FILTER_FIELDS]

ROUTES: dict[str, dict[str, Any]] = {
    # ---------- A. 高级筛选引擎（5 个） ----------
    "690dcb1b9c9dc8d0ff3c40eb": {
        "tool_name": "prospect_query_advanced_filter_preview",
        "name": "高筛条件组查看名单",
        "group": "advanced_filter",
        "inputs": {
            "fields": [
                {"name": "filter", "type": "string", "required": True, "format": "filter_dsl"},
                _PAGE_INDEX,
                _PAGE_SIZE_50,
            ],
            "note": "支持 236 个白名单字段及 must/should/must_not/correlation_dimension 组合；适合先预览命中总数 total 与首页样本。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList._id"],
            "evidence": ["total", "resultList._id", "resultList.name", "resultList.socialCode"],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "当前高筛索引快照；仅返回总数与企业身份标识。"},
    },
    "690460c084846dd1c939abef": {
        "tool_name": "prospect_query_advanced_filter_create_task",
        "name": "高筛条件组创建任务",
        "group": "advanced_filter",
        "inputs": {
            "fields": [
                {"name": "filter", "type": "string", "required": True, "format": "filter_dsl"},
                {"name": "maxCount", "type": "integer", "required": False, "default": 100000, "min": 1, "max": 100000},
            ],
            "note": "仅用于大批量异步导出，提交前应先用高筛预览确认命中量级。",
        },
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": ["taskId"],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "创建异步导出任务并返回 taskId。"},
    },
    "6909ea11766b5bfa5d338247": {
        "tool_name": "prospect_query_advanced_filter_task_result",
        "name": "高筛条件组获取名单",
        "group": "advanced_filter",
        "inputs": {
            "fields": [{"name": "taskId", "type": "string", "required": True}],
            "note": "按 taskId 查询异步导出任务状态与结果下载链接。",
        },
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": ["status", "url"],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "返回任务当前状态与结果链接。"},
    },
    "690342962e32082a0cfd003a": {
        "tool_name": "prospect_query_simple_filter_count",
        "name": "高筛获取总数",
        "group": "advanced_filter",
        "inputs": {
            "fields": list(_SIMPLE_FILTER_FIELDS),
            "require_any": _SIMPLE_FILTER_ANY,
            "note": "11 参数轻量高筛统计命中总数；address 省名带“省”字，如 [[\"广东省\",\"广州市\"]]。",
        },
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": ["total"],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "当前轻量高筛索引快照总数。"},
    },
    "690367b52e32082a0cfd00ba": {
        "tool_name": "prospect_query_simple_filter_list",
        "name": "高筛企业列表",
        "group": "advanced_filter",
        "inputs": {
            "fields": list(_SIMPLE_FILTER_FIELDS) + [_PAGE_INDEX, _PAGE_SIZE_10],
            "require_any": _SIMPLE_FILTER_ANY,
            "note": "11 参数轻量高筛分页列表（单页最多 10 条），address 省名带“省”字。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList._id"],
            "evidence": [
                "total", "resultList._id", "resultList.name", "resultList.socialCreditCode", "resultList.regNumber",
                "resultList.legalRepresentative", "resultList.foundTime", "resultList.homepage", "resultList.logo",
                "resultList.enterpriseScaleAlgValueV2", "resultList.financingSeries", "resultList.isAnomaly",
                "resultList.isHighTechEnterprise", "resultList.isSpecializedAndNew", "resultList.isUnicornEnterprise",
                "resultList.isTopEnterprise", "resultList.regCapital",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "轻量高筛当前快照；不含总数字段时可先配合高筛获取总数使用。"},
    },

    # ---------- B. 产业链下游与多维反向召回（11 个） ----------
    "68c02b268cc760ff46ee93c3": {
        "tool_name": "prospect_query_downstream_products",
        "name": "下游产品",
        "group": "discovery",
        "inputs": {
            "fields": [{"name": "keywords", "type": "string", "required": True}],
            "note": "输入用户自身主营产品关键词（英文逗号分隔），返回产业链下游行业及下游产品推荐列表。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.industry"],
            "evidence": ["total", "resultList.industry", "resultList.products"],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "产业链知识图谱下游映射推荐。"},
    },
    "68c02fb58cc760ff46ee948e": {
        "tool_name": "prospect_query_downstream_enterprises",
        "name": "潜客搜索",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "keywords", "type": "string", "required": True},
                {"name": "mainProducts", "type": "string", "required": False},
                {"name": "isForeignTrade", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "factoryInspectionType", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "foundTimeStart", "type": "string", "required": False, "format": "date"},
                {"name": "foundTimeEnd", "type": "string", "required": False, "format": "date"},
                {"name": "address", "type": "string", "required": False},
                {"name": "isTopEnterprise", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "isHighTechEnterprise", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "isGazelleEnterprise", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "isUnicornEnterprise", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "hasStock", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "hasDevice", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "hasPack", "type": "string", "required": False, "enum": _YES_NO},
                {"name": "regCapitalMin", "type": "integer", "required": False, "min": 0},
                {"name": "regCapitalMax", "type": "integer", "required": False, "min": 0},
                _PAGE_INDEX,
                _PAGE_SIZE_50,
            ],
            "note": "产业链上下游潜客搜索：输入主营产品关键词与可选下游产品、地区、资质条件，返回带推荐理由的候选企业。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.enterpriseId"],
            "evidence": [
                "total", "resultList.enterpriseId", "resultList.name", "resultList.province",
                "resultList.city", "resultList.addressValue", "resultList.foundTime",
                "resultList.isFactoryEnterprise", "resultList.factoryInspectionType",
                "resultList.mainProducts", "resultList.regCapital", "resultList.regCapitalRmb",
                "resultList.factoryRecommendReason",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "产业链推荐结果为当前快照与关联理由，不代表已确认采购意向。"},
    },
    "66ed53bd15858a879f402283": {
        "tool_name": "prospect_query_search_by_product",
        "name": "产品查询企业",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": True, "description": "产品名称匹配关键词。"},
                _PAGE_INDEX,
                _PAGE_SIZE_50_DEF10,
            ],
            "note": "反向查找产品列表命中关键词的企业。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.address",
                "resultList.annualTurnover", "resultList.enterpriseType", "resultList.foundTime",
                "resultList.homepage", "resultList.legalRepresentative", "resultList.legalRepresentativeId",
                "resultList.logo", "resultList.operStatus", "resultList.regCapitalCoinType",
                "resultList.regCapitalValue", "resultList.catchReason",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "当前产品索引反查快照。"},
    },
    "66e2d2ca428a1f4cd69c1094": {
        "tool_name": "prospect_query_search_by_job",
        "name": "岗位查询企业",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": True, "description": "招聘岗位名称匹配关键词。"},
                _PAGE_INDEX,
                _PAGE_SIZE_50_DEF10,
            ],
            "note": "反向查找招聘岗位命中关键词的企业。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.address",
                "resultList.annualTurnover", "resultList.enterpriseType", "resultList.foundTime",
                "resultList.homepage", "resultList.legalRepresentative", "resultList.legalRepresentativeId",
                "resultList.logo", "resultList.operStatus", "resultList.regCapitalCoinType",
                "resultList.regCapitalValue", "resultList.catchReason",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "当前岗位索引反查快照。"},
    },
    "66e2d2c9428a1f4cd69c0ffc": {
        "tool_name": "prospect_query_search_by_patent",
        "name": "专利查询企业",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": True, "description": "专利名称匹配关键词。"},
                _PAGE_INDEX,
                _PAGE_SIZE_50_DEF10,
            ],
            "note": "反向查找专利名称命中关键词的企业。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.address",
                "resultList.enterpriseType", "resultList.foundTime", "resultList.homepage",
                "resultList.legalRepresentative", "resultList.legalRepresentativeId",
                "resultList.logo", "resultList.operStatus", "resultList.regCapitalCoinType",
                "resultList.regCapitalValue", "resultList.catchReason",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "当前专利索引反查快照。"},
    },
    "66e39e20c3b955743bf67ec3": {
        "tool_name": "prospect_query_search_by_certificate",
        "name": "证书查询企业",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": True, "description": "资质证书名称匹配关键词。"},
                _PAGE_INDEX,
                _PAGE_SIZE_50_DEF10,
            ],
            "note": "反向查找资质证书名称命中关键词的企业。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.address",
                "resultList.annualTurnover", "resultList.enterpriseType", "resultList.foundTime",
                "resultList.homepage", "resultList.legalRepresentative", "resultList.legalRepresentativeId",
                "resultList.logo", "resultList.operStatus", "resultList.regCapitalCoinType",
                "resultList.regCapitalValue", "resultList.catchReason",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "当前资质证书索引反查快照。"},
    },
    "66aa4eac4bb1f40b86c46efe": {
        "tool_name": "prospect_query_search_factories",
        "name": "工厂搜索",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": False, "description": "工厂名称/主营产品/产品名称，多词用顿号分隔。"},
                {"name": "keywordType", "type": "string", "required": False, "default": "综合搜索", "enum": ["综合搜索", "主营产品", "产品名称"]},
                {"name": "address", "type": "list_of_list", "required": False},
                _PAGE_INDEX,
                _PAGE_SIZE_10,
            ],
            "require_any": ["matchKeyword", "address"],
            "note": "按产品或地区检索生产制造工厂（每页最多 10 条）。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.foundTime",
                "resultList.mainProducts", "resultList.regCapital",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "当前工厂索引快照。"},
    },
    "66b71b498dd25dbfbe8b0acd": {
        "tool_name": "prospect_query_search_channels",
        "name": "渠道搜索",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": True, "description": "渠道企业/产品关键词，多词用顿号隔开。"},
                {"name": "keywordType", "type": "string", "required": False, "default": "综合搜索", "enum": ["综合搜索", "主营产品"]},
                {"name": "address", "type": "list_of_list", "required": False},
                {"name": "channelTradeType", "type": "string", "required": False, "enum": ["全部", "外贸", "内贸"]},
                _PAGE_INDEX,
                _PAGE_SIZE_50,
            ],
            "note": "按产品、地区与贸易模式（内贸/外贸）检索渠道商、经销代理企业。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.foundTime",
                "resultList.mainProducts", "resultList.regCapital", "resultList.tagNames",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "当前渠道企业索引快照。"},
    },
    "66bf124bf134a4c21b4fc34c": {
        "tool_name": "prospect_query_search_bidding",
        "name": "招投标搜索",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": False, "description": "招投标项目/标的物关键词。"},
                {"name": "biddingType", "type": "string", "required": False, "format": "bidding_type_json"},
                {"name": "searchMode", "type": "string", "required": False, "enum": ["标题匹配", "标的物匹配", "全文匹配"]},
                {"name": "biddingRegion", "type": "string", "required": False, "format": "region_json_lol"},
                {"name": "biddingAnncPubStartTime", "type": "string", "required": False, "format": "date"},
                {"name": "biddingAnncPubEndTime", "type": "string", "required": False, "format": "date"},
                {"name": "biddingPurchasingType", "type": "string", "required": False, "format": "purchasing_type_csv"},
                {"name": "biddingProjectMinAmount", "type": "number", "required": False, "min": 0},
                {"name": "biddingProjectMaxAmount", "type": "number", "required": False, "min": 0},
                _PAGE_INDEX,
                _PAGE_SIZE_50,
            ],
            "require_any": [
                "matchKeyword", "biddingType", "biddingRegion",
                "biddingAnncPubStartTime", "biddingAnncPubEndTime", "biddingPurchasingType",
            ],
            "note": "从公开招投标公告反查采购方与中标方。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.biddingId"],
            "evidence": [
                "total", "resultList.biddingId", "resultList.biddingAnncTitle", "resultList.biddingContent",
                "resultList.biddingInfoType", "resultList.biddingProjectID", "resultList.biddingEndTime",
                "resultList.biddingProjectType", "resultList.biddingPublishTime", "resultList.biddingRegion",
                "resultList.hasFile", "resultList.biddingAgentInfoList", "resultList.biddingPurchasingInfoList",
                "resultList.biddingWinningInfoList",
            ],
        },
        "time": {
            "basis": "event",
            "fields": ["resultList.biddingPublishTime", "resultList.biddingEndTime"],
            "note": "以公开招投标公告发布时间为准；属于历史或公开招标事实。",
        },
    },
    "66d5b7e0537c3f61d646c473": {
        "tool_name": "prospect_query_search_exhibitors",
        "name": "展商搜索",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": False, "description": "参展企业名称关键词。"},
                {"name": "fairRegion", "type": "string", "required": False},
                {"name": "fairIndustries", "type": "string", "required": False},
                {"name": "fairCount", "type": "string", "required": False, "enum": ["5场以下", "5-10场", "10-20场", "20-50场", "50-100场", "100场以上"]},
                {"name": "fairBeginTimes", "type": "string", "required": False, "format": "date"},
                {"name": "fairEndTimes", "type": "string", "required": False, "format": "date"},
                _PAGE_INDEX,
                _PAGE_SIZE_50,
            ],
            "require_any": ["matchKeyword", "fairRegion", "fairIndustries", "fairCount", "fairBeginTimes", "fairEndTimes"],
            "note": "按行业展会专题、地区与参展活跃度检索活跃展商。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId", "resultList.fairId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.foundTime",
                "resultList.operStatus", "resultList.entityType", "resultList.fairCount",
                "resultList.enterpriseScale", "resultList.legalRepresentative", "resultList.fairId",
                "resultList.fairName", "resultList.fairBeginTime", "resultList.latestFairBeginTime",
                "resultList.fairIndustries", "resultList.fairExhibitsRange", "resultList.address",
                "resultList.industry", "resultList.regCapital", "resultList.enterpriseInfo",
                "resultList.latestFair",
            ],
        },
        "time": {
            "basis": "event",
            "fields": ["resultList.fairBeginTime", "resultList.latestFairBeginTime"],
            "note": "参展记录按展会举办时间归集。",
        },
    },
    "6858cfe89ae50a5069dfe1f4": {
        "tool_name": "prospect_query_high_potential_cohort",
        "name": "高潜企业客群",
        "group": "discovery",
        "inputs": {
            "fields": [
                {"name": "province", "type": "string", "required": False},
                {"name": "city", "type": "string", "required": False},
                {"name": "district", "type": "string", "required": False},
                _PAGE_INDEX,
                _PAGE_SIZE_10,
            ],
            "require_any": ["province", "city", "district"],
            "note": "按省市区获取具备高企/创新型中小企业/专精特新培育潜力的区域高潜企业客群（每页最多 10 条）。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.socialCreditCode",
                "resultList.regNumber", "resultList.isPotentialHighTechEnterprise",
                "resultList.isPotentialInnovativeSME", "resultList.isPotentialSpecializedAndNewSME",
                "resultList.isPotentialSpecializedAndNewGiant",
            ],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "当前区域培育高潜企业快照。"},
    },

    # ---------- C. 候选补全、核验与风险排查（13 个） ----------
    "66dbccbec7a7e3460f5e613f": {
        "tool_name": "prospect_query_enterprise_base",
        "name": "工商照面",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": [
                "name", "socialCreditCode", "regNumber", "orgCode", "formerNames", "legalRepresentative",
                "address", "addressValue.province", "addressValue.city", "addressValue.district",
                "industry.firstIndustry", "industry.firstIndustryCode", "industry.secondIndustry",
                "industry.secondIndustryCode", "industry.thirdIndustry", "industry.thirdIndustryCode",
                "industry.fourthIndustry", "industry.fourthIndustryCode", "industry.originCode",
                "industry.originName", "foundTime", "enterpriseType", "operStatus",
                "regCapital", "payAmountCount", "calEnterpriseScale", "business", "businessTerm",
                "licensingDate", "registrationAuthority", "deactivateDate", "deactivateReason",
                "revokeDate", "revokeReason",
            ],
        },
        "time": {
            "basis": "snapshot",
            "fields": ["foundTime", "licensingDate", "deactivateDate", "revokeDate"],
            "note": "工商登记当前快照；不还原历史时点状态。",
        },
    },
    "669e531ce1fd7bff82321d8d": {
        "tool_name": "prospect_query_enterprise_tags",
        "name": "企业标签",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": [
                "businessTags", "enterpriseClassification", "enterpriseScaleAlgValue", "hasStock",
                "isHighTechEnterprise", "isSpecializedAndNew", "isSpecializedAndNewGiant",
                "isUnicornEnterprise", "isGazelleEnterprise", "isTopEnterprise", "isAnomaly",
                "operStatus", "financingSeries",
            ],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "企业标签为当前快照。"},
    },
    "67f395f086f49583db6a7939": {
        "tool_name": "prospect_query_enterprise_metrics",
        "name": "企业指标",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": [
                "enterpriseSize", "isMicroEnterprise", "isAboveScaleIndustry",
                "isAboveScaleWholesaleRetail", "isAboveScaleAccommodationCatering", "isAboveScaleService",
            ],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "企业四档规模与规上/限上标识当前快照。"},
    },
    "675cea1f0e009a9ea37edaa1": {
        "tool_name": "prospect_query_enterprise_search",
        "name": "关键词查询企业",
        "group": "enrichment",
        "inputs": {
            "fields": [
                {"name": "matchKeyword", "type": "string", "required": True, "description": "待核验企业名称、曾用名或业务关键词。"},
                _PAGE_INDEX,
                _PAGE_SIZE_50_DEF10,
            ],
            "note": "仅传 matchKeyword 与可选 pageIndex/pageSize，不传 keywordType；用于排除名单主体核验或模糊查找。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.nameId"],
            "evidence": [
                "total", "resultList.nameId", "resultList.name", "resultList.address",
                "resultList.annualTurnover", "resultList.enterpriseType", "resultList.foundTime",
                "resultList.homepage", "resultList.legalRepresentative", "resultList.legalRepresentativeId",
                "resultList.logo", "resultList.operStatus", "resultList.regCapitalCoinType",
                "resultList.regCapitalValue", "resultList.catchReason",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["resultList.foundTime"], "note": "当前候选企业检索快照。"},
    },
    "66aa4eac4bb1f40b86c46ebd": {
        "tool_name": "prospect_query_factory_info",
        "name": "工厂信息",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": [
                "description", "foundTime", "factoryScale", "factoryAreaValue", "factoryTypeList",
                "factoryControlOemMode", "factoryInspectionType", "factoryAddress", "assemblyLine",
                "boarderStaffNumber", "inspectionStaffNumber", "inspectionGroup", "isReceiveForeignOrder",
                "isSupportProofing", "mainDeviceCount", "mainDeviceList", "companyTechnicList",
                "enterpriseCertification", "managementSystemCertification", "clients", "agentBrandInfo",
                "materialSupplyTime", "monthlyProductionAmountValue", "accountPeriodRisk",
                "annualTurnoverAlgValueV2", "enterpriseScaleAlgValueV2", "regCapital",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["foundTime"], "note": "工厂产能、产线、设备与认证当前快照。"},
    },
    "66b71b498dd25dbfbe8b0a90": {
        "tool_name": "prospect_query_enterprise_channels",
        "name": "企业渠道信息",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": [
                "description", "foundTime", "businessScopeList", "channelTypeList", "tradeModelList",
                "domesticMainMarketList", "domesticTradeSourceList", "foreignMainMarketList",
                "foreignMainMarketValueList", "productList", "productBrandList", "shopNum",
            ],
        },
        "time": {"basis": "snapshot", "fields": ["foundTime"], "note": "用于甄别候选主体是渠道经销/代理还是终端工厂。"},
    },
    "66b338e274bf098447db7f09": {
        "tool_name": "prospect_query_recruitment_details",
        "name": "招聘明细",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE, _PAGE_INDEX, _PAGE_SIZE_50]},
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.recruitingName", "resultList.recruitingPublishedTime"],
            "evidence": [
                "total", "resultList.recruitingName", "resultList.recruitingDesc",
                "resultList.recruitingEducation", "resultList.recruitingPublishedTime",
                "resultList.recruitingSource", "resultList.recruitingCity",
                "resultList.recruitingDistrict", "resultList.workingAddress",
                "resultList.workingSalary", "resultList.workingSeniority",
            ],
        },
        "time": {"basis": "event", "fields": ["resultList.recruitingPublishedTime"], "note": "公开招聘岗位明细及发布时间。"},
    },
    "66bf124bf134a4c21b4fc2fa": {
        "tool_name": "prospect_query_enterprise_bids",
        "name": "企业招投标信息",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE, _PAGE_INDEX, _PAGE_SIZE_50]},
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.biddingId"],
            "evidence": [
                "total", "resultList.biddingId", "resultList.title", "resultList.infoType",
                "resultList.role", "resultList.publishDate", "resultList.projectAmount",
                "resultList.projectRegion", "resultList.subjectMatterList",
                "resultList.purchasingBidderList", "resultList.winningBidderList",
            ],
        },
        "time": {"basis": "event", "fields": ["resultList.publishDate"], "note": "企业历史公开招投标记录与角色（招标方/中标方）。"},
    },
    "66a0f258ce3408eb23b56706": {
        "tool_name": "prospect_query_enterprise_domains",
        "name": "域名信息",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE, _PAGE_INDEX, _PAGE_SIZE_50]},
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.domainName"],
            "evidence": [
                "total", "resultList.domainName", "resultList.domainUrl",
                "resultList.filingAuditTime", "resultList.isHomePage", "resultList.websiteRecord",
            ],
        },
        "time": {"basis": "event", "fields": ["resultList.filingAuditTime"], "note": "备案域名与审核时间。"},
    },
    "66bf124bf134a4c21b4fc2cb": {
        "tool_name": "prospect_query_enterprise_website",
        "name": "企业官网信息",
        "group": "enrichment",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": [
                "domainServiceOnLineList", "domain400Phone", "domainAppDownload", "domainApplyTrial",
                "domainCustomerCase", "domainEnglishVersion", "domainHttps", "domainJoinUs",
                "domainLogin", "domainMerchant", "domainSolution", "domainStatsModule",
            ],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "官网功能模块与服务特征快照。"},
    },
    "66a248f381d41651f2689d95": {
        "tool_name": "prospect_query_enterprise_operating_anomalies",
        "name": "经营异常",
        "group": "risk",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["anomalyList"],
            "split_keys": ["anomalyList.createDate"],
            "evidence": ["anomalyCount", "anomalyList"],
        },
        "time": {"basis": "event", "fields": ["anomalyList.createDate", "anomalyList.removeDate"], "note": "经营异常列入与移出记录。"},
    },
    "66bb1aa834d3cd3e43928163": {
        "tool_name": "prospect_query_enterprise_litigation",
        "name": "法律诉讼风险概况",
        "group": "risk",
        "inputs": {"fields": [_MATCH_KEYWORD, _KEYWORD_TYPE]},
        "response": {
            "record_paths": ["$"],
            "split_keys": [],
            "evidence": [
                "caTotal", "caList", "caLianTotal", "caLianList", "caKaitingTotal", "caKaitingList",
                "jdTotal", "jdList", "enforcementTotal", "enforcementList", "edTotal", "edList",
                "limitedTotal", "limitedList",
            ],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "涉诉、被执行、失信与限高概况，用于潜客风险排查。"},
    },
    "6786528b1677add9f934358f": {
        "tool_name": "prospect_query_office_details",
        "name": "办公地址明细",
        "group": "enrich",
        "inputs": {
            "fields": [
                _MATCH_KEYWORD,
                _KEYWORD_TYPE,
                {"name": "address", "type": "string", "required": False},
                _PAGE_INDEX,
                _PAGE_SIZE_10,
            ],
            "note": "查询企业实际办公地址与所在园区（每页最多 10 条），辅助属地拜访与多照识别。",
        },
        "response": {
            "record_paths": ["resultList"],
            "split_keys": ["resultList.estateId"],
            "evidence": [
                "total", "resultList.officeAddress", "resultList.officeSourceType",
                "resultList.officeSettleType", "resultList.estateName", "resultList.estateId",
            ],
        },
        "time": {"basis": "snapshot", "fields": [], "note": "当前办公地址明细快照。"},
    },
}

_INPUT_FIELDS: dict[str, dict[str, dict[str, Any]]] = {
    pid: {field["name"]: field for field in route["inputs"]["fields"]}
    for pid, route in ROUTES.items()
}
_PAGED_PRODUCTS = frozenset(
    pid for pid, fields in _INPUT_FIELDS.items() if "pageIndex" in fields
)
_FIELDS_BY_PRODUCT = _projection_paths()
_TREES = {pid: _field_tree(paths) for pid, paths in _FIELDS_BY_PRODUCT.items()}
PRODUCT_IDS = {route["tool_name"]: pid for pid, route in ROUTES.items()}
TOOLS = [_tool(pid, route) for pid, route in ROUTES.items()]

if __name__ == "__main__":
    main()
