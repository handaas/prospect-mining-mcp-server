"""Unit tests for prospect-mining-mcp-server (100% offline, MockTransport)."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

import httpx
from starlette.testclient import TestClient

SERVER_DIR = Path(__file__).resolve().parents[1] / "server"
sys.path.insert(0, str(SERVER_DIR))

import mcp_server  # noqa: E402

VALID_ENV = {
    "INTEGRATOR_ID": "test_integrator_01",
    "SECRET_ID": "test_secret_id_01",
    "SECRET_KEY": "test_secret_key_01",
}


def _mock_response(data: dict, *, code: str = "1", msg: str = "成功") -> httpx.Response:
    return httpx.Response(200, json={"code": code, "msgCN": msg, "data": data})


class ProspectMCPServerTest(unittest.TestCase):
    def test_29_tools_registered_with_contract_meta(self) -> None:
        self.assertEqual(len(mcp_server.ROUTES), 29)
        self.assertEqual(len(mcp_server.TOOLS), 29)
        self.assertEqual(len(mcp_server.ADVANCED_FILTER_ALLOW_FIELDS), 236)
        self.assertNotIn("66a0c04f3049600c5e865304", mcp_server.ROUTES)
        tool_names = [t.name for t in mcp_server.TOOLS]
        self.assertEqual(len(tool_names), len(set(tool_names)))
        self.assertNotIn("prospect_query_enterprise_contacts", tool_names)
        for tool in mcp_server.TOOLS:
            meta = tool.meta or {}
            self.assertEqual(meta.get("prospect_query_contract"), "v1")
            self.assertIn(meta.get("prospect_product_id"), mcp_server.ROUTES)
            self.assertTrue(tool.name.startswith("prospect_query_"))

    def test_filter_dsl_accepts_complex_nested_and_correlation_dimension(self) -> None:
        valid_filter = json.dumps({
            "must": [
                {"operStatus_v2": [{"eq": [["营业"]]}]},
                {"address": [{"eq": [["广东", "广州市"], ["浙江", "杭州市"]]}]},
                {"regCapitalRmb": [{"gte": 5000000}]},
                {"hasMobile": [{"exist": "1"}]},
                {
                    "should": [
                        {
                            "licenseContent": [{"in": ["体外诊断试剂", "生物试剂"]}],
                            "correlation_dimension": [
                                {"licenseName": [{"in": ["器械生产", "器械注册"]}]}
                            ],
                        },
                        {
                            "recruitingName": [{"in": ["自动化工程师"]}],
                            "correlation_dimension": [
                                {"recruitingPublishedTime": [{"gte": "2025-01-01"}]}
                            ],
                        },
                    ]
                },
            ]
        }, ensure_ascii=False)
        cleaned = mcp_server._validate_call(
            "690dcb1b9c9dc8d0ff3c40eb",
            {"filter": valid_filter, "pageIndex": 1, "pageSize": 20},
        )
        self.assertEqual(cleaned["pageSize"], 20)

    def test_filter_dsl_rejects_unknown_field_bad_op_and_empty_filter(self) -> None:
        bad_filters = [
            "{}",
            '{"must":[]}',
            '{"must":[{"hasAnomalyList":[{"not_exist":"0"}]}]}',  # not in 236 allow_fields
            '{"must":[{"name":[{"regex":"foo"}]}]}',  # unsupported op
            '{"must":[{"name":[{"in":[]}]}]}',  # empty list
            '{"correlation_dimension":[{"licenseName":[{"in":["药品"]}]}]}',  # orphan correlation
            '{"must":[{"operStatus_v2":[{"eq":[["营业"]]}]}],"must_not":[{"name":[{"in":["贸易"]}]}]}',  # silent no-op must_not
            "not-json",
        ]
        for bad in bad_filters:
            with self.assertRaises(mcp_server.Fault) as ctx:
                mcp_server._validate_call("690dcb1b9c9dc8d0ff3c40eb", {"filter": bad})
            self.assertEqual(ctx.exception.code, "invalid_argument", msg=bad)

        # Verify 2-key range dict {"gte": ..., "lte": ...} is accepted
        ok_range = mcp_server._validate_call(
            "690dcb1b9c9dc8d0ff3c40eb",
            {"filter": '{"must":[{"enterpriseScaleAlgV2":[{"gte":"100","lte":"500"}]}]}'},
        )
        self.assertIn("filter", ok_range)

    def test_code_1_with_failure_message_is_rejected_and_list_of_list_serialized(self) -> None:
        captured_params: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            from urllib.parse import parse_qs

            parsed = parse_qs(request.content.decode("utf-8"))
            pid = parsed["product_id"][0]
            captured_params.append(json.loads(parsed["params"][0]))
            if pid == "690dcb1b9c9dc8d0ff3c40eb":
                return httpx.Response(200, json={"code": "1", "msgCN": "查询失败: 400 Client Error: BAD REQUEST", "data": None})
            return _mock_response({"total": "500"})

        srv = mcp_server.ProspectMiningMCP(enabled=True, transport=httpx.MockTransport(handler))
        try:
            with mock.patch.dict(os.environ, VALID_ENV, clear=True):
                res_err = asyncio.run(
                    srv.call_tool(
                        "prospect_query_advanced_filter_preview",
                        {"filter": '{"must":[{"operStatus_v2":[{"eq":[["营业"]]}]}]}'},
                    )
                )
                self.assertTrue(res_err.isError)
                self.assertEqual(json.loads(res_err.content[0].text)["code"], "upstream_rejected")

                res_ok = asyncio.run(
                    srv.call_tool(
                        "prospect_query_simple_filter_count",
                        {"address": [["广东省", "深圳市"]], "industries": "制造业"},
                    )
                )
                self.assertFalse(res_ok.isError)
                # Confirm wire format serialized address list_of_list as JSON string
                self.assertIsInstance(captured_params[-1]["address"], str)
                self.assertEqual(json.loads(captured_params[-1]["address"]), [["广东省", "深圳市"]])
        finally:
            srv.close()

    def test_simple_filter_and_reverse_search_require_non_empty_condition(self) -> None:
        for pid in (
            "690342962e32082a0cfd003a",
            "690367b52e32082a0cfd00ba",
            "66aa4eac4bb1f40b86c46efe",
            "66bf124bf134a4c21b4fc34c",
            "66d5b7e0537c3f61d646c473",
            "6858cfe89ae50a5069dfe1f4",
        ):
            with self.assertRaises(mcp_server.Fault) as ctx:
                mcp_server._validate_call(pid, {})
            self.assertEqual(ctx.exception.code, "invalid_argument", msg=pid)

    def test_bidding_validation_and_contacts_route_removed(self) -> None:
        self.assertNotIn("66a0c04f3049600c5e865304", mcp_server.ROUTES)
        ok_bid = mcp_server._validate_call(
            "66bf124bf134a4c21b4fc34c",
            {
                "matchKeyword": "工业机器人",
                "biddingType": '["招标公告","中标公告"]',
                "biddingRegion": '[["广东省","深圳市"]]',
                "biddingPurchasingType": "企业,政府",
                "biddingAnncPubStartTime": "2025-01-01",
                "biddingProjectMinAmount": 50.5,
            },
        )
        self.assertEqual(ok_bid["biddingProjectMinAmount"], 50.5)
        with self.assertRaises(mcp_server.Fault):
            mcp_server._validate_call(
                "66bf124bf134a4c21b4fc34c",
                {"biddingAnncPubStartTime": "2025-02-30"},
            )

    def test_live_disabled_and_placeholder_creds_never_hit_network(self) -> None:
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return _mock_response({"total": 1, "resultList": [{"_id": "e1", "name": "甲公司", "socialCode": "9144"}]})

        transport = httpx.MockTransport(handler)
        server_disabled = mcp_server.ProspectMiningMCP(enabled=False, transport=transport)
        try:
            with mock.patch.dict(os.environ, VALID_ENV, clear=True):
                res = asyncio.run(
                    server_disabled.call_tool(
                        "prospect_query_advanced_filter_preview",
                        {"filter": '{"must":[{"operStatus_v2":[{"eq":[["营业"]]}]}]}'},
                    )
                )
            self.assertTrue(res.isError)
            self.assertEqual(json.loads(res.content[0].text)["code"], "live_disabled")
            self.assertEqual(calls, 0)
        finally:
            server_disabled.close()

        server_enabled = mcp_server.ProspectMiningMCP(enabled=True, transport=transport)
        try:
            with mock.patch.dict(
                os.environ,
                {"INTEGRATOR_ID": "your_integrator_id", "SECRET_ID": "s", "SECRET_KEY": "k"},
                clear=True,
            ):
                res = asyncio.run(
                    server_enabled.call_tool(
                        "prospect_query_simple_filter_count",
                        {"industries": "制造业"},
                    )
                )
            self.assertTrue(res.isError)
            self.assertEqual(json.loads(res.content[0].text)["code"], "configuration_error")
            self.assertEqual(calls, 0)
        finally:
            server_enabled.close()

    def test_timeout_returns_billing_unknown_without_retry(self) -> None:
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            raise httpx.ReadTimeout("timeout")

        srv = mcp_server.ProspectMiningMCP(enabled=True, transport=httpx.MockTransport(handler))
        try:
            with mock.patch.dict(os.environ, VALID_ENV, clear=True):
                res = asyncio.run(
                    srv.call_tool("prospect_query_enterprise_base", {"matchKeyword": "测试科技有限公司"})
                )
            self.assertTrue(res.isError)
            self.assertEqual(json.loads(res.content[0].text)["code"], "billing_unknown")
            self.assertEqual(calls, 1)
        finally:
            srv.close()

    def test_received_schema_errors_distinct_from_billing_unknown_and_excluded_catchreason_ok(self) -> None:
        replies = [
            httpx.Response(200, json={"code": "10000", "data": []}),
            httpx.Response(200, json={"code": "10000", "data": {"wrongList": []}}),
            httpx.Response(200, json={"code": "10000", "data": {"total": 1, "resultList": [
                {"nameId": "e-zhz", "name": "示例企业", "catchReason": {"emailList": ["zhz@example.invalid"]}},
            ]}}),
        ]
        idx = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal idx
            resp = replies[idx]
            idx += 1
            return resp

        srv = mcp_server.ProspectMiningMCP(enabled=True, transport=httpx.MockTransport(handler))
        try:
            with mock.patch.dict(os.environ, VALID_ENV, clear=True):
                r1 = asyncio.run(srv.call_tool("prospect_query_enterprise_search", {"matchKeyword": "zhz"}))
                self.assertTrue(r1.isError)
                self.assertEqual(json.loads(r1.content[0].text)["code"], "upstream_schema_error")

                r2 = asyncio.run(srv.call_tool("prospect_query_enterprise_search", {"matchKeyword": "zhz"}))
                self.assertTrue(r2.isError)
                self.assertEqual(json.loads(r2.content[0].text)["code"], "upstream_schema_error")

                r3 = asyncio.run(srv.call_tool("prospect_query_enterprise_search", {"matchKeyword": "zhz"}))
                self.assertFalse(r3.isError, r3.content)
                self.assertEqual(r3.structuredContent["data"]["resultList"][0]["catchReason"], {})
        finally:
            srv.close()

    def test_upstream_denied_beats_empty_and_projects_valid_payloads(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            body = request.content.decode("utf-8")
            if "690dcb1b9c9dc8d0ff3c40eb" in body:
                return _mock_response({
                    "total": 2,
                    "resultList": [
                        {"_id": "id_1", "name": "华南精密制造有限公司", "socialCode": "91440101MA001", "extraSecret": "drop"}
                    ],
                })
            if "66dbccbec7a7e3460f5e613f" in body:
                return httpx.Response(200, json={"code": "10001", "msgCN": "当前对接器无查询权限"})
            return _mock_response({})

        srv = mcp_server.ProspectMiningMCP(enabled=True, transport=httpx.MockTransport(handler))
        try:
            with mock.patch.dict(os.environ, VALID_ENV, clear=True):
                ok_res = asyncio.run(
                    srv.call_tool(
                        "prospect_query_advanced_filter_preview",
                        {"filter": '{"must":[{"operStatus_v2":[{"eq":[["营业"]]}]}]}'},
                    )
                )
                self.assertFalse(ok_res.isError)
                row = ok_res.structuredContent["data"]["resultList"][0]
                self.assertEqual(row["name"], "华南精密制造有限公司")
                self.assertNotIn("extraSecret", row)

                denied_res = asyncio.run(
                    srv.call_tool("prospect_query_enterprise_base", {"matchKeyword": "测试公司"})
                )
                self.assertTrue(denied_res.isError)
                self.assertEqual(json.loads(denied_res.content[0].text)["code"], "upstream_denied")
        finally:
            srv.close()

    def test_http_bearer_and_host_guard(self) -> None:
        srv = mcp_server.ProspectMiningMCP(enabled=False)
        try:
            with mock.patch.dict(os.environ, {"PROSPECT_MINING_MCP_TOKEN": "short"}, clear=True):
                with self.assertRaises(mcp_server.Fault) as ctx:
                    srv.streamable_http_app()
                self.assertEqual(ctx.exception.code, "configuration_error")

            good_token = "P" * 40
            with mock.patch.dict(os.environ, {"PROSPECT_MINING_MCP_TOKEN": good_token}, clear=True):
                app = srv.streamable_http_app()
            with TestClient(app) as client:
                r401 = client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
                self.assertEqual(r401.status_code, 401)
                r401_wrong = client.post(
                    "/mcp",
                    headers={"Authorization": "Bearer " + "Q" * 40},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                )
                self.assertEqual(r401_wrong.status_code, 401)
                r421 = client.post(
                    "/mcp",
                    headers={"Authorization": f"Bearer {good_token}", "Host": "evil.example"},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                )
                self.assertEqual(r421.status_code, 421)
        finally:
            srv.close()

    def test_all_29_tools_validate_and_project_realistic_payloads(self) -> None:
        sample_filter = '{"must":[{"operStatus_v2":[{"eq":[["营业"]]}]}]}'
        sample_calls: dict[str, tuple[dict, dict]] = {
            "prospect_query_advanced_filter_preview": (
                {"filter": sample_filter, "pageIndex": 1, "pageSize": 10},
                {"total": 5, "resultList": [{"_id": "id1", "name": "甲制造有限公司", "socialCode": "914401"}]},
            ),
            "prospect_query_advanced_filter_create_task": (
                {"filter": sample_filter, "maxCount": 500},
                {"taskId": "task_001"},
            ),
            "prospect_query_advanced_filter_task_result": (
                {"taskId": "task_001"},
                {"status": "done", "url": "https://example.com/export.csv"},
            ),
            "prospect_query_simple_filter_count": (
                {"address": [["广东省", "广州市"]], "industries": "制造业"},
                {"total": "120"},
            ),
            "prospect_query_simple_filter_list": (
                {"address": [["广东省", "广州市"]], "pageIndex": 1, "pageSize": 10},
                {"resultList": [{"_id": "id1", "name": "甲制造有限公司", "regCapital": {"value": 1000, "coinType": "人民币"}}]},
            ),
            "prospect_query_downstream_products": (
                {"keywords": "工业视觉检测"},
                {"total": 1, "resultList": [{"industry": "新能源电池", "products": ["动力电池模组"]}]},
            ),
            "prospect_query_downstream_enterprises": (
                {"keywords": "工业视觉检测", "address": "广东省,深圳市", "isHighTechEnterprise": "是"},
                {"total": 1, "resultList": [{"enterpriseId": "e1", "name": "乙新能源有限公司", "mainProducts": ["电芯"], "factoryRecommendReason": [{"headWord": "电芯", "tailWord": "视觉检测", "reason": "下游产线质检"}]}]},
            ),
            "prospect_query_search_by_product": (
                {"matchKeyword": "动力电池"},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "address": "深圳市", "catchReason": {"goodsNameList": ["动力电池"]}}]},
            ),
            "prospect_query_search_by_job": (
                {"matchKeyword": "视觉算法工程师"},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "catchReason": {"recruitingName": ["视觉算法工程师"]}}]},
            ),
            "prospect_query_search_by_patent": (
                {"matchKeyword": "电池检测"},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "catchReason": {"patentNameList": ["电池检测装置"]}}]},
            ),
            "prospect_query_search_by_certificate": (
                {"matchKeyword": "ISO9001"},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "catchReason": {"certNameList": ["ISO9001"]}}]},
            ),
            "prospect_query_search_factories": (
                {"matchKeyword": "锂电池", "address": [["广东省", "深圳市"]]},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "mainProducts": ["锂电池"]}]},
            ),
            "prospect_query_search_channels": (
                {"matchKeyword": "电池配件", "channelTradeType": "内贸"},
                {"total": 1, "resultList": [{"nameId": "e2", "name": "丙贸易有限公司", "tagNames": ["经销"]}]},
            ),
            "prospect_query_search_bidding": (
                {"matchKeyword": "视觉检测设备", "searchMode": "标题匹配"},
                {"total": 1, "resultList": [{"biddingId": "b1", "biddingAnncTitle": "视觉检测设备采购", "biddingPurchasingInfoList": [{"name": "乙新能源有限公司", "nameId": "e1"}]}]},
            ),
            "prospect_query_search_exhibitors": (
                {"matchKeyword": "新能源", "fairCount": "5-10场"},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "fairId": "f1", "address": {"province": "广东省", "city": "深圳市"}}]},
            ),
            "prospect_query_high_potential_cohort": (
                {"province": "广东省", "city": "深圳市"},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "isPotentialHighTechEnterprise": "是"}]},
            ),
            "prospect_query_enterprise_base": (
                {"matchKeyword": "乙新能源有限公司"},
                {"name": "乙新能源有限公司", "socialCreditCode": "914403", "addressValue": {"province": "广东省", "city": "深圳市"}, "industry": {"firstIndustry": "制造业"}},
            ),
            "prospect_query_enterprise_tags": (
                {"matchKeyword": "乙新能源有限公司"},
                {"businessTags": ["动力电池"], "isHighTechEnterprise": 1, "isAnomaly": 0},
            ),
            "prospect_query_enterprise_metrics": (
                {"matchKeyword": "乙新能源有限公司"},
                {"enterpriseSize": "中型", "isAboveScaleIndustry": 1},
            ),
            "prospect_query_enterprise_search": (
                {"matchKeyword": "乙新能源"},
                {"total": 1, "resultList": [{"nameId": "e1", "name": "乙新能源有限公司", "catchReason": {"name": ["乙新能源有限公司"]}}]},
            ),
            "prospect_query_factory_info": (
                {"matchKeyword": "乙新能源有限公司"},
                {"factoryScale": "大型", "assemblyLine": 6, "mainDeviceList": [{"equipName": "视觉检测仪", "brand": "某品牌"}]},
            ),
            "prospect_query_enterprise_channels": (
                {"matchKeyword": "丙贸易有限公司"},
                {"channelTypeList": ["经销代理"], "tradeModelList": ["内贸"]},
            ),
            "prospect_query_recruitment_details": (
                {"matchKeyword": "乙新能源有限公司"},
                {"total": 1, "resultList": [{"recruitingName": "产线自动化工程师", "recruitingPublishedTime": "2025-10-01", "workingSalary": {"min": 15000, "max": 25000}}]},
            ),
            "prospect_query_enterprise_bids": (
                {"matchKeyword": "乙新能源有限公司"},
                {"total": 1, "resultList": [{"biddingId": "b1", "title": "视觉设备招标", "role": "招标方", "projectRegion": {"province": "广东省"}}]},
            ),
            "prospect_query_enterprise_domains": (
                {"matchKeyword": "乙新能源有限公司"},
                {"total": 1, "resultList": [{"domainName": "yi-energy.example", "domainUrl": "https://yi-energy.example"}]},
            ),
            "prospect_query_enterprise_website": (
                {"matchKeyword": "乙新能源有限公司"},
                {"domainHttps": True, "domainSolution": True},
            ),
            "prospect_query_enterprise_operating_anomalies": (
                {"matchKeyword": "乙新能源有限公司"},
                {"anomalyCount": 0, "anomalyList": []},
            ),
            "prospect_query_enterprise_litigation": (
                {"matchKeyword": "乙新能源有限公司"},
                {"caTotal": 0, "enforcementTotal": 0, "edTotal": 0, "limitedTotal": 0},
            ),
            "prospect_query_office_details": (
                {"matchKeyword": "乙新能源有限公司"},
                {"total": 1, "resultList": [{"estateId": "es1", "estateName": "科技园", "officeAddress": {"province": "广东省", "city": "深圳市"}}]},
            ),
        }
        self.assertEqual(set(sample_calls.keys()), set(mcp_server.PRODUCT_IDS.keys()))

        expected_by_pid = {
            mcp_server.PRODUCT_IDS[tool]: resp for tool, (_, resp) in sample_calls.items()
        }

        def handler(request: httpx.Request) -> httpx.Response:
            from urllib.parse import parse_qs

            parsed = parse_qs(request.content.decode("utf-8"))
            pid = parsed["product_id"][0]
            return _mock_response(expected_by_pid[pid])

        srv = mcp_server.ProspectMiningMCP(enabled=True, transport=httpx.MockTransport(handler))
        try:
            with mock.patch.dict(os.environ, VALID_ENV, clear=True):
                for tool_name, (args, _) in sample_calls.items():
                    res = asyncio.run(srv.call_tool(tool_name, args))
                    self.assertFalse(res.isError, msg=f"{tool_name} failed: {res.content}")
                    self.assertIn("data", res.structuredContent)
        finally:
            srv.close()


if __name__ == "__main__":
    unittest.main()
