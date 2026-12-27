"""Run with: python -m unittest discover -s tests -v"""
from datetime import date
import unittest
from unittest.mock import Mock
from ai_usage.api import (JsonHttp, ApiError, OpenAIConnector, AnthropicConnector,
                          windows, bucket_day, unix_day)
from ai_usage.demo import DemoOpenAI, DemoAnthropic

class ConnectorTests(unittest.TestCase):
    def setUp(self):
        self.start, self.end = date(2026,11,1), date(2026,11,2)

    def test_window_split(self):
        self.assertEqual(list(windows(date(2026,11,1),date(2026,12,1),14)), [
            (date(2026,11,1),date(2026,11,15)),
            (date(2026,11,15),date(2026,11,29)),
            (date(2026,11,29),date(2026,12,1))])

    def test_openai_no_double_count_cache(self):
        client=DemoOpenAI()
        rows=list(client.parse_usage("completions",next(client.usage_pages("completions",self.start,self.end))))
        self.assertEqual(rows[0]["input_tokens"]+rows[0]["output_tokens"],1500)
        self.assertEqual(rows[0]["cache_read_tokens"],200)
        self.assertEqual(rows[-1]["actor_type"],"api_key")

    def test_openai_input_only(self):
        client=DemoOpenAI()
        row=next(client.parse_usage("embeddings",next(client.usage_pages("embeddings",self.start,self.end))))
        self.assertEqual((row["input_tokens"],row["output_tokens"],row["cache_read_tokens"]),(100,0,None))

    def test_anthropic_add_cache_once(self):
        client=DemoAnthropic()
        page=next(client.usage_pages("analytics_usage",self.start,self.end))
        row=next(client.parse_usage("analytics_usage",page))
        self.assertEqual(row["input_tokens"],750)
        self.assertEqual(row["input_tokens"]+row["output_tokens"],row["reported_total_tokens"])
        self.assertEqual(row["reported_total_tokens"],1000)

    def test_anthropic_nonhuman_actors(self):
        client=DemoAnthropic()
        page=next(client.usage_pages("analytics_usage",self.start,self.end))
        rows=list(client.parse_usage("analytics_usage",page))
        self.assertEqual([r["actor_type"] for r in rows],["user","user","service_account","api_key"])
        self.assertIsNone(rows[-2]["provider_user_id"])
        self.assertIsNone(rows[-1]["provider_user_id"])

    def test_anthropic_nullable_requests(self):
        client=DemoAnthropic()
        page=next(client.usage_pages("analytics_usage",self.start,self.end))
        page["data"][0]["usage"]["requests"]=None
        self.assertIsNone(next(client.parse_usage("analytics_usage",page))["requests"])

    def test_bad_metric_fails(self):
        client=DemoOpenAI()
        page=next(client.usage_pages("completions",self.start,self.end))
        del page["data"][0]["results"][0]["input_tokens"]
        with self.assertRaises(ValueError):
            list(client.parse_usage("completions",page))

    def test_bad_bucket_fails(self):
        with self.assertRaises(ValueError):
            bucket_day(unix_day(self.start)+3, unix_day(self.end),unix=True)

    def test_pagination_and_params(self):
        http=JsonHttp("https://example.test",{})
        http.get=Mock(side_effect=[{"data":[1],"has_more":True,"next_page":"p2"},
                                   {"data":[2],"has_more":False}])
        self.assertEqual(len(list(http.pages("/usage",{"group_by":["model","user_id"]}))),2)
        self.assertEqual(http.get.call_args.args[1],{"group_by":["model","user_id"],"page":"p2"})

    def test_member_pagination(self):
        http=JsonHttp("https://example.test",{})
        http.get=Mock(side_effect=[{"data":[1],"has_more":True,"last_id":"u1"},
                                   {"data":[2],"has_more":False}])
        self.assertEqual(len(list(http.pages("/users",{"limit":100},"after_id","last_id"))),2)
        self.assertEqual(http.get.call_args.args[1]["after_id"],"u1")

    def test_cursor_repetition_fails(self):
        http=JsonHttp("https://example.test",{})
        http.get=Mock(return_value={"data":[1],"has_more":True,"next_page":"same"})
        with self.assertRaises(ApiError):
            list(http.pages("/usage",{}))

    def test_openai_requested_dimensions(self):
        client=OpenAIConnector("dummy")
        client.http.pages=Mock(return_value=iter([]))
        list(client.usage_pages("completions",self.start,self.end))
        endpoint,params=client.http.pages.call_args.args
        self.assertEqual(endpoint,"/v1/organization/usage/completions")
        self.assertEqual(params["group_by"],["user_id","api_key_id","project_id","model"])

    def test_claude_requested_dimensions(self):
        client=AnthropicConnector("dummy",mode="enterprise")
        client.http.pages=Mock(return_value=iter([]))
        list(client.usage_pages("analytics_usage",self.start,self.end))
        endpoint,params=client.http.pages.call_args.args
        self.assertEqual(endpoint,"/v1/organizations/analytics/usage")
        self.assertIn("actor",params["group_by[]"])
        self.assertEqual(params["time_bucket_width"],"1d")
        self.assertIsNone(client.member_pages())

    def test_demo_totals(self):
        total=0
        for client in (DemoOpenAI(),DemoAnthropic()):
            for source in client.sources():
                for page in client.usage_pages(source,self.start,self.end):
                    total+=sum(row["input_tokens"]+row["output_tokens"] for row in client.parse_usage(source,page))
        self.assertEqual(total,4620)

if __name__ == "__main__":
    unittest.main()
