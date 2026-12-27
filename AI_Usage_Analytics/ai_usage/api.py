"""Provider connectors and parsing; no Spark dependencies or third-party packages."""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
import random
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler

UTC = timezone.utc

def utc_now():
    return datetime.now(UTC)

def iso_day(value):
    return value.isoformat() + "T00:00:00Z"

def unix_day(value):
    return int(datetime.combine(value, datetime.min.time(), tzinfo=UTC).timestamp())

def windows(start, end, days=7):
    """Inclusive start, exclusive end; UTC calendar days."""
    if not 1 <= days <= 31 or start >= end:
        raise ValueError("Require start < end and 1 <= chunk_days <= 31")
    while start < end:
        stop = min(start + timedelta(days=days), end)
        yield start, stop
        start = stop

def count_value(obj, field, optional=False):
    """Fail on schema changes; never silently coerce missing required metrics to zero."""
    value = obj.get(field)
    if value is None and optional:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"Missing or invalid count: {field}")
    return value

def bucket_day(start, end, unix=False):
    parse = (lambda t: datetime.fromtimestamp(t, UTC)) if unix else (
        lambda t: datetime.fromisoformat(t.replace("Z", "+00:00")).astimezone(UTC))
    a, b = parse(start), parse(end)
    if a.time() != datetime.min.time() or b-a != timedelta(days=1):
        raise ValueError("Unexpected non-daily UTC bucket")
    return a.date()

class ApiError(RuntimeError):
    """Safe error string: never includes credentials, response body or URL query."""

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

class JsonHttp:
    def __init__(self, base_url, headers, attempts=5, timeout=60, max_pages=100):
        self.base_url, self.headers = base_url, headers
        self.attempts, self.timeout, self.max_pages = attempts, timeout, max_pages
        self.opener = build_opener(NoRedirect())

    def get(self, path, params):
        url = self.base_url + path + "?" + urlencode(params, doseq=True)
        for attempt in range(self.attempts):
            req = Request(url, headers={"Accept": "application/json", **self.headers})
            retry_after = None
            try:
                with self.opener.open(req, timeout=self.timeout) as response:
                    data = json.load(response)
                if not isinstance(data, dict) or not isinstance(data.get("data"), list):
                    raise ApiError(f"Unexpected response schema on {path}")
                return data
            except HTTPError as exc:
                status = exc.code
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                exc.close()
                if status not in (408, 429, 500, 502, 503, 504, 529) or attempt == self.attempts-1:
                    raise ApiError(f"HTTP {status} on {path}") from None
            except (URLError, TimeoutError, OSError):
                if attempt == self.attempts-1:
                    raise ApiError(f"Network failure on {path}") from None
            except (ValueError, UnicodeError):
                raise ApiError(f"Invalid JSON on {path}") from None
            delay = min(60, 2 ** attempt + random.random())
            if retry_after:
                try:
                    delay = max(delay, float(retry_after))
                except ValueError:
                    try:
                        delay = max(delay, (parsedate_to_datetime(retry_after)-utc_now()).total_seconds())
                    except (ValueError, TypeError, OverflowError):
                        pass
            time.sleep(min(120, delay))
        raise ApiError("Retry budget exhausted")

    def pages(self, path, params, cursor_param="page", cursor_field="next_page"):
        seen = set()
        query = dict(params)
        for _ in range(self.max_pages):
            page = self.get(path, query)
            if type(page.get("has_more")) is not bool:
                raise ApiError(f"Missing has_more on {path}")
            yield page
            if not page["has_more"]:
                return
            cursor = page.get(cursor_field)
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise ApiError(f"Missing or repeated pagination cursor on {path}")
            seen.add(cursor)
            query[cursor_param] = cursor
        raise ApiError(f"Page limit exceeded on {path}; reduce chunk_days or increase max_pages")

@dataclass(frozen=True)
class Account:
    provider: str
    account_id: str         # stable label for the real provider organization
    secret_key: str         # Databricks secret NAME, not the actual API key
    mode: str = "console"   # Claude console or enterprise
    member_secret_key: str = ""  # separate Claude Enterprise member-read credential (optional)

    def __post_init__(self):
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", self.account_id):
            raise ValueError("account_id must contain only letters, digits, _, ., -")
        if self.mode not in ("console", "enterprise"):
            raise ValueError("Invalid account mode")

def fact_row(day, source, product, model, project_id, api_key_id, actor_type,
             actor_id, user_id, input_tokens, output_tokens, cache_read_tokens,
             cache_write_tokens, requests, reported_total=None):
    return dict(usage_date=day, source=source, product=product, model=model,
                project_id=project_id, api_key_id=api_key_id, actor_type=actor_type,
                actor_id=actor_id, provider_user_id=user_id, input_tokens=input_tokens,
                output_tokens=output_tokens, cache_read_tokens=cache_read_tokens,
                cache_write_tokens=cache_write_tokens, requests=requests,
                reported_total_tokens=reported_total)

class UsageConnector(ABC):
    """Implement sources(), usage_pages(), parse_usage(), member_pages() for a new provider."""
    @abstractmethod
    def sources(self): ...
    @abstractmethod
    def usage_pages(self, source, start, end): ...
    @abstractmethod
    def parse_usage(self, source, page): ...
    @abstractmethod
    def member_pages(self): ...

    def parse_members(self, page):
        for item in page["data"]:
            user_id = item.get("id")
            if not isinstance(user_id, str) or not user_id:
                raise ValueError("Missing member id")
            yield dict(provider_user_id=user_id, email=item.get("email"),
                       name=item.get("name"), is_service_account=item.get("is_service_account"))

class OpenAIConnector(UsageConnector):
    def __init__(self, key, max_pages=100, sources=("completions", "embeddings", "moderations")):
        self.http = JsonHttp("https://api.openai.com", {"Authorization": "Bearer "+key}, max_pages=max_pages)
        self.enabled_sources = tuple(sources)
        if not self.enabled_sources or not set(self.enabled_sources) <= {"completions", "embeddings", "moderations"}:
            raise ValueError("Unsupported OpenAI source")

    def sources(self):
        return self.enabled_sources

    def usage_pages(self, source, start, end):
        return self.http.pages("/v1/organization/usage/"+source, {
            "start_time": unix_day(start), "end_time": unix_day(end),
            "bucket_width": "1d", "limit": 31,
            "group_by": ["user_id", "api_key_id", "project_id", "model"],
        })

    def member_pages(self):
        return self.http.pages("/v1/organization/users", {"limit": 100}, "after", "last_id")

    def parse_usage(self, source, page):
        for bucket in page["data"]:
            day = bucket_day(bucket["start_time"], bucket["end_time"], unix=True)
            for item in bucket["results"]:
                inp = count_value(item, "input_tokens")
                out = count_value(item, "output_tokens") if source == "completions" else 0
                uid, kid = item.get("user_id"), item.get("api_key_id")
                yield fact_row(day, source, "api", item.get("model"), item.get("project_id"), kid,
                    "user_candidate" if uid else ("api_key" if kid else "unknown"),
                    uid or kid, uid, inp, out,
                    count_value(item, "input_cached_tokens", optional=True),
                    count_value(item, "input_cache_write_tokens", optional=True),
                    count_value(item, "num_model_requests"))

class AnthropicConnector(UsageConnector):
    VERSION = "2026-10-21"
    BETA = "analytics-usage-cost-2026-08-24"

    def __init__(self, key, mode="console", member_key=None, max_pages=100):
        base = "https://api.anthropic.com"
        self.http = JsonHttp(base, {"x-api-key": key, "anthropic-version": self.VERSION,
                                  "anthropic-beta": self.BETA}, max_pages=max_pages)
        # Analytics-scoped Enterprise key may not be authorized to list members.
        directory_key = member_key or (key if mode == "console" else None)
        self.members = JsonHttp(base, {"x-api-key": directory_key, "anthropic-version": self.VERSION},
                                max_pages=max_pages) if directory_key else None

    def sources(self):
        return ("analytics_usage",)

    def usage_pages(self, source, start, end):
        return self.http.pages("/v1/organizations/analytics/usage", {
            "starting_at": iso_day(start), "ending_at": iso_day(end),
            "time_bucket_width": "1d", "limit": 1000, "order_by": "time", "order": "asc",
            "group_by[]": ["actor", "api_key_id", "workspace_id", "model", "product"],
        })

    def member_pages(self):
        if self.members is None:
            return None
        return self.members.pages("/v1/organizations/users", {"limit": 100}, "after_id", "last_id")

    def parse_usage(self, source, page):
        for item in page["data"]:
            day = bucket_day(item["starting_at"], item["ending_at"])
            group, usage = item["group"], item["usage"]
            actor = group.get("actor") or {}
            typ = actor.get("type")
            uid = actor.get("user_id") if typ == "user_actor" else None
            key = group.get("api_key_id")
            if typ == "user_actor" and not uid:
                raise ValueError("Claude user actor has no user_id")
            if typ == "user_actor":
                actor_type, actor_id = "user", uid
            elif typ == "service_account_actor":
                actor_type, actor_id = "service_account", actor.get("service_account_id")
            elif typ is None:
                actor_type, actor_id = "unknown", key
            elif typ in ("api_key_actor", "api_key"):
                actor_type, actor_id = "api_key", actor.get("api_key_id") or key
                key = key or actor_id
            else:
                # Keep unfamiliar actors separate. Do not assign them to a human.
                actor_type, actor_id = "other_actor", json.dumps(actor, sort_keys=True, separators=(",", ":"))
            cache = usage.get("cache_creation") or {}
            writes = sum(count_value(cache, k, optional=True) or 0 for k in
                         ("ephemeral_1h_input_tokens", "ephemeral_5m_input_tokens"))
            reads = count_value(usage, "cache_read_input_tokens")
            inp = count_value(usage, "uncached_input_tokens") + reads + writes
            out = count_value(usage, "output_tokens")
            reported = count_value(usage, "total_tokens")
            yield fact_row(day, source, group.get("product"), group.get("model"),
                group.get("workspace_id"), key, actor_type, actor_id, uid, inp, out,
                reads, writes, count_value(usage, "requests", optional=True), reported)

def connector_for(account, get_secret, max_pages=100):
    secret = get_secret(account.secret_key)
    if not secret:
        raise ValueError("Empty provider secret")
    if account.provider == "openai":
        return OpenAIConnector(secret, max_pages)
    if account.provider == "anthropic":
        members = get_secret(account.member_secret_key) if account.member_secret_key else None
        return AnthropicConnector(secret, account.mode, members, max_pages)
    raise ValueError(f"Unsupported provider: {account.provider}")
