from __future__ import annotations

import copy
import json
import os
import uuid
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

# Console command
# uvicorn app:app --reload --port 8000;  

MCP_URL = os.getenv("GITNEXUS_MCP_URL", "http://[::1]:4747/api/mcp")

app = FastAPI(
    title="GitNexus REST Gateway",
    version="1.0.0",
    openapi_url=None,
    docs_url=None,
    redoc_url=None,
)


class MCPClient:
    def __init__(self) -> None:
        self.session_id: Optional[str] = None
        self.client = httpx.AsyncClient(
            timeout=60.0,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
            },
        )

    async def aclose(self) -> None:
        await self.client.aclose()

    async def initialize(self) -> None:
        payload = {
            "jsonrpc": "2.0",
            "id": str(uuid.uuid4()),
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "clientInfo": {"name": "gitnexus-rest-gateway", "version": "1.0.0"},
                "capabilities": {},
            },
        }
        resp = await self.client.post(MCP_URL, json=payload)
        resp.raise_for_status()
        self.session_id = resp.headers.get("mcp-session-id")
        if not self.session_id:
            raise RuntimeError("GitNexus did not return mcp-session-id")

    async def ensure_initialized(self) -> None:
        if not self.session_id:
            await self.initialize()

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        await self.ensure_initialized()
        return await self._call_tool_once(name, arguments, retry=True)

    async def _call_tool_once(self, name: str, arguments: dict[str, Any], retry: bool) -> Any:
        payload = {
            "jsonrpc": "2.0",
            "id": str(uuid.uuid4()),
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }

        try:
            resp = await self.client.post(
                MCP_URL,
                headers={"Mcp-Session-Id": self.session_id or ""},
                json=payload,
            )
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            response_text = exc.response.text if exc.response is not None else ""
            if retry and self._is_session_error_text(response_text):
                self.session_id = None
                await self.initialize()
                return await self._call_tool_once(name, arguments, retry=False)
            status = exc.response.status_code if exc.response else "unknown"
            raise RuntimeError(response_text or f"GitNexus MCP call failed with HTTP {status}") from exc

        parsed = self._parse_sse_response(resp.text)
        if retry and self._payload_requests_reinit(parsed):
            self.session_id = None
            await self.initialize()
            return await self._call_tool_once(name, arguments, retry=False)

        if isinstance(parsed, dict) and "error" in parsed:
            raise RuntimeError(json.dumps(parsed["error"], ensure_ascii=False))

        return parsed

    async def list_repos(self) -> Any:
        return await self.call_tool("list_repos", {"limit": 200, "offset": 0})

    @staticmethod
    def _is_session_error_text(text: str) -> bool:
        lowered = (text or "").lower()
        return any(
            phrase in lowered
            for phrase in (
                "no valid session",
                "server not initialized",
                "invalid session",
                "session not initialized",
            )
        )

    @staticmethod
    def _payload_requests_reinit(payload: Any) -> bool:
        text = json.dumps(payload, ensure_ascii=False) if not isinstance(payload, str) else payload
        return MCPClient._is_session_error_text(text)

    @staticmethod
    def _load_leading_json(text: str) -> Any:
        decoder = json.JSONDecoder()
        text = text.strip()
        obj, _ = decoder.raw_decode(text)
        return obj

    @staticmethod
    def _parse_sse_response(text: str) -> Any:
        data_lines: list[str] = []
    
        for line in text.splitlines():
            stripped = line.lstrip()
            if stripped.startswith("data:"):
                data_lines.append(stripped[len("data:"):].lstrip())
    
        candidate = "\n".join(data_lines).strip() if data_lines else text.strip()
    
        if not candidate:
            return {"raw": text}
    
        try:
            obj = json.loads(candidate)
        except Exception:
            try:
                obj = MCPClient._load_leading_json(candidate)
            except Exception:
                return {"raw": text}
    
        result = obj.get("result", {})
    
        if isinstance(result, dict):
            content = result.get("content", [])
    
            for item in content:
                if isinstance(item, dict) and item.get("type") == "text":
                    txt = (item.get("text", "") or "").strip()
    
                    try:
                        return MCPClient._load_leading_json(txt)
                    except Exception:
                        return {"text": txt}
    
        return obj


    @staticmethod
    def _extract_repositories(payload: Any) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        if isinstance(payload, dict):
            if "repositories" in payload or "pagination" in payload:
                repositories = payload.get("repositories", [])
                pagination = payload.get("pagination", {})
                return (
                    repositories if isinstance(repositories, list) else [],
                    pagination if isinstance(pagination, dict) else {},
                )

            text_value = payload.get("text")
            if isinstance(text_value, str):
                try:
                    parsed = MCPClient._load_leading_json(text_value)
                    if isinstance(parsed, dict):
                        repositories = parsed.get("repositories", [])
                        pagination = parsed.get("pagination", {})
                        return (
                            repositories if isinstance(repositories, list) else [],
                            pagination if isinstance(pagination, dict) else {},
                        )
                except Exception:
                    pass

            result = payload.get("result")
            if isinstance(result, dict):
                content = result.get("content", [])
                for item in content:
                    if isinstance(item, dict) and item.get("type") == "text":
                        text_value = item.get("text", "")
                        try:
                            parsed = MCPClient._load_leading_json(text_value)
                            if isinstance(parsed, dict):
                                repositories = parsed.get("repositories", [])
                                pagination = parsed.get("pagination", {})
                                return (
                                    repositories if isinstance(repositories, list) else [],
                                    pagination if isinstance(pagination, dict) else {},
                                )
                        except Exception:
                            break

        return [], {}


class StatusResponse(BaseModel):
    ok: bool
    mcp: str
    session_id: str


class RepoEntry(BaseModel):
    name: str
    path: str
    indexedAt: Optional[str] = None
    lastCommit: Optional[str] = None
    remoteUrl: Optional[str] = None
    stats: Optional[dict[str, Any]] = None


class ReposResponse(BaseModel):
    ok: bool
    repositories: list[RepoEntry]
    pagination: dict[str, Any] = Field(default_factory=dict)


class QueryRequest(BaseModel):
    repo: str = Field(..., description="Repository name or full path.")
    query: str = Field(..., description="Natural-language search query.")
    limit: int = Field(5, ge=1, le=100, description="Maximum number of execution flows to return.")
    max_symbols: int = Field(10, ge=1, le=200, description="Maximum symbols per execution flow.")
    include_content: bool = Field(False, description="Include source content for returned symbols.")
    task_context: Optional[str] = Field(None, description="What you are working on.")
    goal: Optional[str] = Field(None, description="What you want to find.")


class QueryResponse(BaseModel):
    ok: bool
    repo: str
    resolved_repo: str
    query: str
    result: dict[str, Any] = Field(default_factory=dict)


class ContextRequest(BaseModel):
    repo: str = Field(..., description="Repository name or full path.")
    name: Optional[str] = Field(None, description="Symbol name.")
    uid: Optional[str] = Field(None, description="Direct symbol UID.")
    file_path: Optional[str] = Field(None, description="File path hint.")
    kind: Optional[str] = Field(None, description="Symbol kind hint.")
    include_content: bool = Field(False, description="Include source content for the symbol.")


class ContextResponse(BaseModel):
    ok: bool
    repo: str
    resolved_repo: str
    name: Optional[str] = None
    uid: Optional[str] = None
    file_path: Optional[str] = None
    kind: Optional[str] = None
    result: dict[str, Any] = Field(default_factory=dict)


class ImpactRequest(BaseModel):
    target: str = Field(..., description="Name of the symbol or file to analyze.")
    target_uid: Optional[str] = Field(None, description="Direct symbol UID.")
    direction: str = Field("upstream", description="upstream or downstream.")
    repo: Optional[str] = Field(None, description="Repository name or full path.")
    file_path: Optional[str] = Field(None, description="File path hint.")
    kind: Optional[str] = Field(None, description="Symbol kind hint.")
    maxDepth: int = Field(3, ge=1, le=32, description="Maximum relationship depth.")
    crossDepth: int = Field(1, ge=1, le=32, description="Maximum cross-repository hop depth.")
    relationTypes: Optional[list[str]] = Field(
        None,
        description="Filter edge types such as CALLS, IMPORTS, EXTENDS, IMPLEMENTS, HAS_METHOD, HAS_PROPERTY, METHOD_OVERRIDES, METHOD_IMPLEMENTS, ACCESSES.",
    )
    includeTests: bool = Field(False, description="Include test files.")
    minConfidence: float = Field(0.0, ge=0.0, le=1.0, description="Minimum edge confidence.")
    summaryOnly: bool = Field(False, description="Return summary fields only.")
    limit: int = Field(100, ge=1, le=10000, description="Maximum symbols per page.")
    offset: int = Field(0, ge=0, description="Pagination offset.")
    timeoutMs: int = Field(30000, ge=1, le=3600000, description="Timeout budget in milliseconds.")
    subgroup: Optional[str] = Field(None, description="Optional group subgroup prefix.")


class ImpactResponse(BaseModel):
    ok: bool
    target: str
    target_uid: Optional[str] = None
    direction: str
    repo: Optional[str] = None
    resolved_repo: Optional[str] = None
    result: dict[str, Any] = Field(default_factory=dict)


class DetectChangesRequest(BaseModel):
    scope: str = Field("unstaged", description="unstaged, staged, all, or compare.")
    base_ref: Optional[str] = Field(None, description="Branch or commit for compare mode.")
    worktree: Optional[str] = Field(None, description="Absolute path to a linked git worktree.")
    repo: Optional[str] = Field(None, description="Repository name or full path.")


class DetectChangesResponse(BaseModel):
    ok: bool
    scope: str
    repo: Optional[str] = None
    resolved_repo: Optional[str] = None
    result: dict[str, Any] = Field(default_factory=dict)


class ToolResultResponse(BaseModel):
    ok: bool
    result: dict[str, Any] = Field(default_factory=dict)


class PlanRequest(BaseModel):
    repo: str = Field(..., description="Repository name or full path.")
    goal: str = Field(..., description="What implementation plan the user wants.")
    query: Optional[str] = Field(None, description="Optional code search query to seed the plan.")
    symbol: Optional[str] = Field(None, description="Optional symbol name to inspect.")
    uid: Optional[str] = Field(None, description="Optional direct symbol UID to inspect.")
    file_path: Optional[str] = Field(None, description="Optional file path hint.")
    kind: Optional[str] = Field(None, description="Optional symbol kind hint.")
    include_content: bool = Field(False, description="Include source content where supported.")
    limit: int = Field(5, ge=1, le=20, description="Maximum search results to use.")


class PlanResponse(BaseModel):
    ok: bool
    repo: str
    resolved_repo: str
    repositories: list[RepoEntry]
    search: dict[str, Any] = Field(default_factory=dict)
    context: dict[str, Any] = Field(default_factory=dict)
    impact: dict[str, Any] = Field(default_factory=dict)
    plan: list[str] = Field(default_factory=list)


mcp = MCPClient()


def _coerce_result(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    if isinstance(value, list):
        return {"items": value}
    return {"text": value}

def _as_http_exception(exc: Exception) -> HTTPException:
    if isinstance(exc, HTTPException):
        return exc
    return HTTPException(status_code=500, detail=str(exc))


def _extract_symbol_hint(payload: Any) -> dict[str, Any]:
    """
    Best-effort extraction of a symbol returned by GitNexus search.

    We intentionally keep this tolerant because different GitNexus
    versions return slightly different payload shapes.
    """
    best: dict[str, Any] = {}
    seen: set[int] = set()

    def walk(node: Any) -> None:
        nonlocal best

        if best:
            return

        if isinstance(node, dict):
            oid = id(node)
            if oid in seen:
                return
            seen.add(oid)

            uid = node.get("uid")
            if isinstance(uid, str) and uid:
                hint = {"uid": uid}

                for key in ("name", "file_path", "kind"):
                    value = node.get(key)
                    if isinstance(value, str) and value:
                        hint[key] = value

                best = hint
                return

            file_path = node.get("file_path")
            if isinstance(file_path, str) and file_path:
                hint = {"file_path": file_path}

                name = node.get("name")
                kind = node.get("kind")

                if isinstance(name, str):
                    hint["name"] = name
                if isinstance(kind, str):
                    hint["kind"] = kind

                best = hint
                return

            for value in node.values():
                if isinstance(value, (dict, list)):
                    walk(value)

        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(payload)
    return best


async def _resolve_repo_if_provided(repo: Optional[str]) -> Optional[str]:
    if repo is None:
        return None
    return await resolve_repo_identifier(repo)


async def resolve_repo_identifier(
    repo: str,
    repositories: Optional[list[dict[str, Any]]] = None,
) -> str:
    if repositories is None:
        repo_info = await mcp.list_repos()
        repositories, _ = MCPClient._extract_repositories(repo_info)
    if not repositories:
        raise HTTPException(status_code=404, detail="No repositories are indexed yet.")

    exact_path_matches = [r for r in repositories if r.get("path") == repo]
    if len(exact_path_matches) == 1:
        return exact_path_matches[0]["path"]
    if len(exact_path_matches) > 1:
        paths = [r.get("path", "") for r in exact_path_matches]
        raise HTTPException(
            status_code=400,
            detail=f'Repository path "{repo}" is ambiguous. Use one of these paths: {", ".join(paths)}',
        )

    exact_name_matches = [r for r in repositories if r.get("name") == repo]
    if len(exact_name_matches) == 1:
        return exact_name_matches[0]["path"]
    if len(exact_name_matches) > 1:
        paths = [r.get("path", "") for r in exact_name_matches]
        raise HTTPException(
            status_code=400,
            detail=f'Repository name "{repo}" is ambiguous. Use one of these paths: {", ".join(paths)}',
        )

    if repo.startswith("/"):
        raise HTTPException(status_code=404, detail=f'Repository path "{repo}" not found.')

    available = [f'{r.get("name")} ({r.get("path")})' for r in repositories]
    raise HTTPException(
        status_code=404,
        detail=f'Repository "{repo}" not found. Available repositories: {", ".join(available)}',
    )


def _public_base_url(request: Request) -> str:
    configured = os.getenv("GITNEXUS_GATEWAY_PUBLIC_URL")
    if configured:
        return configured.rstrip("/")

    proto = request.headers.get("x-forwarded-proto", request.url.scheme)
    host = request.headers.get("x-forwarded-host", request.headers.get("host", "")).strip()
    if host:
        return f"{proto}://{host}"

    return request.url.scheme + "://" + request.url.netloc


@app.on_event("shutdown")
async def _shutdown() -> None:
    await mcp.aclose()


@app.get("/status", response_model=StatusResponse, operation_id="getStatus", summary="Check whether the GitNexus gateway is available.")
async def status() -> StatusResponse:
    try:
        await mcp.ensure_initialized()
        return StatusResponse(ok=True, mcp="ready", session_id=mcp.session_id or "")
    except Exception as e:
        raise _as_http_exception(e)


@app.get("/repos", response_model=ReposResponse, operation_id="listRepositories", summary="List indexed repositories available to GitNexus.")
async def repos() -> ReposResponse:
    try:
        repo_info = await mcp.list_repos()
        repositories, pagination = MCPClient._extract_repositories(repo_info)
        return ReposResponse(
            ok=True,
            repositories=[RepoEntry(**r) for r in repositories],
            pagination=pagination,
        )
    except Exception as e:
        raise _as_http_exception(e)


@app.post("/query", response_model=QueryResponse, operation_id="queryRepository", summary="Search the GitNexus knowledge graph.")
async def query(req: QueryRequest) -> QueryResponse:
    try:
        resolved_repo = await resolve_repo_identifier(req.repo)
        payload = {
            "repo": resolved_repo,
            "query": req.query,
            "limit": req.limit,
            "max_symbols": req.max_symbols,
            "include_content": req.include_content,
        }
        if req.task_context:
            payload["task_context"] = req.task_context
        if req.goal:
            payload["goal"] = req.goal

        result = await mcp.call_tool("query", payload)
        return QueryResponse(
            ok=True,
            repo=req.repo,
            resolved_repo=resolved_repo,
            query=req.query,
            result=_coerce_result(result),
        )
    except Exception as e:
        raise _as_http_exception(e)


@app.post("/context", response_model=ContextResponse, operation_id="getSymbolContext", summary="Retrieve detailed context for a code symbol.")
async def context(req: ContextRequest) -> ContextResponse:
    try:
        resolved_repo = await resolve_repo_identifier(req.repo)
        payload: dict[str, Any] = {
            "repo": resolved_repo,
            "include_content": req.include_content,
        }
        if req.name:
            payload["name"] = req.name
        if req.uid:
            payload["uid"] = req.uid
        if req.file_path:
            payload["file_path"] = req.file_path
        if req.kind:
            payload["kind"] = req.kind

        result = await mcp.call_tool("context", payload)
        return ContextResponse(
            ok=True,
            repo=req.repo,
            resolved_repo=resolved_repo,
            name=req.name,
            uid=req.uid,
            file_path=req.file_path,
            kind=req.kind,
            result=_coerce_result(result),
        )
    except Exception as e:
        raise _as_http_exception(e)


@app.post("/impact", response_model=ImpactResponse, operation_id="analyzeImpact", summary="Analyze the blast radius of changing a code symbol.")
async def impact(req: ImpactRequest) -> ImpactResponse:
    try:
        resolved_repo = await _resolve_repo_if_provided(req.repo)
        payload: dict[str, Any] = {
            "target": req.target,
            "direction": req.direction,
            "maxDepth": req.maxDepth,
            "crossDepth": req.crossDepth,
            "includeTests": req.includeTests,
            "minConfidence": req.minConfidence,
            "summaryOnly": req.summaryOnly,
            "limit": req.limit,
            "offset": req.offset,
            "timeoutMs": req.timeoutMs,
        }
        if req.target_uid:
            payload["target_uid"] = req.target_uid
        if resolved_repo:
            payload["repo"] = resolved_repo
        if req.file_path:
            payload["file_path"] = req.file_path
        if req.kind:
            payload["kind"] = req.kind
        if req.relationTypes:
            payload["relationTypes"] = req.relationTypes
        if req.subgroup:
            payload["subgroup"] = req.subgroup

        result = await mcp.call_tool("impact", payload)
        return ImpactResponse(
            ok=True,
            target=req.target,
            target_uid=req.target_uid,
            direction=req.direction,
            repo=req.repo,
            resolved_repo=resolved_repo,
            result=_coerce_result(result),
        )
    except Exception as e:
        raise _as_http_exception(e)


@app.post("/detect_changes", response_model=DetectChangesResponse, operation_id="detectChanges", summary="Analyze uncommitted git changes and find affected execution flows.")
async def detect_changes(req: DetectChangesRequest) -> DetectChangesResponse:
    try:
        resolved_repo = await _resolve_repo_if_provided(req.repo)
        payload: dict[str, Any] = {"scope": req.scope}
        if req.base_ref:
            payload["base_ref"] = req.base_ref
        if req.worktree:
            payload["worktree"] = req.worktree
        if resolved_repo:
            payload["repo"] = resolved_repo

        result = await mcp.call_tool("detect_changes", payload)
        return DetectChangesResponse(
            ok=True,
            scope=req.scope,
            repo=req.repo,
            resolved_repo=resolved_repo,
            result=_coerce_result(result),
        )
    except Exception as e:
        raise _as_http_exception(e)


@app.get("/route_map", response_model=ToolResultResponse, operation_id="getRouteMap", summary="Show API route mappings.")
async def route_map(route: Optional[str] = None, repo: Optional[str] = None) -> ToolResultResponse:
    try:
        payload: dict[str, Any] = {}
        if route:
            payload["route"] = route
        if repo:
            payload["repo"] = await resolve_repo_identifier(repo)

        result = await mcp.call_tool("route_map", payload)
        return ToolResultResponse(ok=True, result=_coerce_result(result))
    except Exception as e:
        raise _as_http_exception(e)


@app.get("/tool_map", response_model=ToolResultResponse, operation_id="getToolMap", summary="Show MCP/RPC tool definitions.")
async def tool_map(tool: Optional[str] = None, repo: Optional[str] = None) -> ToolResultResponse:
    try:
        payload: dict[str, Any] = {}
        if tool:
            payload["tool"] = tool
        if repo:
            payload["repo"] = await resolve_repo_identifier(repo)

        result = await mcp.call_tool("tool_map", payload)
        return ToolResultResponse(ok=True, result=_coerce_result(result))
    except Exception as e:
        raise _as_http_exception(e)


@app.get("/api_impact", response_model=ToolResultResponse, operation_id="analyzeApiImpact", summary="Analyze API route consumers and response-shape mismatches.")
async def api_impact(route: Optional[str] = None, file: Optional[str] = None, repo: Optional[str] = None) -> ToolResultResponse:
    try:
        payload: dict[str, Any] = {}
        if route:
            payload["route"] = route
        if file:
            payload["file"] = file
        if repo:
            payload["repo"] = await resolve_repo_identifier(repo)

        result = await mcp.call_tool("api_impact", payload)
        return ToolResultResponse(ok=True, result=_coerce_result(result))
    except Exception as e:
        raise _as_http_exception(e)


@app.get("/shape_check", response_model=ToolResultResponse, operation_id="checkShape", summary="Check response shapes for API routes against their consumers.")
async def shape_check(route: Optional[str] = None, repo: Optional[str] = None) -> ToolResultResponse:
    try:
        payload: dict[str, Any] = {}
        if route:
            payload["route"] = route
        if repo:
            payload["repo"] = await resolve_repo_identifier(repo)

        result = await mcp.call_tool("shape_check", payload)
        return ToolResultResponse(ok=True, result=_coerce_result(result))
    except Exception as e:
        raise _as_http_exception(e)


def _build_plan_steps(goal: str, search_data: dict[str, Any], context_data: dict[str, Any], impact_data: dict[str, Any]) -> list[str]:
    steps: list[str] = []
    if search_data:
        steps.append("Start from the current code paths surfaced by repository search.")
    if context_data:
        steps.append("Inspect the selected symbol context to confirm callers, callees, and nearby dependencies.")
    if impact_data:
        steps.append("Review the impact report before editing to avoid breaking dependent flows.")

    steps.extend(
        [
            f"Implement the change that satisfies: {goal}",
            "Update or add tests for the affected execution paths.",
            "Re-run GitNexus analysis after the code changes are committed.",
        ]
    )
    return steps


@app.post("/plan", response_model=PlanResponse, operation_id="buildImplementationPlan", summary="Build an implementation plan from repository evidence.")
async def plan(req: PlanRequest) -> PlanResponse:
    try:
        repo_info = await mcp.list_repos()
        repositories, _ = MCPClient._extract_repositories(repo_info)
        resolved_repo = await resolve_repo_identifier(req.repo, repositories)

        search_data: dict[str, Any] = {}
        context_data: dict[str, Any] = {}
        impact_data: dict[str, Any] = {}

        explicit_symbol_hint = {
            "name": req.symbol,
            "uid": req.uid,
            "file_path": req.file_path,
            "kind": req.kind,
        }
        explicit_symbol_hint = {k: v for k, v in explicit_symbol_hint.items() if v}
        search_hint: dict[str, Any] = {}

        if req.query:
            search_result = await mcp.call_tool(
                "query",
                {
                    "repo": resolved_repo,
                    "query": req.query,
                    "limit": req.limit,
                    "max_symbols": 10,
                    "include_content": req.include_content,
                },
            )
            search_data = _coerce_result(search_result)
            if not explicit_symbol_hint:
                search_hint = _extract_symbol_hint(search_data)

        symbol_hint = explicit_symbol_hint or search_hint
        if symbol_hint:
            context_payload: dict[str, Any] = {
                "repo": resolved_repo,
                "include_content": req.include_content,
            }
            if symbol_hint.get("name"):
                context_payload["name"] = symbol_hint["name"]
            if symbol_hint.get("uid"):
                context_payload["uid"] = symbol_hint["uid"]
            if symbol_hint.get("file_path"):
                context_payload["file_path"] = symbol_hint["file_path"]
            if symbol_hint.get("kind"):
                context_payload["kind"] = symbol_hint["kind"]

            try:
                context_result = await mcp.call_tool("context", context_payload)
                context_data = _coerce_result(context_result)
            except Exception as exc:
                context_data = {"error": str(exc), "request": context_payload}
                if explicit_symbol_hint:
                    raise

        impact_target = symbol_hint.get("name") or symbol_hint.get("uid") or symbol_hint.get("file_path")
        if impact_target:
            impact_payload: dict[str, Any] = {
                "target": impact_target,
                "direction": "upstream",
                "repo": resolved_repo,
                "summaryOnly": True,
                "limit": 20,
                "offset": 0,
                "includeTests": False,
                "minConfidence": 0.0,
                "maxDepth": 3,
                "crossDepth": 1,
            }
            if symbol_hint.get("uid"):
                impact_payload["target_uid"] = symbol_hint["uid"]

            impact_result = await mcp.call_tool("impact", impact_payload)
            impact_data = _coerce_result(impact_result)

        plan_steps = _build_plan_steps(req.goal, search_data, context_data, impact_data)
        if search_hint and isinstance(context_data, dict) and context_data.get("error"):
            plan_steps.insert(
                0,
                "Search found a likely symbol, but direct context lookup was rejected. Use the search-derived hint to continue the lookup.",
            )
        if not impact_data:
            plan_steps.insert(
                0,
                "No precise symbol target was provided, so impact analysis was skipped. Add a symbol name, UID, or file path for a deeper blast-radius review.",
            )

        return PlanResponse(
            ok=True,
            repo=req.repo,
            resolved_repo=resolved_repo,
            repositories=[RepoEntry(**r) for r in repositories],
            search=search_data,
            context=context_data,
            impact=impact_data,
            plan=plan_steps,
        )
    except Exception as e:
        raise _as_http_exception(e)



@app.get("/openapi.json", include_in_schema=False)
async def openapi_json(request: Request) -> JSONResponse:
    schema = copy.deepcopy(app.openapi())
    schema["servers"] = [{"url": _public_base_url(request)}]
    return JSONResponse(schema)


@app.get("/docs", include_in_schema=False)
async def docs() -> HTMLResponse:
    return get_swagger_ui_html(openapi_url="/openapi.json", title="GitNexus REST Gateway Docs")


@app.get("/", include_in_schema=False)
async def root() -> JSONResponse:
    return JSONResponse({"ok": True, "message": "GitNexus REST Gateway"})
