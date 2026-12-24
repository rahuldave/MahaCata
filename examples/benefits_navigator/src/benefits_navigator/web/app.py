"""Stateless FastAPI browser adapter calling MahaCata ``provui`` via ``provclient`` only.

This module has no local database and never imports ``provcat``, ``provevi``,
``provrun`` or ``provui``. Every browser submission runs as a strict staging run
under ``experiment://acme/benefits/staging/navigator/online-staging``, commits
an immutable ``run://`` bundle and verifies it with ``verify_run(require_bundle=True)``.
"""

from __future__ import annotations

import json
import os
import re
import secrets
from pathlib import Path
from typing import Annotated, Any, Literal
from urllib.parse import quote, urlsplit

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from provclient import (
    AsyncPlatformClient,
    AuthError,
    ExecutionError,
    NotFoundError,
    PolicyDeniedError,
    ProvclientError,
    StreamEvent,
)

from ..schema import (
    APP_URI,
    APP_V2_URI,
    BENEFIT_OUTPUT_SCHEMA,
    CODE_PKG_V2_URI,
    DATA_INPUT_URIS,
    EXPERIMENT_URI,
    PLANS_PREFIX_URI,
    PROVIDER_MCP_URI,
    SAMPLE_SCENARIOS,
    TABLE_INPUT_URIS,
    WORKFLOW_MODEL,
    BenefitInputs,
)

__all__ = ["CheckRequest", "LoginRequest", "app", "create_app", "validate_provui_url"]

_HERE = Path(__file__).parent
_BEARER = HTTPBearer(auto_error=False, scheme_name="ProvuiBearer")
_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")


def _validate_safe_id(value: str, label: str) -> str:
    """Validate an identifier before forwarding it to provui."""
    if not _SAFE_ID_RE.fullmatch(value) or ".." in value:
        raise HTTPException(status_code=400, detail=f"invalid {label}: {value!r}")
    return value


def validate_provui_url(raw_url: str) -> str:
    """Validate that PROVUI_URL is a clean http(s) origin without credentials, path, query or control chars."""
    if not isinstance(raw_url, str) or any(ch.isspace() or ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in raw_url):
        raise ValueError(f"invalid PROVUI_URL: {raw_url!r}")
    cleaned = raw_url.rstrip("/")
    parsed = urlsplit(cleaned)
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"invalid PROVUI_URL port: {raw_url!r}") from exc
    if (
        parsed.scheme not in ("http", "https")
        or not parsed.netloc
        or not parsed.hostname
        or port == 0
        or parsed.netloc.endswith(":")
        or any(bad in parsed.netloc for bad in ("@", "\\", ";", "%"))
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"invalid PROVUI_URL: {raw_url!r}")
    return cleaned


class LoginRequest(BaseModel):
    """Browser sign-in credentials forwarded to ``provui`` ``POST /auth/token``."""

    model_config = ConfigDict(extra="forbid")

    username: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
    password: str = Field(min_length=1, max_length=256)


class CheckRequest(BaseModel):
    """Browser benefits-check payload with optional multi-turn session chaining."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    question: str = Field(min_length=1, max_length=2000)
    inputs: BenefitInputs
    session_id: str | None = Field(default=None, min_length=1, max_length=128)
    parent_run: str | None = Field(default=None, min_length=1, max_length=128)
    experiment: str | None = Field(default=None, min_length=1, max_length=256)
    surface: str = Field(default="react_app", min_length=1, max_length=64)
    arch_mode: Literal["v1", "v2"] = "v1"


def _require_bearer(credentials: HTTPAuthorizationCredentials | None) -> str:
    """Return the bearer token or raise HTTP 401 when missing."""
    if credentials is None or not credentials.credentials.strip():
        raise HTTPException(
            status_code=401,
            detail="Sign in to obtain a provui bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return credentials.credentials.strip()


def _http_error_from_provclient(exc: ProvclientError) -> HTTPException:
    """Map typed provclient exceptions to clean HTTP status codes without leaking credentials."""
    if isinstance(exc, AuthError):
        return HTTPException(status_code=401, detail=str(exc))
    if isinstance(exc, PolicyDeniedError):
        return HTTPException(status_code=403, detail=str(exc))
    if isinstance(exc, NotFoundError):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, ExecutionError):
        return HTTPException(status_code=502, detail=str(exc))
    status = exc.status_code if exc.status_code in (400, 409, 422) else 502
    return HTTPException(status_code=status, detail=str(exc))


def _build_run_payload(body: CheckRequest, *, session_id: str) -> dict[str, Any]:
    """Build a strict staging POST /api/v1/runs payload for v1 (upfront) or v2 (NodeBlobCache + MCP)."""
    prompt_doc = {
        "question": body.question,
        "inputs": body.inputs.model_dump(mode="json"),
    }
    is_v2 = body.arch_mode == "v2"
    agent_doc: dict[str, Any] = {
        "name": "benefits-navigator-v2" if is_v2 else "benefits-navigator",
        "backend": "workflow",
        "model": CODE_PKG_V2_URI if is_v2 else WORKFLOW_MODEL,
        "prompt": json.dumps(prompt_doc, sort_keys=True),
        "inputs": list(TABLE_INPUT_URIS if is_v2 else DATA_INPUT_URIS),
        "output_schema": BENEFIT_OUTPUT_SCHEMA,
    }
    if is_v2:
        agent_doc["mcp_servers"] = [PROVIDER_MCP_URI]
        agent_doc["provcat_ro_prefixes"] = [PLANS_PREFIX_URI]
    payload: dict[str, Any] = {
        "run": {
            "org": "acme",
            "domain": "benefits",
            "env": "staging",
            "bundle_scheme": "run",
        },
        "agent": agent_doc,
        "app": APP_V2_URI if is_v2 else APP_URI,
        "surface": body.surface,
        "external_facing": True,
        "session_id": session_id,
    }
    if body.parent_run is not None:
        payload["parent_run"] = body.parent_run
    if body.experiment is not None:
        payload["experiment"] = body.experiment
    return payload


def create_app(
    *,
    provui_url: str | None = None,  # Base URL of the MahaCata provui server (defaults to PROVUI_URL env var)
    transport: httpx.AsyncBaseTransport | None = None,  # Optional httpx ASGI transport for in-process testing
) -> FastAPI:  # Configured stateless Benefits Navigator FastAPI app
    """Build the stateless Benefits Navigator FastAPI application."""
    raw_url = provui_url if provui_url is not None else os.getenv("PROVUI_URL", "http://127.0.0.1:8765")
    base_url = validate_provui_url(raw_url)

    web_app = FastAPI(title="Benefits Navigator on MahaCata")
    web_app.state.provui_url = base_url
    web_app.state.transport = transport

    def _client(token: str | None = None) -> AsyncPlatformClient:
        """Create a short-lived AsyncPlatformClient pointing at the configured provui server."""
        return AsyncPlatformClient(
            web_app.state.provui_url,
            token=token,
            timeout=60.0,
            transport=web_app.state.transport,
        )

    @web_app.get("/health")
    async def health() -> dict[str, str]:
        """Report service readiness and bound MahaCata URIs."""
        return {
            "status": "ok",
            "app_uri": APP_URI,
            "app_v2_uri": APP_V2_URI,
            "experiment_uri": EXPERIMENT_URI,
            "code_pkg": WORKFLOW_MODEL,
            "code_pkg_v2": CODE_PKG_V2_URI,
            "provider_mcp_uri": PROVIDER_MCP_URI,
            "provui_url": web_app.state.provui_url,
        }

    @web_app.get("/", include_in_schema=False)
    async def index_page() -> FileResponse:
        """Serve the static Benefits Navigator HTML page."""
        return FileResponse(_HERE / "index.html")

    @web_app.get("/ui.js", include_in_schema=False)
    async def ui_script() -> FileResponse:
        """Serve the Benefits Navigator browser script."""
        return FileResponse(_HERE / "ui.js", media_type="text/javascript")

    @web_app.get("/ui-config", include_in_schema=False)
    async def ui_config() -> dict[str, Any]:
        """Return safe UI metadata, provui base URL and sample staging scenarios."""
        return {
            "provui_url": web_app.state.provui_url,
            "app_uri": APP_URI,
            "app_v2_uri": APP_V2_URI,
            "code_pkg_v1": WORKFLOW_MODEL,
            "code_pkg_v2": CODE_PKG_V2_URI,
            "provider_mcp_uri": PROVIDER_MCP_URI,
            "plans_prefix_uri": PLANS_PREFIX_URI,
            "experiment_uri": EXPERIMENT_URI,
            "scenarios": list(SAMPLE_SCENARIOS),
        }

    @web_app.post("/api/login")
    async def login(body: LoginRequest) -> dict[str, Any]:
        """Authenticate against provui POST /auth/token and return a signed bearer token."""
        try:
            async with httpx.AsyncClient(
                base_url=web_app.state.provui_url,
                timeout=30.0,
                transport=web_app.state.transport,
            ) as http_client:
                resp = await http_client.post(
                    "/auth/token",
                    json={"username": body.username, "password": body.password},
                )
        except httpx.HTTPError as exc:
            raise HTTPException(status_code=502, detail=f"provui unreachable: {exc}") from None
        if resp.status_code == 401:
            raise HTTPException(status_code=401, detail="invalid username or password")
        if not (200 <= resp.status_code < 300):
            raise HTTPException(status_code=502, detail=f"provui authentication error (HTTP {resp.status_code})")
        try:
            data = resp.json()
        except ValueError:
            raise HTTPException(status_code=502, detail="provui returned a non-JSON authentication response") from None
        token = data.get("access_token") if isinstance(data, dict) else None
        if not isinstance(token, str) or not token:
            raise HTTPException(status_code=502, detail="provui did not return an access_token")
        return {
            "access_token": token,
            "token_type": data.get("token_type", "bearer"),
            "expires_in": data.get("expires_in"),
            "principal": data.get("principal"),
        }

    @web_app.post("/api/check", status_code=201)
    async def check_benefits(
        body: CheckRequest,
        request: Request,
        credentials: HTTPAuthorizationCredentials | None = Depends(_BEARER),
    ) -> dict[str, Any]:
        """Submit a staging benefits run via provclient, verify its committed bundle and return the result."""
        del request
        token = _require_bearer(credentials)
        session_id = (
            _validate_safe_id(body.session_id, "session_id")
            if body.session_id is not None
            else f"nav-{secrets.token_hex(6)}"
        )
        if body.parent_run is not None:
            _validate_safe_id(body.parent_run, "parent_run")
        run_payload = _build_run_payload(body, session_id=session_id)
        recorded_steps: list[dict[str, Any]] = []

        def _capture_step(ev: StreamEvent) -> None:
            """Collect recorded workflow and brokered MCP tool_called steps from the SSE stream."""
            if ev.type == "event" and ev.data.get("event") == "tool_called":
                data = ev.data.get("data") if isinstance(ev.data.get("data"), dict) else {}
                tool_name = data.get("tool")
                if isinstance(tool_name, str) and tool_name:
                    srv_name = data.get("server_name") or data.get("server")
                    conf = ev.data.get("confidence") or ("observed" if srv_name else "parsed")
                    recorded_steps.append(
                        {
                            "tool": tool_name,
                            "seq": ev.data.get("seq"),
                            "confidence": conf,
                            "server": srv_name,
                        }
                    )

        async with _client(token=token) as client:
            try:
                completion = await client.submit_and_wait(
                    run_payload,
                    level="bodies",
                    on_event=_capture_step,
                    fetch_artifact="response.json",
                )
                if completion.run_id is None:  # pragma: no cover - completed runs always carry run_id
                    raise ExecutionError("completed execution did not return a run_id", status="incomplete")
                verification = await client.verify_run(completion.run_id, require_bundle=True)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
            except ProvclientError as exc:
                raise _http_error_from_provclient(exc) from None

        is_v2 = body.arch_mode == "v2"
        return {
            "status": completion.status,
            "arch_mode": body.arch_mode,
            "run_id": completion.run_id,
            "execution_id": completion.execution_id,
            "session_id": session_id,
            "parent_run": body.parent_run,
            "app_uri": APP_V2_URI if is_v2 else APP_URI,
            "code_pkg": CODE_PKG_V2_URI if is_v2 else WORKFLOW_MODEL,
            "experiment_uri": body.experiment or EXPERIMENT_URI,
            "provui_run_url": f"{web_app.state.provui_url}/runs/{quote(completion.run_id, safe='')}",
            "verified": verification.ok,
            "verification_problems": list(verification.problems),
            "pinned_bundle": verification.pinned,
            "artifacts": list(completion.artifacts),
            "steps": recorded_steps,
            "output": completion.output,
        }

    @web_app.get("/api/sessions/{session_id}/runs")
    async def session_runs(
        session_id: str,
        credentials: HTTPAuthorizationCredentials | None = Depends(_BEARER),
    ) -> dict[str, Any]:
        """List chronological MahaCata runs recorded for session_id."""
        token = _require_bearer(credentials)
        async with _client(token=token) as client:
            try:
                runs = await client.list_session_runs(session_id)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
            except ProvclientError as exc:
                raise _http_error_from_provclient(exc) from None
        return {"session_id": session_id, "runs": runs}

    return web_app


app = create_app()
