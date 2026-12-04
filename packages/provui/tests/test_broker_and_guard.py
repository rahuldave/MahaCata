"""Tests for PermissionBroker, AllowAllBroker, @require and startup route guards."""

from __future__ import annotations

import json
import logging

import httpx
import pytest
from fastapi import APIRouter, Depends, FastAPI, Request

from provcat import Catalog
from provrun.access import Grant, RunScope, StubBroker
from provrun.spec import RunSettings
from provui import (
    CATALOG_ACTIONS,
    ROLES,
    ActionRequest,
    AllowAllBroker,
    PasswordFileAuthProvider,
    PermissionBroker,
    PermissionSummary,
    Principal,
    RouteGuardError,
    add_user,
    api_router,
    create_app,
    current_grant,
    current_principal,
    from_literal,
    from_path,
    from_query,
    require,
    scope_from_query,
    verify_route_guards,
)

SECRET = "broker-test-secret-0123456789abcdef"


def _provider(tmp_path):
    users = tmp_path / "users.yaml"
    add_user(
        users,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice",
        org="acme",
        roles=["researcher"],
        password="secret",
    )
    return PasswordFileAuthProvider(users, SECRET)


def test_allow_all_broker_decide_permissions_and_for_run(tmp_path, caplog):
    principal = Principal(
        id="alice", actor="alice@example.com", display_name="Alice", org="acme", roles=("researcher",)
    )
    logger = logging.getLogger("provui.audit.test")
    broker = AllowAllBroker(audit_logger=logger)

    with caplog.at_level(logging.INFO, logger="provui.audit.test"):
        grant = broker.decide_action(
            ActionRequest(
                principal=principal,
                action="catalog.write",
                resource="data://acme/risk/dev/q.csv",
                scope={"org": "acme", "env": "dev"},
            )
        )
    assert grant.granted and grant.policy == "allow_all" and grant.id.startswith("grant-")
    payload = json.loads(caplog.records[-1].message)
    assert payload["principal"] == "alice" and payload["grant_id"] == grant.id

    writable = broker.effective_permissions("data://acme/risk/dev/q.csv", ROLES, read_only=False)
    assert len(writable) == len(ROLES) * len(CATALOG_ACTIONS)
    assert all(item.decision == "grant" and item.policy == "allow_all" for item in writable)
    assert writable[0].as_dict()["policy"] == "allow_all"

    readonly = broker.effective_permissions("github://org/repo/file.py", ["researcher"], read_only=True)
    by_action = {item.action: item for item in readonly}
    assert by_action["catalog.read"].decision == "grant"
    assert by_action["catalog.write"].decision == "deny" and by_action["catalog.write"].policy == "store_driver"
    assert by_action["catalog.delete"].decision == "deny"

    cat = Catalog({}, cache_root=tmp_path / "cache")
    settings = RunSettings(org="acme", domain="risk", env="dev", actor="alice@example.com")
    run_broker = broker.for_run(principal, settings, cat, allow=["data://acme/risk/dev/a.csv"])
    assert isinstance(run_broker, StubBroker)
    scope = RunScope(run_id="r1", org="acme", domain="risk", env="dev", actor="alice@example.com")
    assert run_broker.decide(scope, "data://acme/risk/dev/a.csv", "mounted_snapshot", "test").granted
    assert not run_broker.decide(scope, "data://acme/risk/dev/other.csv", "mounted_snapshot", "test").granted


class _DenyDeleteBroker(PermissionBroker):
    """Test broker that denies catalog.delete while granting other actions."""

    name = "deny_delete"

    def __init__(self):
        self.seen: list[ActionRequest] = []

    def decide_action(self, req: ActionRequest) -> Grant:
        self.seen.append(req)
        if req.action == "catalog.delete":
            return Grant(
                id="grant-deny-01",
                uri=req.resource,
                mode=req.mode or req.action,
                decision="deny",
                reason="delete is disabled by test policy",
                expires_at=None,
                policy="test_policy",
            )
        return Grant(
            id="grant-ok-01",
            uri=req.resource,
            mode=req.mode or req.action,
            decision="grant",
            reason="allowed",
            expires_at=None,
            policy="test_policy",
        )

    def effective_permissions(self, resource, roles, *, read_only=False) -> list[PermissionSummary]:
        return []


@pytest.mark.anyio
async def test_require_decorator_extractors_403_payload_and_openapi(tmp_path):
    provider = _provider(tmp_path)
    broker = _DenyDeleteBroker()
    extra = api_router(tags=["test"])

    @extra.delete("/catalog/elements")
    @require("catalog.delete", resource=from_query("uri"), scope=scope_from_query("org", "env"))
    async def delete_elem(
        uri: str,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, str]:
        return {"uri": uri, "actor": principal.actor, "grant": grant.id}

    @extra.get("/items/{item_id}")
    @require("catalog.read", resource=from_path("item_id"), scope=scope_from_query())
    async def get_item(
        item_id: str,
        principal: Principal = Depends(current_principal),
        grant: Grant = Depends(current_grant),
    ) -> dict[str, str]:
        return {"item": item_id, "actor": principal.actor, "grant": grant.id}

    @extra.get("/literal")
    @require("policy.read", resource=from_literal("const-res"))
    async def get_literal(grant: Grant = Depends(current_grant)) -> dict[str, str]:
        return {"grant": grant.id}

    app = create_app(auth_provider=provider, broker=broker, extra_routers=[extra])
    # OpenAPI schema keeps normal query/path parameters intact without leaking guard internals.
    schema = app.openapi()
    delete_params = [p["name"] for p in schema["paths"]["/api/v1/catalog/elements"]["delete"]["parameters"]]
    assert delete_params == ["uri"]

    token = provider.issue_bearer_token(
        Principal(id="alice", actor="alice@example.com", display_name="Alice", org="acme", roles=("researcher",))
    )
    headers = {"Authorization": f"Bearer {token}"}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/api/v1/items/abc")).status_code == 401

        ok = await client.get("/api/v1/items/abc?org=acme&env=dev", headers=headers)
        assert ok.status_code == 200 and ok.json() == {
            "item": "abc",
            "actor": "alice@example.com",
            "grant": "grant-ok-01",
        }
        assert broker.seen[-1].resource == "abc"
        assert broker.seen[-1].scope == {"org": "acme", "env": "dev"}

        lit = await client.get("/api/v1/literal", headers=headers)
        assert lit.status_code == 200 and broker.seen[-1].resource == "const-res"

        denied = await client.delete("/api/v1/catalog/elements?uri=data://acme/r/dev/x&org=acme", headers=headers)
        assert denied.status_code == 403
        assert denied.json() == {
            "detail": "delete is disabled by test policy",
            "grant_id": "grant-deny-01",
            "policy": "test_policy",
        }
        assert broker.seen[-1].resource == "data://acme/r/dev/x"
        assert broker.seen[-1].scope == {"org": "acme"}


def test_verify_route_guards_rejects_unprotected_and_plain_router_routes(tmp_path):
    provider = _provider(tmp_path)

    # 1. Missing @require on GuardedAPIRoute under /api/v1 fails startup.
    missing = api_router()

    @missing.get("/oops")
    async def oops() -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises(RouteGuardError, match="/api/v1/oops"):
        create_app(auth_provider=provider, extra_routers=[missing])

    # 2. @require attached to a plain APIRouter (not GuardedAPIRoute) also fails startup.
    plain = APIRouter(prefix="/api/v1")

    @plain.get("/bypassed")
    @require("policy.read", resource="x")
    async def bypassed() -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises(RouteGuardError, match="/api/v1/bypassed"):
        create_app(auth_provider=provider, extra_routers=[plain])

    # 3. Reversed decorator order (@require ABOVE @router.get) fails startup.
    reversed_router = api_router()

    @require("policy.read", resource="x")
    @reversed_router.get("/reversed")
    async def reversed_ep() -> dict[str, bool]:
        return {"ok": True}

    with pytest.raises(RouteGuardError, match="/api/v1/reversed"):
        create_app(auth_provider=provider, extra_routers=[reversed_router])

    # 4. Mounts under or overlapping /api/v1 (root, parameterized, trailing-segment and router-prefixed) fail startup.
    for mount_path in ("/api/v1/sub", "/api", "/", "/{prefix}", "/api/{ver}", "/api/{ver}/sub", "/{a}/{b}/sub"):
        mount_app = FastAPI()
        mount_app.mount(mount_path, FastAPI())
        with pytest.raises(RouteGuardError, match="MOUNT"):
            verify_route_guards(mount_app)

    prefixed = APIRouter()
    prefixed.mount("/v{num}", FastAPI())
    prefixed_app = FastAPI()
    prefixed_app.include_router(prefixed, prefix="/api")
    with pytest.raises(RouteGuardError, match="MOUNT /api/v"):
        verify_route_guards(prefixed_app)

    # 5. Parameterized HTTP routes, catch-all routes, Host mounts and WebSockets overlapping /api/v1 fail startup.
    param_app = FastAPI()

    @param_app.get("/api/{ver}/secret")
    async def param_api(ver: str) -> dict[str, str]:
        return {"ver": ver}

    with pytest.raises(RouteGuardError, match="/api/\\{ver\\}/secret"):
        verify_route_guards(param_app)

    catchall_app = FastAPI()

    @catchall_app.post("/{rest:path}")
    async def catchall(rest: str) -> dict[str, str]:
        return {"rest": rest}

    with pytest.raises(RouteGuardError, match="/\\{rest:path\\}"):
        verify_route_guards(catchall_app)

    host_app = FastAPI()
    host_app.host("api.example.com", FastAPI())
    with pytest.raises(RouteGuardError, match="HOST"):
        verify_route_guards(host_app)

    ws_app = FastAPI()

    @ws_app.websocket("/api/{ver}/stream")
    async def ws_api(ws, ver: str) -> None:
        await ws.close()

    with pytest.raises(RouteGuardError, match="WS /api/\\{ver\\}/stream"):
        verify_route_guards(ws_app)

    # 6. FastAPI .frontend() routes overlapping /api/v1 fail startup, while /static is allowed.
    fe_dir = tmp_path / "fe"
    fe_dir.mkdir()
    (fe_dir / "index.html").write_text("hi", encoding="utf-8")
    for fe_path in ("/api/v1", "/"):
        fe_app = FastAPI()
        fe_app.frontend(fe_path, directory=fe_dir)
        with pytest.raises(RouteGuardError, match="FRONTEND"):
            verify_route_guards(fe_app)

    fe_router = APIRouter()
    fe_router.frontend("/v1", directory=fe_dir)
    fe_prefixed_app = FastAPI()
    fe_prefixed_app.include_router(fe_router, prefix="/api")
    with pytest.raises(RouteGuardError, match="FRONTEND /api/v1"):
        verify_route_guards(fe_prefixed_app)

    # 7. Direct call to verify_route_guards ignores non-/api/v1 routes, websockets, mounts and frontends.
    bare = FastAPI()

    @bare.get("/public")
    async def pub() -> dict[str, bool]:
        return {"ok": True}

    @bare.websocket("/ws-public")
    async def ws_pub(ws) -> None:
        await ws.close()

    bare.mount("/sub", FastAPI())
    bare.frontend("/static", directory=fe_dir)
    verify_route_guards(bare)


@pytest.mark.anyio
async def test_current_principal_and_grant_fail_without_guard_state():
    bare = FastAPI()

    @bare.get("/need-principal")
    async def need_p(p: Principal = Depends(current_principal)) -> dict[str, str]:
        return {"id": p.id}

    @bare.get("/need-grant")
    async def need_g(request: Request, g: Grant = Depends(current_grant)) -> dict[str, str]:
        return {"id": g.id}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=bare), base_url="http://test") as client:
        assert (await client.get("/need-principal")).status_code == 401
        assert (await client.get("/need-grant")).status_code == 403
