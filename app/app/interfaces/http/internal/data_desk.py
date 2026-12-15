"""A delegated staff login cannot be used as a KnowFeed browser session."""

import hashlib
import secrets
from datetime import UTC, datetime
from functools import lru_cache
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Request, Response
from redis.exceptions import WatchError

from app.application.dto.data_desk import Command, DeskResult
from app.application.errors.exceptions import (
    AppException,
    ForbiddenError,
    UnauthorizedError,
)
from app.domain.security import BrowserSession
from app.domain.security.staff_policy import VERSION
from app.infrastructure.repositories.auth_user import SqlUserDirectory
from app.infrastructure.repositories.data_desk import release_revoked
from app.infrastructure.security.oidc import OidcProviderClient
from app.infrastructure.security.staff import live_staff, selected_staff
from app.infrastructure.storage.redis import get_redis
from app.interfaces.http.data_handler import operate
from app.interfaces.http.internal.host_guard import internal_host_only
from app.interfaces.http.middleware.auth import admin_auth_service as auth
from core.config import get_settings

router = APIRouter(prefix="/internal/v1", dependencies=[Depends(internal_host_only)])
PREFIX = "knowfeed:desk:staff:"
Binding = Annotated[str, Header(alias="X-Desk-Login", pattern="^[0-9a-f]{64}$")]


class Access:
    def __init__(self, token: str):
        self.token = token

    async def staff_token(self, _: str):
        return self.token


@lru_cache(maxsize=1)
def provider():
    return OidcProviderClient(get_settings(), auth.profile)


async def caller(
    authorization: Annotated[str, Header()],
    owner: Annotated[str, Header(alias="X-Desk-Owner", pattern="^[0-9a-f]{64}$")],
):
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token or " " in token or len(token) > 16384:
        raise UnauthorizedError()
    claims = await provider().verify_access_token(
        token, audience=auth.profile.client_id
    )
    settings = get_settings()
    if (
        not settings.data_desk_client
        or settings.data_desk_client != claims.get("azp")
        or settings.data_desk_client == auth.profile.client_id
        or claims.get("owner") != "sunmoon-staff"
        or claims.get("tokenType") != "access-token"
        or claims.get("isForbidden")
        or claims.get("isDeleted")
        or not isinstance(claims.get("sub"), str)
        or not isinstance(claims.get("iss"), str)
        or not secrets.compare_digest(
            owner,
            hashlib.sha256((claims["iss"] + "\0" + claims["sub"]).encode()).hexdigest(),
        )
    ):
        raise ForbiddenError()
    return claims, token


async def valid(login: BrowserSession):
    p = login.principal
    if (
        p.expires_at <= datetime.now(UTC)
        or p.app != "knowfeed"
        or p.audience != auth.profile.client_id
        or not p.actor_id
        or not p.session_epoch
        or p.policy_version != auth.profile.policy_version
        or not await SqlUserDirectory().is_active(
            actor_id=str(p.actor_id),
            issuer=p.issuer,
            subject=p.subject,
            surface="admin",
            organizations=["sunmoon-staff"],
            session_epoch=p.session_epoch,
        )
    ):
        raise UnauthorizedError()


async def change(
    binding: str, login: BrowserSession, role: str | None
) -> BrowserSession:
    key = PREFIX + binding
    updated = login.model_copy(
        update={
            "selected_job": role,
            "staff_version": VERSION if role else None,
            "csrf_token": secrets.token_urlsafe(32),
        }
    )
    try:
        async with get_redis().client.pipeline() as pipe:
            await pipe.watch(key)
            current = await pipe.get(key)
            if not current:
                raise UnauthorizedError()
            actual = BrowserSession.model_validate_json(current)
            if actual != login:
                if (
                    role is None
                    and not actual.selected_job
                    and actual.principal == login.principal
                ):
                    return actual
                raise AppException("staff_session_changed", 409)
            pipe.multi()
            pipe.set(key, updated.model_dump_json(), xx=True, keepttl=True)
            if not (await pipe.execute())[0]:
                raise UnauthorizedError()
    except WatchError:
        raise AppException("staff_session_changed", 409) from None
    return updated


async def load(key: str):
    raw = await get_redis().client.get(PREFIX + key)
    if not raw:
        raise UnauthorizedError()
    login = BrowserSession.model_validate_json(raw)
    await valid(login)
    return login


@router.post("/data-desk")
async def delegated_desk(
    request: Request,
    response: Response,
    command: Command,
    binding: Binding,
    proof: Annotated[tuple, Depends(caller)],
) -> DeskResult:
    response.headers["Cache-Control"] = "private, no-store"
    claims, token = proof
    db = get_redis().client
    key = PREFIX + binding
    if not await db.exists(key):
        initial = await auth.delegated_staff(claims)
        ttl = int((initial.principal.expires_at - datetime.now(UTC)).total_seconds())
        if ttl <= 0:
            raise UnauthorizedError()
        await db.set(key, initial.model_dump_json(), ex=ttl, nx=True)
    login = await load(binding)
    p = login.principal
    if (p.subject, p.issuer, login.staff_name) != (
        claims["sub"],
        claims["iss"],
        claims.get("name"),
    ):
        raise ForbiddenError()
    roles = await live_staff(
        login, get_settings(), authority=Access(token), session_id=binding
    )
    await release_revoked(p, roles)
    if login.selected_job and not selected_staff(login, roles).principal.roles:
        login = await change(binding, login, None)
    # The candidate directory only checks a recently connected receiver's current duty.
    await db.set(key + ":access", token, ex=90)

    async def select(role: str):
        return await change(binding, login, role)

    async def recheck(other: str):
        current = await load(other)
        active = await db.get(PREFIX + other + ":access")
        if not active:
            raise UnauthorizedError()
        if other != binding:
            await provider().verify_access_token(
                active, audience=auth.profile.client_id
            )
        now = await live_staff(
            current, get_settings(), authority=Access(active), session_id=other
        )
        return selected_staff(current, now)

    return await operate(request, command, login, roles, binding, select, recheck)


@router.delete("/data-desk", status_code=204)
async def close_desk(
    binding: Binding, proof: Annotated[tuple, Depends(caller)]
) -> Response:
    claims, _ = proof
    key = PREFIX + binding
    redis = get_redis().client
    raw = await redis.get(key)
    if raw:
        p = BrowserSession.model_validate_json(raw).principal
        if (p.subject, p.issuer) != (claims["sub"], claims["iss"]):
            raise ForbiddenError()
        await redis.delete(key, key + ":access")
    return Response(status_code=204, headers={"Cache-Control": "no-store"})
