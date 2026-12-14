import asyncio
import logging
import os
import secrets
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Request, UploadFile
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pandas import DataFrame
from starlette.concurrency import run_in_threadpool
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.ci360 import Ci360Client, Ci360Error
from app.config import TenantConfig, load_tenants
from app.models import (
    CreateAudience,
    OperationResult,
    PublicTenant,
    ReplaceAudience,
    Schema,
    TenantSelection,
)
from app.processing import (
    ACCEPTED_EXTENSIONS,
    MAX_FILE_SIZE,
    DataValidationError,
    apply_existing_schema,
    infer_schema,
    load_file,
    matches,
    preview,
    transform,
)
from app.sessions import Session, SessionStore

logger = logging.getLogger(__name__)
STATIC_DIR = Path(__file__).parent / "static"
SESSION_HEADER = "X-Session-Token"


def get_session(request: Request) -> Iterator[Session]:
    store: SessionStore = request.app.state.sessions
    token = request.headers.get(SESSION_HEADER)
    with store.lock:
        session = store.get(token)
        if session is None:
            raise HTTPException(401, "Session expired. Reload the application.")
        session.lock.acquire()
    try:
        yield session
    finally:
        session.lock.release()


SessionDependency = Annotated[Session, Depends(get_session)]


def tenant_client(tenant_key: str, request: Request, session: SessionDependency) -> Ci360Client:
    if tenant_key != session.tenant_key:
        raise HTTPException(409, "Tenant changed. Select the tenant and upload the file again.")
    clients: dict[str, Ci360Client] = request.app.state.clients
    if tenant_key not in clients:
        raise HTTPException(404, "Unknown tenant profile.")
    return clients[tenant_key]


ClientDependency = Annotated[Ci360Client, Depends(tenant_client)]


def current_upload(
    session: SessionDependency,
    upload_id: Annotated[str, Header(alias="X-Upload-ID")],
) -> Session:
    if session.upload_id is None or session.upload_id != upload_id:
        raise HTTPException(409, "Upload changed or was removed. Upload and review the file again.")
    return session


UploadSessionDependency = Annotated[Session, Depends(current_upload)]


class RequestLimits:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        is_api = scope["path"].startswith("/api/")

        async def no_cache_send(message: Message) -> None:
            if message["type"] == "http.response.start":
                # no-store for API responses; no-cache forces revalidation of static
                # assets so browsers never run a stale app.js against a newer backend.
                cache = b"no-store" if is_api else b"no-cache"
                message["headers"] = [*message["headers"], (b"cache-control", cache)]
            await send(message)

        headers = dict(scope["headers"])
        if (
            is_api
            and scope["method"] not in ("GET", "HEAD", "OPTIONS")
            and headers.get(b"x-requested-with") != b"audience-loader"
        ):
            await JSONResponse({"error": "Missing same-origin request header."}, status_code=403)(
                scope, receive, no_cache_send
            )
            return
        total = 0
        maximum = MAX_FILE_SIZE + 65536 if scope["path"].endswith("/upload") else 1024 * 1024
        length = headers.get(b"content-length")
        if length is not None:
            try:
                too_large = int(length) > maximum
            except ValueError:
                await JSONResponse({"error": "Invalid Content-Length."}, status_code=400)(
                    scope, receive, no_cache_send
                )
                return
            if too_large:
                await JSONResponse({"error": "Request exceeds the upload limit."}, status_code=413)(
                    scope, receive, no_cache_send
                )
                return

        async def limited_receive() -> Message:
            nonlocal total
            message = await receive()
            total += len(message.get("body", b""))
            if total > maximum:
                raise HTTPException(413, "Request exceeds the upload limit.")
            return message

        await self.app(scope, limited_receive, no_cache_send)


class PartialSubmissionError(RuntimeError):
    def __init__(self, audience_id: str) -> None:
        self.audience_id = audience_id
        super().__init__(
            "Audience was created, but its upload could not be confirmed. "
            "Check CI360 before starting another operation."
        )


def create_app(
    tenant_directory: Path | None = None,
    client_factory: Callable[[TenantConfig], Ci360Client] = Ci360Client,
) -> FastAPI:
    directory = tenant_directory or Path(os.environ.get("TENANT_CONFIG_DIR", "tenants"))

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        tenants = load_tenants(directory)
        app.state.tenants = tenants
        app.state.clients = {key: client_factory(config) for key, config in tenants.items()}
        with TemporaryDirectory(prefix="ci360-audience-loader-") as root:
            store = SessionStore(Path(root))
            app.state.sessions = store

            async def cleanup() -> None:
                while True:
                    await asyncio.sleep(60)
                    await run_in_threadpool(store.prune)

            task = asyncio.create_task(cleanup())
            try:
                yield
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

    app = FastAPI(title="CI360 Audience Loader", version="1.0.0", lifespan=lifespan)
    app.add_middleware(RequestLimits)

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, error: HTTPException) -> JSONResponse:
        return JSONResponse({"error": error.detail}, status_code=error.status_code)

    @app.exception_handler(RequestValidationError)
    async def request_error(request: Request, error: RequestValidationError) -> JSONResponse:
        fields = [".".join(map(str, item["loc"])) for item in error.errors()]
        return JSONResponse({"error": "Invalid request fields: " + ", ".join(fields)}, status_code=422)

    @app.exception_handler(DataValidationError)
    async def data_error(request: Request, error: DataValidationError) -> JSONResponse:
        return JSONResponse({"error": str(error), "validation_errors": error.errors}, status_code=422)

    @app.exception_handler(ValueError)
    async def value_error(request: Request, error: ValueError) -> JSONResponse:
        return JSONResponse({"error": str(error)}, status_code=422)

    @app.exception_handler(Ci360Error)
    async def upstream_error(request: Request, error: Ci360Error) -> JSONResponse:
        logger.warning("CI360 tenant %s: %s", request.path_params.get("tenant_key", "unknown"), error)
        return JSONResponse({"error": str(error)}, status_code=502)

    @app.exception_handler(PartialSubmissionError)
    async def partial_error(request: Request, error: PartialSubmissionError) -> JSONResponse:
        logger.warning("Audience created but import could not be confirmed")
        return JSONResponse({"error": str(error), "audience_id": error.audience_id}, status_code=502)

    @app.exception_handler(Exception)
    async def unexpected_error(request: Request, error: Exception) -> JSONResponse:
        logger.error("Unexpected backend failure (%s)", type(error).__name__)
        return JSONResponse({"error": "Unexpected server error. Check server logs."}, status_code=500)

    def source(session: Session) -> DataFrame:
        if session.upload_path is None or session.filename is None or not session.upload_path.is_file():
            raise HTTPException(409, "Uploaded file is unavailable. Upload and review it again.")
        return load_file(session.upload_path, session.filename)

    def allow_submission(session: Session) -> None:
        if session.submission_attempted:
            raise HTTPException(
                409,
                "An import was already attempted for this upload. "
                "Check CI360 before uploading a new file; do not retry blindly.",
            )

    @app.get("/api/tenants", response_model=list[PublicTenant])
    def list_tenants(request: Request) -> list[PublicTenant]:
        tenants: dict[str, TenantConfig] = request.app.state.tenants
        return [tenant.public() for tenant in tenants.values()]

    @app.post("/api/session", status_code=201)
    def start_session(request: Request) -> dict[str, str | None]:
        store: SessionStore = request.app.state.sessions
        token = request.headers.get(SESSION_HEADER)
        session = store.get(token)
        if session is not None and token is not None:
            return {"session_token": token, "tenant_key": session.tenant_key}
        token, _ = store.create()
        return {"session_token": token, "tenant_key": None}

    @app.post("/api/session/tenant")
    def select_tenant(
        body: TenantSelection,
        request: Request,
        session: SessionDependency,
    ) -> dict[str, str]:
        if body.tenant_key not in request.app.state.tenants:
            raise HTTPException(404, "Unknown tenant profile.")
        session.clear_upload()
        session.status_refs.clear()
        session.tenant_key = body.tenant_key
        return {"tenant_key": body.tenant_key}

    @app.get("/api/tenants/{tenant_key}/audiences")
    def list_audiences(client: ClientDependency, refresh: bool = False) -> list[dict[str, object]]:
        return [audience.model_dump() for audience in client.audiences(refresh)]

    @app.post("/api/tenants/{tenant_key}/upload")
    def upload(
        file: UploadFile,
        session: SessionDependency,
        client: ClientDependency,
    ) -> dict[str, object]:
        filename = Path((file.filename or "").replace("\\", "/")).name
        if Path(filename).suffix.lower() not in ACCEPTED_EXTENSIONS:
            raise ValueError("Choose an XLSX, CSV, TXT, DAT, or TAB file.")
        path = session.directory / secrets.token_hex(16)
        size = 0
        try:
            with path.open("xb") as target:
                path.chmod(0o600)
                while chunk := file.file.read(1024 * 1024):
                    size += len(chunk)
                    if size > MAX_FILE_SIZE:
                        raise HTTPException(413, "Files must be no larger than 100 MB.")
                    target.write(chunk)
            frame = load_file(path, filename)
            schema = infer_schema(frame)
            result = preview(frame, schema)
            result.update(
                {
                    "filename": filename,
                    "file_size": size,
                    "audience_matches": matches(frame, client.audiences()),
                }
            )
            session.clear_upload()
            session.upload_path, session.filename = path, filename
            session.upload_id = secrets.token_urlsafe(24)
            result["upload_id"] = session.upload_id
            return result
        finally:
            file.file.close()
            if session.upload_path != path:
                path.unlink(missing_ok=True)

    @app.post("/api/tenants/{tenant_key}/schema")
    def apply_schema(
        body: Schema,
        session: UploadSessionDependency,
        client: ClientDependency,
    ) -> dict[str, object]:
        session.clear_schema()
        members = transform(source(session), body)
        session.schema = body
        return preview(members, body)

    @app.post("/api/tenants/{tenant_key}/audiences/{audience_id}/schema")
    def apply_existing(
        audience_id: str,
        session: UploadSessionDependency,
        client: ClientDependency,
    ) -> dict[str, object]:
        session.clear_schema()
        audience = client.audience(audience_id)
        frame = source(session)
        members, schema = apply_existing_schema(frame, audience)
        session.schema, session.audience = schema, audience
        response = preview(members, schema)
        response["excluded_columns"] = [
            name for name in frame.columns
            if name.casefold() not in {column.column_name.casefold() for column in schema.columns}
        ]
        return response

    @app.post("/api/tenants/{tenant_key}/audiences", response_model=OperationResult)
    def create_audience(
        body: CreateAudience,
        session: UploadSessionDependency,
        client: ClientDependency,
    ) -> OperationResult:
        allow_submission(session)
        if session.schema is None or session.audience is not None:
            raise HTTPException(409, "Apply a new-audience schema first.")
        name = body.audience_name.strip()
        if not name:
            raise ValueError("Audience name is required.")
        members = transform(source(session), session.schema)
        session.submission_attempted = True
        audience_id = client.create(name, body.audience_description.strip(), session.schema)
        try:
            history_id = client.upload(audience_id, members)
        except Ci360Error:
            raise PartialSubmissionError(audience_id) from None
        session.status_refs.add((audience_id, history_id))
        return OperationResult(
            audience_id=audience_id,
            audience_name=name,
            member_count=len(members),
            status_ref={"audienceId": audience_id, "historyId": history_id},
        )

    @app.put("/api/tenants/{tenant_key}/audiences/{audience_id}/data", response_model=OperationResult)
    def replace_audience(
        audience_id: str,
        body: ReplaceAudience,
        session: UploadSessionDependency,
        client: ClientDependency,
    ) -> OperationResult:
        allow_submission(session)
        if session.audience is None or session.audience.audienceId != audience_id:
            raise HTTPException(409, "Apply this audience's schema first.")
        audience = client.audience(audience_id)
        if audience.model_dump() != session.audience.model_dump():
            session.clear_schema()
            raise HTTPException(409, "Audience definition changed. Apply its schema again.")
        members, _ = apply_existing_schema(source(session), audience)
        session.submission_attempted = True
        history_id = client.upload(audience_id, members)
        session.status_refs.add((audience_id, history_id))
        return OperationResult(
            audience_id=audience_id,
            audience_name=audience.name,
            member_count=len(members),
            status_ref={"audienceId": audience_id, "historyId": history_id},
        )

    @app.get("/api/tenants/{tenant_key}/audiences/{audience_id}/history/{history_id}")
    def audience_status(
        audience_id: str,
        history_id: str,
        session: SessionDependency,
        client: ClientDependency,
    ) -> dict[str, object]:
        if (audience_id, history_id) not in session.status_refs:
            raise HTTPException(404, "Import status does not belong to this session and tenant.")
        return client.status(audience_id, history_id)

    @app.get("/", include_in_schema=False)
    def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "app.html")

    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    return app


app = create_app()
