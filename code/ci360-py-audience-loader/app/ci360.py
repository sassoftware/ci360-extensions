from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from threading import RLock
from time import monotonic
from typing import TypeAlias
from urllib.parse import quote, urlsplit

import jwt
import pandas as pd
import requests
from pydantic import ValidationError

from app.config import TenantConfig
from app.models import Audience, Schema
from app.processing import CI360_TYPES

JsonObject: TypeAlias = dict[str, object]
TIMEOUT = (10, 60)
COMPLETED = {
    "FILE_PROCESSED",
    "IDENTITY_RESOLUTION_COMPLETED",
    "COMPLETE",
    "COMPLETED",
    "ACTIVE",
    "READY",
    "SUCCESS",
}
PROCESSING = {
    "FILE_SUBMITTED",
    "FILE_PROCESSING",
    "IDENTITY_RESOLUTION_SUBMITTED",
    "IDENTITY_RESOLUTION_STARTED",
}
FAILED = {"FAILED", "CANCELLED", "CANCELED_BY_USER", "PAUSED_BY_SYSTEM"}


class Ci360Error(RuntimeError):
    pass


def required_text(payload: JsonObject, key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise Ci360Error(f"CI360 response is missing {key}.")
    return value


class Ci360Client:
    def __init__(self, config: TenantConfig) -> None:
        self.config = config
        self.base_url = str(config.gateway_url).rstrip("/")
        self._token: str | None = None
        self._token_expires = 0.0
        self._lock = RLock()
        self._audience_lock = RLock()
        self._audiences: list[Audience] | None = None

    def _send(
        self,
        method: str,
        url: str,
        *,
        operation: str,
        headers: dict[str, str] | None = None,
        params: dict[str, str | int] | None = None,
        data: bytes | dict[str, str] | None = None,
        json: JsonObject | None = None,
    ) -> requests.Response:
        # Do not log request exceptions: they may contain credentials or signed URLs.
        try:
            response = requests.request(
                method,
                url,
                timeout=TIMEOUT,
                allow_redirects=False,
                headers=headers,
                params=params,
                data=data,
                json=json,
            )
        except requests.RequestException:
            raise Ci360Error(
                f"CI360 {operation} failed or timed out. Check gateway connectivity before retrying."
            ) from None
        if not 200 <= response.status_code < 300:
            hint = ""
            if operation == "authentication" or (
                operation != "CSV transfer" and response.status_code in (401, 403)
            ):
                hint = " Check that the gateway host and access-point credentials belong to the same tenant."
            raise Ci360Error(f"CI360 {operation} failed (HTTP {response.status_code}).{hint}")
        return response

    @staticmethod
    def _json(response: requests.Response, operation: str) -> JsonObject:
        try:
            payload = response.json()
        except requests.exceptions.JSONDecodeError:
            raise Ci360Error(f"CI360 {operation} returned an invalid JSON response.") from None
        if not isinstance(payload, dict):
            raise Ci360Error(f"CI360 {operation} returned an invalid response object.")
        return payload

    def _auth(self) -> dict[str, str]:
        with self._lock:
            if self._token is not None and monotonic() < self._token_expires:
                return {"Authorization": f"Bearer {self._token}"}
            secret = b64encode(self.config.client_secret.get_secret_value().encode())
            static_token = jwt.encode({"clientID": self.config.tenant_id}, secret, algorithm="HS256")
            api_user, api_secret = self.config.api_user, self.config.api_secret
            response = self._send(
                "POST",
                f"{self.base_url}/token",
                operation="authentication",
                headers={"Authorization": f"Bearer {static_token}"},
                data={
                    "grant_type": "password",
                    "username": api_user.get_secret_value(),
                    "password": api_secret.get_secret_value(),
                },
            )
            payload = self._json(response, "authentication")
            token = required_text(payload, "access_token")
            expires_in = payload.get("expires_in")
            if isinstance(expires_in, (int, float)) and expires_in > 30:
                self._token = token
                self._token_expires = monotonic() + expires_in - 30
            return {"Authorization": f"Bearer {token}"}

    def _request(
        self,
        method: str,
        path: str,
        *,
        operation: str,
        params: dict[str, str | int] | None = None,
        json: JsonObject | None = None,
    ) -> JsonObject:
        return self._json(
            self._send(
                method,
                f"{self.base_url}/marketingAudience{path}",
                operation=operation,
                headers=self._auth(),
                params=params,
                json=json,
            ),
            operation,
        )

    def audience(self, audience_id: str) -> Audience:
        payload = self._request(
            "GET", f"/audiences/{quote(audience_id, safe='')}", operation="audience definition loading"
        )
        try:
            audience = Audience.model_validate(payload)
        except ValidationError:
            raise Ci360Error("CI360 returned an invalid audience definition.") from None
        if audience.audienceId != audience_id:
            raise Ci360Error("CI360 returned a different audience than requested.")
        return audience

    def audiences(self, refresh: bool = False) -> list[Audience]:
        with self._audience_lock:
            if self._audiences is not None and not refresh:
                return list(self._audiences)
            cached = {audience.audienceId: audience for audience in self._audiences or []}
            summaries: dict[str, JsonObject] = {}
            start = 0
            while True:
                payload = self._request(
                    "GET",
                    "/audiences",
                    operation="audience listing",
                    params={
                        "limit": 100,
                        "start": start,
                        "audienceType": "upload",
                    },
                )
                items = payload.get("items")
                if not isinstance(items, list):
                    raise Ci360Error("CI360 audience list is missing items.")
                if not items:
                    break
                for item in items:
                    if not isinstance(item, dict):
                        raise Ci360Error("CI360 returned an invalid audience list entry.")
                    audience_id = required_text(item, "audienceId")
                    if audience_id in summaries:
                        raise Ci360Error("CI360 audience pagination repeated an audience.")
                    summaries[audience_id] = item
                start += len(items)
                count = payload.get("count")
                if isinstance(count, int) and start >= count:
                    break
            to_fetch = [
                audience_id
                for audience_id, item in summaries.items()
                if audience_id not in cached
                or not item.get("modifiedTimestamp")
                or cached[audience_id].modifiedTimestamp != item["modifiedTimestamp"]
            ]
            fetched: dict[str, Audience] = {}
            if to_fetch:
                with ThreadPoolExecutor(max_workers=min(8, len(to_fetch))) as executor:
                    fetched = {
                        audience.audienceId: audience for audience in executor.map(self.audience, to_fetch)
                    }
            results = [
                fetched[audience_id] if audience_id in fetched else cached[audience_id]
                for audience_id in summaries
            ]
            results = [audience for audience in results if audience.audienceType == "upload"]
            # Replace only after every page and definition has been fetched successfully.
            self._audiences = results
            return list(results)

    def create(self, name: str, description: str, schema: Schema) -> str:
        payload: JsonObject = {
            "name": name,
            "description": description,
            "iconName": "CsvFile",
            "expiration": 60,
            "identityType": schema.identity_type,
            "identityColumnName": schema.identity_column,
            "dataItems": [
                {
                    "name": column.column_name,
                    "label": column.column_name,
                    "columnNumber": index + 1,
                    "dataType": CI360_TYPES[column.data_type],
                    "identifiableInformation": column.is_email
                    or column.is_phone
                    or column.column_name == schema.identity_column,
                }
                for index, column in enumerate(schema.columns)
            ],
        }
        for column in schema.columns:
            if column.is_email:
                payload["emailColumnName"] = column.column_name
            if column.is_phone:
                payload["smsColumnName"] = column.column_name
        response = self._request("POST", "/audiences", operation="audience creation", json=payload)
        with self._audience_lock:
            self._audiences = None
        return required_text(response, "audienceId")

    def upload(self, audience_id: str, members: pd.DataFrame) -> str:
        location = self._request(
            "POST", "/audiences/fileTransferLocation", operation="upload location creation"
        )
        signed_url = required_text(location, "signedURL")
        parsed = urlsplit(signed_url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
            raise Ci360Error("CI360 returned an invalid HTTPS upload location.")
        # httpMethod in the location object describes the POST that created it,
        # not the transfer method. The documented --upload-file transfer is PUT.
        self._send(
            "PUT",
            signed_url,
            operation="CSV transfer",
            data=members.to_csv(index=False).encode("utf-8"),
            headers={"Content-Type": "text/csv"},
        )
        response = self._request(
            "PUT",
            f"/audiences/{quote(audience_id, safe='')}/data",
            operation="import submission",
            json={
                "name": "audience_data",
                "audienceId": audience_id,
                "fileLocation": signed_url,
                "headerRowIncluded": True,
            },
        )
        return required_text(response, "historyId")

    def status(self, audience_id: str, history_id: str) -> JsonObject:
        history = self._request(
            "GET",
            f"/audiences/{quote(audience_id, safe='')}/history/{quote(history_id, safe='')}",
            operation="import status check",
        )
        raw_status = required_text(history, "status").upper()
        if raw_status in COMPLETED:
            normalized = "completed"
        elif raw_status in PROCESSING:
            normalized = "processing"
        elif raw_status in FAILED:
            normalized = "failed"
        else:
            raise Ci360Error("CI360 returned an unrecognized processing status.")
        return {
            "normalized_processing_status": normalized,
            "ci360_processing_status": raw_status,
            "member_count": history.get("audienceSize"),
            "message": "CI360 could not process the uploaded file." if normalized == "failed" else None,
        }
