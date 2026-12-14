import csv
import io
import json
from collections.abc import Sequence
from pathlib import Path
from typing import TypedDict
from zipfile import BadZipFile, ZipFile

import pandas as pd
from openpyxl import load_workbook

from app.models import Audience, Column, DataType, Schema

MAX_FILE_SIZE = 100 * 1024 * 1024
ACCEPTED_EXTENSIONS = {".csv", ".xlsx", ".txt", ".dat", ".tab"}
CI360_TYPES: dict[DataType, str] = {
    "character": "character",
    "numerical": "numerical",
    "date": "date",
    "datetime": "datetime",
    "logical": "logical",
}
INTERNAL_TYPES: dict[str, DataType] = {value: key for key, value in CI360_TYPES.items()}
INTERNAL_TYPES["numeric"] = "numerical"


class AudienceMatch(TypedDict):
    audience_id: str
    audience_name: str
    identity_column: str
    columns: list[str]
    missing_columns: list[str]
    extra_columns: list[str]
    unsupported_reason: str | None
    match_score: int


class DataValidationError(ValueError):
    def __init__(self, errors: list[dict[str, object]]) -> None:
        self.errors = errors
        super().__init__("Fix the reported column values before continuing.")


def validate_headers(headers: Sequence[object]) -> list[str]:
    if not headers or any(not isinstance(value, str) or not value.strip() for value in headers):
        raise ValueError("Column headers must be non-blank text.")
    names = [str(value).strip() for value in headers]
    if len({name.casefold() for name in names}) != len(names):
        raise ValueError("Column headers must be unique (case-insensitive).")
    return names


def load_file(path: Path, filename: str) -> pd.DataFrame:
    extension = Path(filename).suffix.lower()
    if extension not in ACCEPTED_EXTENSIONS:
        raise ValueError("Choose an XLSX, CSV, TXT, DAT, or TAB file.")
    if not path.stat().st_size:
        raise ValueError("Uploaded file is empty.")
    if extension == ".xlsx":
        try:
            with ZipFile(path) as archive:
                if sum(item.file_size for item in archive.infolist()) > 250 * 1024 * 1024:
                    raise ValueError("Expanded XLSX content exceeds 250 MB.")
            with path.open("rb") as workbook_file:
                workbook = load_workbook(workbook_file, read_only=True, data_only=True)
                try:
                    if not workbook.worksheets:
                        raise ValueError("The uploaded workbook has no worksheets.")
                    sheet = workbook.worksheets[0]
                    headers = validate_headers(list(next(sheet.iter_rows(values_only=True), ())))
                finally:
                    workbook.close()
            frame = pd.read_excel(path, dtype=str, keep_default_na=False, engine="openpyxl")
        except (BadZipFile, KeyError) as error:
            raise ValueError("The uploaded file is not a valid XLSX workbook.") from error
    else:
        try:
            text = path.read_text(encoding="utf-8-sig")
        except UnicodeDecodeError:
            text = path.read_text(encoding="cp1252")
        sample = text[:8192]
        try:
            delimiter = csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
        except csv.Error:
            if any(separator in sample for separator in (";", "\t", "|")):
                raise ValueError("Cannot detect a consistent delimiter. Use comma-separated CSV.") from None
            delimiter = ","
        try:
            reader = csv.reader(io.StringIO(text), delimiter=delimiter, strict=True)
            headers = validate_headers(next(reader, []))
            for row in reader:
                if row and len(row) != len(headers):
                    raise ValueError(
                        f"Row ending at line {reader.line_num} has a different number of columns."
                    )
            frame = pd.read_csv(io.StringIO(text), sep=delimiter, dtype=str, keep_default_na=False)
        except (pd.errors.ParserError, pd.errors.EmptyDataError, csv.Error) as error:
            raise ValueError("The uploaded delimited file is malformed.") from error
    frame.columns = headers
    if frame.empty:
        raise ValueError("Uploaded file contains no data rows.")
    return frame


def infer_type(series: pd.Series) -> DataType:
    values = series.astype("string").str.strip()
    values = values[values.ne("")]
    if values.empty:
        return "character"
    if values.str.lower().isin({"true", "false", "yes", "no"}).all():
        return "logical"
    if values.str.match(r"[+-]?0\d+").any():
        return "character"
    numeric = pd.to_numeric(values, errors="coerce")
    if numeric.notna().all():
        return "numerical"
    if values.str.fullmatch(r"\d{4}-\d{2}-\d{2}").all():
        return "date"
    return "character"


def infer_schema(frame: pd.DataFrame) -> Schema:
    return Schema(
        columns=[
            Column(column_name=name, data_type=infer_type(frame[name]))
            for name in frame.columns
        ]
    )


def validate_schema(schema: Schema, source_columns: list[str]) -> None:
    names = [column.column_name for column in schema.columns]
    if len(names) != len(set(names)) or set(names) != set(source_columns):
        raise ValueError("Schema must contain every source column exactly once.")
    if schema.identity_column not in names:
        raise ValueError("Select the source column containing the existing identity values.")
    emails = [column for column in schema.columns if column.is_email]
    phones = [column for column in schema.columns if column.is_phone]
    if len(emails) > 1 or len(phones) > 1:
        raise ValueError("Select at most one Email column and one Phone column.")
    for column in schema.columns:
        if column.is_email and column.is_phone:
            raise ValueError("A column cannot be both Email and Phone.")
        if column.column_name == schema.identity_column:
            if column.data_type != "character" or column.is_email or column.is_phone:
                raise ValueError("The identity column must be character and distinct from Email and Phone.")
        if (column.is_email or column.is_phone) and column.data_type != "character":
            raise ValueError("Email and Phone columns must use character datatype.")


def transform(frame: pd.DataFrame, schema: Schema) -> pd.DataFrame:
    validate_schema(schema, list(frame.columns))
    result = frame.copy()
    errors: list[dict[str, object]] = []
    for column in schema.columns:
        source = frame[column.column_name].astype("string")
        nonblank = source.notna() & source.str.strip().ne("")
        invalid = pd.Series(False, index=frame.index)
        if column.data_type == "character":
            result[column.column_name] = source
        elif column.data_type == "numerical":
            converted = pd.to_numeric(source, errors="coerce")
            invalid = nonblank & (converted.isna() | converted.isin([float("inf"), float("-inf")]))
            result[column.column_name] = converted
        elif column.data_type in ("date", "datetime"):
            dates = pd.to_datetime(source, errors="coerce", format="mixed", utc=True)
            invalid = nonblank & dates.isna()
            date_format = "%Y-%m-%d" if column.data_type == "date" else "%Y-%m-%d %H:%M:%S"
            result[column.column_name] = dates.dt.strftime(date_format)
        else:
            normalized = source.str.strip().str.lower()
            booleans = {
                "true": "TRUE",
                "yes": "TRUE",
                "1": "TRUE",
                "on": "TRUE",
                "false": "FALSE",
                "no": "FALSE",
                "0": "FALSE",
                "off": "FALSE",
            }
            invalid = nonblank & ~normalized.isin(booleans)
            result[column.column_name] = normalized.map(booleans)
        if invalid.any():
            errors.append(
                {
                    "column": column.column_name,
                    "expected_type": column.data_type,
                    "count": int(invalid.sum()),
                    "examples": source[invalid].head(3).tolist(),
                }
            )
    identity = schema.identity_column
    if identity is None:
        raise ValueError("Select an identity column.")
    ids = frame[identity].astype("string")
    missing = ids.isna() | ids.str.strip().eq("")
    duplicates = ids[~missing].duplicated(keep=False)
    if missing.any():
        errors.append({"column": identity, "message": "IDs must not be blank", "count": int(missing.sum())})
    if duplicates.any():
        errors.append(
            {
                "column": identity,
                "message": "IDs must be unique",
                "count": int(duplicates.sum()),
                "examples": ids[~missing][duplicates].drop_duplicates().head(3).tolist(),
            }
        )
    if errors:
        raise DataValidationError(errors)
    return result[[column.column_name for column in schema.columns]]


def preview(frame: pd.DataFrame, schema: Schema) -> dict[str, object]:
    sample = frame.sample(n=10, random_state=0) if len(frame) > 10 else frame
    return {
        "schema": schema.model_dump(),
        "preview": json.loads(sample.to_json(orient="records", date_format="iso")),
        "preview_is_sampled": len(frame) > 10,
        "row_count": len(frame),
        "column_count": len(frame.columns),
        "validation_errors": [],
    }


def audience_schema(audience: Audience) -> Schema:
    if audience.audienceType != "upload":
        raise ValueError("Only file-upload audiences are supported.")
    identity_type = audience.identityType
    if identity_type not in ("subject_id", "customer_id", "login_id"):
        raise ValueError(f"Unsupported identity type: {identity_type}.")
    items = sorted(audience.dataItems, key=lambda item: item.columnNumber or 0)
    columns: list[Column] = []
    for item in items:
        data_type = INTERNAL_TYPES.get(item.dataType.lower())
        if data_type is None:
            raise ValueError(f"Unsupported audience datatype: {item.dataType}")
        columns.append(
            Column(
                column_name=item.name,
                data_type=data_type,
                is_email=item.name == audience.emailColumnName,
                is_phone=item.name == audience.smsColumnName,
            )
        )
    schema = Schema(
        columns=columns, identity_column=audience.identityColumnName, identity_type=identity_type
    )
    validate_schema(schema, [column.column_name for column in columns])
    return schema


def apply_existing_schema(
    frame: pd.DataFrame,
    audience: Audience,
) -> tuple[pd.DataFrame, Schema]:
    schema = audience_schema(audience)
    targets = [column.column_name for column in schema.columns]
    source_names = {name.casefold(): name for name in frame.columns}
    missing = [name for name in targets if name.casefold() not in source_names]
    if missing:
        raise ValueError(f"Missing required audience columns: {', '.join(missing)}")
    members = pd.DataFrame({name: frame[source_names[name.casefold()]] for name in targets})
    return transform(members, schema), schema


def matches(frame: pd.DataFrame, audiences: list[Audience]) -> list[AudienceMatch]:
    source_names = {name.casefold(): name for name in frame.columns}
    result: list[AudienceMatch] = []
    for audience in audiences:
        reason = None
        try:
            schema = audience_schema(audience)
        except ValueError as error:
            reason = str(error)
            schema = None
        columns = [column.column_name for column in schema.columns] if schema else []
        missing = [name for name in columns if name.casefold() not in source_names]
        target_names = {name.casefold() for name in columns}
        result.append(
            {
                "audience_id": audience.audienceId,
                "audience_name": audience.name,
                "identity_column": audience.identityColumnName,
                "columns": columns,
                "missing_columns": missing,
                "extra_columns": [name for name in frame.columns if name.casefold() not in target_names],
                "unsupported_reason": reason,
                "match_score": round(100 * (len(columns) - len(missing)) / len(columns)) if columns else 0,
            }
        )
    return sorted(result, key=lambda item: item["match_score"], reverse=True)
