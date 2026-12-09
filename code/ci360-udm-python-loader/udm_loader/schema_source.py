"""Select and validate the schema inputs used by the warehouse loader.

The schema JSON (downloaded sidecars, or a custom bundle) is the single
source of table definitions AND primary keys (each column's `primary_key`
flag, present from UDM schema version 20). There is no separate key catalog.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional

from udm_loader.schema import SchemaCatalog, load_schema_catalog_from_dir


ENV_SCHEMA_DIR = "UDM_SCHEMA_DIR"
LEGACY_METADATA_FILE = "METADATA_TABLE.csv"
LEGACY_PATCH_FILE = "loader_patches.json"
_VERSIONED_SIDECAR_RE = re.compile(r".+_v(?P<version>\d+)\.json$")
_KEY_MIGRATION = (
    "Primary keys now come only from the schema JSON: set each column's "
    "\"primary_key\" to true or false in a custom schema bundle and select it "
    "with --schema-dir or " + ENV_SCHEMA_DIR + "."
)


@dataclass(frozen=True)
class SchemaSource:
    """Resolved schema catalog (columns, categories and primary keys)."""

    directory: Path
    catalog: SchemaCatalog
    is_custom: bool

    @property
    def description(self) -> str:
        """Where tables and keys come from, for messages."""
        kind = "custom schema bundle" if self.is_custom else "downloaded schema"
        return f"{kind} {self.directory}"


def resolve_schema_source(
    workdir: Path,
    schema_dir: Optional[Path] = None,
) -> SchemaSource:
    """Resolve the custom-or-standard schema sidecars.

    An explicit ``schema_dir`` wins over ``$UDM_SCHEMA_DIR``. If neither is
    set, the downloader-managed ``<workdir>/schema`` directory is used.
    """
    legacy_path = workdir / LEGACY_PATCH_FILE
    if legacy_path.exists():
        raise RuntimeError(
            f"{legacy_path} is no longer supported. Copy the standard schema "
            f"files to a custom schema directory and apply your changes there. "
            f"{_KEY_MIGRATION}"
        )

    configured = schema_dir
    if configured is None:
        env_value = os.environ.get(ENV_SCHEMA_DIR, "").strip()
        configured = Path(env_value) if env_value else None

    is_custom = configured is not None
    directory = (
        configured if configured is not None else workdir / "schema"
    ).expanduser().resolve()
    if is_custom and not directory.is_dir():
        raise FileNotFoundError(f"Custom schema directory does not exist: {directory}")

    legacy_metadata = directory / LEGACY_METADATA_FILE
    if legacy_metadata.exists():
        raise RuntimeError(
            f"{legacy_metadata} is no longer supported. {_KEY_MIGRATION} "
            f"Then remove {LEGACY_METADATA_FILE}."
        )

    if is_custom:
        _validate_schema_versions(directory)
    try:
        catalog = load_schema_catalog_from_dir(directory, strict=is_custom)
    except (OSError, ValueError) as e:
        raise RuntimeError(
            f"Could not load custom schema bundle {directory}: {e}"
        ) from e
    if is_custom and not catalog.columns:
        raise FileNotFoundError(
            f"No usable schema sidecar JSON files found in custom schema "
            f"directory {directory}."
        )

    return SchemaSource(directory=directory, catalog=catalog, is_custom=is_custom)


def validate_schema_source(
    source: SchemaSource,
    entities: Iterable[str],
    partitioned: Iterable[str] = (),
) -> None:
    """Validate selected entities before the loader opens a DB connection.

    A custom bundle must define every selected table. Every selected
    partitioned table (the ones loaded by key) must carry primary-key
    information — UDM schema version 20 or later, or a custom bundle that
    adds the `primary_key` flags to an older schema.
    """
    selected = {str(entity).lower() for entity in entities}
    if source.is_custom:
        missing_tables = sorted(selected - set(source.catalog.columns))
        if missing_tables:
            raise RuntimeError(
                f"Custom schema directory {source.directory} has no sidecar "
                f"definition for selected table(s): {missing_tables}"
            )

    no_keys = sorted(
        t for t in {str(e).lower() for e in partitioned}
        if t in source.catalog.columns
        and source.catalog.primary_keys.get(t) is None
    )
    if no_keys:
        raise RuntimeError(
            f"The {source.description} has no primary-key information for "
            f"{', '.join(no_keys)}: its columns have no \"primary_key\" "
            f"field. This loader supports UDM schema version 20 and later "
            f"out of the box. For an older schema, copy the schema JSON to a "
            f"custom schema bundle, add \"primary_key\": true or false to "
            f"every column of these tables, and select it with --schema-dir."
        )


def _validate_schema_versions(directory: Path) -> None:
    versions = {
        match.group("version")
        for path in directory.glob("*.json")
        if (match := _VERSIONED_SIDECAR_RE.fullmatch(path.name)) is not None
    }
    if len(versions) > 1:
        raise RuntimeError(
            f"Custom schema directory {directory} mixes versioned sidecars: "
            f"{sorted(versions)}"
        )

    configured_version = os.environ.get("UDM_SCHEMA_VERSION", "").strip()
    if versions and configured_version and configured_version not in versions:
        bundle_version = next(iter(versions))
        raise RuntimeError(
            f"Custom schema directory {directory} contains schema version "
            f"{bundle_version}, but UDM_SCHEMA_VERSION is {configured_version}. "
            f"Select a matching bundle or update UDM_SCHEMA_VERSION."
        )
