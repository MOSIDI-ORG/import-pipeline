"""Validate the identity of a WFS municipality and a MOSIDI target row.

This check does not write data or establish ownership of shared geometries.
"""
from __future__ import annotations

from collections.abc import Mapping
import re
import unicodedata
from typing import Any

from .engine import ImportFailure

_AGS = re.compile(r"[0-9]{8}\Z")
_ARS = re.compile(r"[0-9]{12}\Z")
_PREFIX = re.compile(r"[0-9]{2,8}\Z")


class MunicipalityIdentityError(ImportFailure):
    """A municipality cannot be uniquely and consistently identified."""


def _name(value: Any) -> str:
    if not isinstance(value, str):
        raise MunicipalityIdentityError("Municipality name is missing or invalid")
    value = unicodedata.normalize("NFC", value).strip()
    if not value:
        raise MunicipalityIdentityError("Municipality name is missing or invalid")
    return value.casefold()


def validate_municipality_identity(
    source: Mapping[str, Any], target: Mapping[str, Any], *, allowed_ags_prefix: str,
) -> str:
    """Return the matched AGS or fail before any target geometry is changed.

    ``source`` uses the LGB ``app:gem`` fields; ``target`` uses the supplied
    MOSIDI ``Gemeindeebene`` schema. The caller must separately ensure that
    there is exactly one target land row and establish write authority.
    """
    if not isinstance(source, Mapping) or not isinstance(target, Mapping):
        raise MunicipalityIdentityError("Municipality identity input is invalid")
    if not isinstance(allowed_ags_prefix, str) or not _PREFIX.fullmatch(allowed_ags_prefix):
        raise MunicipalityIdentityError("An explicit geographic scope is required")
    ags, ars = source.get("ags"), source.get("ars")
    target_ags, target_ars = target.get("ags"), target.get("ars")
    if (not isinstance(ags, str) or not _AGS.fullmatch(ags)
            or not ags.startswith(allowed_ags_prefix)
            or not isinstance(ars, str) or not _ARS.fullmatch(ars)
            or ars[:5] + ars[-3:] != ags):
        raise MunicipalityIdentityError("WFS municipal keys are invalid or outside the configured scope")
    if (not isinstance(target_ags, str) or not _AGS.fullmatch(target_ags)
            or not isinstance(target_ars, str) or not _ARS.fullmatch(target_ars)
            or target_ars[:5] + target_ars[-3:] != target_ags
            or isinstance(target.get("gf"), bool) or target.get("gf") != 4):
        raise MunicipalityIdentityError("Target municipal keys or land classification are invalid")
    if ags != target_ags or ars != target_ars:
        raise MunicipalityIdentityError("WFS and target municipal keys differ")
    if _name(source.get("gem_name")) != _name(target.get("gen")):
        raise MunicipalityIdentityError("WFS and target municipality names differ")
    return ags
