"""Which client-supplied deduplication column paths may be read.

OP-3353 / CVE-2026-82492: the deduplication summaries take column paths from the client
(``a__b__c``) and hand them to ``.values()``. ``_resolve_columns`` used to check only the
first segment of a path, so a column could follow any foreign key to any model and put a
secret field of that model into the summary returned to the client.

This is a reduced, *private* copy of the rights-independent refusals of
``core.rights_scope`` (OP-3353, ``develop`` / ``release/26.10``). It is inlined here on
purpose: the deduplication module on this release line must keep working with the core
already released on the same line, which does not ship ``core.rights_scope``. Keep the
secret hint list identical to core's.

Refused whatever the caller's rights: a path naming a secret-looking field, an unknown
field, a reverse or many-to-many relation, a lookup or transform after a concrete field,
or a ``json_ext`` key that is not a plain identifier. The per-relation read-right check of
the full fix is not part of this backport.
"""

import re

from django.core.exceptions import FieldDoesNotExist
from django.db.models import JSONField

# Matched lowercased, by substring: `password`, `old_password` and `user_password` are
# all covered by "password". The list is deliberately broad - a false positive only
# refuses a column, it never leaks one.
SECRET_KEY_HINTS = (
    "password",
    "passwd",
    "passphrase",
    "secret",
    "token",
    "api_key",
    "apikey",
    "private_key",
    "privatekey",
    "credential",
    "otp",
)

FIELD_PATH_INVALID = "invalid"
FIELD_PATH_SECRET = "secret"

_JSON_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def is_secret_key(key):
    if not isinstance(key, str):
        return False
    lowered = key.lower()
    return any(hint in lowered for hint in SECRET_KEY_HINTS)


class FieldPathRefused(ValueError):
    """A client-supplied column path that may not be used, whatever the caller's rights."""

    def __init__(self, path, reason):
        super().__init__(f"column {path!r} refused ({reason})")
        self.path = path
        self.reason = reason


def _is_stored_key(field, rest):
    target = getattr(field, "target_field", None)
    return len(rest) == 1 and target is not None and rest[0] == target.name


def check_field_path(model, path):
    """
    Raise `FieldPathRefused` unless the ``__``-separated `path` is a safe column of `model`.

    A path is walked segment by segment through ``_meta``. Only forward foreign keys and
    one-to-one fields are followed; a reverse or many-to-many relation (they multiply rows
    and reach sets of objects), an unknown field, anything after a concrete field, a
    secret-looking segment, or a ``json_ext`` key that is not a plain identifier is
    refused.
    """
    segments = path.split("__") if isinstance(path, str) else []
    if not segments or any(not segment for segment in segments):
        raise FieldPathRefused(path, FIELD_PATH_INVALID)

    current = model
    for index, segment in enumerate(segments):
        if is_secret_key(segment):
            raise FieldPathRefused(path, FIELD_PATH_SECRET)
        try:
            field = current._meta.get_field(segment)
        except FieldDoesNotExist:
            raise FieldPathRefused(path, FIELD_PATH_INVALID)
        is_last = index == len(segments) - 1

        if field.is_relation:
            if not (field.concrete and (field.many_to_one or field.one_to_one)):
                raise FieldPathRefused(path, FIELD_PATH_INVALID)
            if is_last or _is_stored_key(field, segments[index + 1:]):
                # The value the foreign key stores on this row: nothing is joined.
                return
            current = field.related_model
            continue

        if isinstance(field, JSONField):
            for key in segments[index + 1:]:
                if is_secret_key(key):
                    raise FieldPathRefused(path, FIELD_PATH_SECRET)
                if not _JSON_KEY.match(key):
                    raise FieldPathRefused(path, FIELD_PATH_INVALID)
            return

        if not is_last:
            raise FieldPathRefused(path, FIELD_PATH_INVALID)
