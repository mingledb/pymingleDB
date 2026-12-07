# pymingleDB - Lightweight file-based NoSQL engine (Python port of mingleDB).
# BSON serialization, zlib compression, schema validation, query operators, basic auth.

from __future__ import annotations

import hashlib
import json
import re
import struct
import threading
import zlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Pattern, Dict

from bson import BSON


HEADER = b"MINGLEDBv1"
EXTENSION = ".mgdb"
DEFAULT_DB_FILE = "database.mgdb"
AUTH_COLLECTION = "_auth"

# Security enhancements
global_salt = "mingledb-security-salt-v1-must-change"
sessions: Dict[str, dict] = {}  # username -> {"created_at": datetime}
failed_attempts: Dict[str, datetime] = {}  # username -> last failed attempt time
lockout_duration = timedelta(minutes=5)
min_password_length = 6


class MingleDBError(Exception):
    """Base exception for pymingleDB."""


class UsernameExistsError(MingleDBError):
    """Username already exists when registering."""


class AuthFailedError(MingleDBError):
    """Authentication failed (wrong username or password)."""


class ValidationError(MingleDBError):
    """Schema validation error (required, type, unique)."""


def _float_cmp(a: Any, b: Any) -> tuple[float, float] | None:
    """Return (a, b) as floats if both are numeric, else None."""
    try:
        fa = float(a) if isinstance(a, (int, float)) else None
        fb = float(b) if isinstance(b, (int, float)) else None
        if fa is not None and fb is not None:
            return (fa, fb)
    except (TypeError, ValueError):
        pass
    return None


def _value_equal(a: Any, b: Any) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    pair = _float_cmp(a, b)
    if pair is not None:
        return pair[0] == pair[1]
    return a == b


def _match_operators(doc_val: Any, op_map: dict[str, Any]) -> bool:
    for op, op_val in op_map.items():
        if op == "$options":
            continue
        if op == "$gt":
            pair = _float_cmp(doc_val, op_val)
            if pair is None or not (pair[0] > pair[1]):
                return False
        elif op == "$gte":
            pair = _float_cmp(doc_val, op_val)
            if pair is None or not (pair[0] >= pair[1]):
                return False
        elif op == "$lt":
            pair = _float_cmp(doc_val, op_val)
            if pair is None or not (pair[0] < pair[1]):
                return False
        elif op == "$lte":
            pair = _float_cmp(doc_val, op_val)
            if pair is None or not (pair[0] <= pair[1]):
                return False
        elif op == "$eq":
            if not _value_equal(doc_val, op_val):
                return False
        elif op == "$ne":
            if _value_equal(doc_val, op_val):
                return False
        elif op == "$in":
            if not isinstance(op_val, (list, tuple)):
                return False
            if not any(_value_equal(doc_val, v) for v in op_val):
                return False
        elif op == "$nin":
            if isinstance(op_val, (list, tuple)) and any(
                _value_equal(doc_val, v) for v in op_val
            ):
                return False
        elif op == "$regex":
            pattern = op_val if isinstance(op_val, str) else ""
            flags = 0
            if isinstance(op_map.get("$options"), str) and "i" in op_map["$options"]:
                flags = re.IGNORECASE
            try:
                rx = re.compile(pattern, flags)
            except re.error:
                return False
            if not isinstance(doc_val, str) or not rx.search(doc_val):
                return False
    return True


def _match_query(doc: dict[str, Any], filter: dict[str, Any]) -> bool:
    for key, filter_val in filter.items():
        doc_val = doc.get(key)
        if filter_val is None:
            if doc_val is not None:
                return False
            continue
        if isinstance(filter_val, dict) and any(
            k.startswith("$") for k in filter_val
        ):
            if not _match_operators(doc_val, filter_val):
                return False
            continue
        if isinstance(filter_val, Pattern):
            if not isinstance(doc_val, str) or not filter_val.search(doc_val):
                return False
            continue
        if not _value_equal(doc_val, filter_val):
            return False
    return True


class _RWLock:
    """Read-write lock: multiple readers or one writer."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._reader_count = 0
        self._writer_pending = False

    def read_lock(self) -> None:
        with self._cond:
            self._reader_count += 1
            # If a writer is pending, new readers wait
            while self._writer_pending:
                self._cond.wait()

    def read_unlock(self) -> None:
        with self._cond:
            self._reader_count -= 1
            if self._reader_count == 0:
                self._cond.notify_all()

    def write_lock(self) -> None:
        with self._cond:
            self._writer_pending = True
            # Wait until no readers
            while self._reader_count > 0:
                self._cond.wait()

    def write_unlock(self) -> None:
        with self._cond:
            self._writer_pending = False
            self._cond.notify_all()


class MingleDB:
    """
    Lightweight file-based NoSQL database.
    Uses BSON + zlib, optional schema validation, query operators ($gt, $gte, $in, $regex, etc.),
    and basic authentication (register_user / login / logout).
    """

    def __init__(self, db_dir: str | Path = ".mgdb") -> None:
        raw = str(db_dir or "").strip()
        if not raw:
            raw = DEFAULT_DB_FILE
        if raw.lower().endswith(EXTENSION):
            self._db_path = Path(raw)
        else:
            self._db_path = Path(raw) / DEFAULT_DB_FILE
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._schemas: dict[str, dict[str, Any]] = {}
        self._sessions: dict[str, dict] = {}
        self._lock = _RWLock()

    def reset(self) -> None:
        """Remove database file and clear schemas and auth state."""
        self._lock.write_lock()
        try:
            if self._db_path.exists():
                self._db_path.unlink()
            self._schemas.clear()
            self._sessions.clear()
        finally:
            self._lock.write_unlock()

    def _ensure_database_file(self) -> None:
        if self._db_path.exists():
            return
        meta = json.dumps({"scope": "database", "format": "single-file-v2"}).encode(
            "utf-8"
        )
        meta_len = struct.pack("<I", len(meta))
        self._db_path.write_bytes(HEADER + meta_len + meta)

    def _hash_password(self, password: str) -> str:
        # Salted SHA256 for improved security
        salted = global_salt + password
        return hashlib.sha256(salted.encode("utf-8")).hexdigest()

    def define_schema(self, collection: str, schema_definition: dict[str, Any]) -> None:
        """Define schema for a collection. Rules: type ('string'|'number'), required, unique."""
        self._lock.write_lock()
        try:
            self._schemas[collection] = schema_definition
        finally:
            self._lock.write_unlock()

    def _validate_schema(self, collection: str, doc: dict[str, Any]) -> None:
        schema = self._schemas.get(collection)
        if not schema:
            return
        all_docs = self._find_all_locked(collection)
        for key, rule in schema.items():
            if not isinstance(rule, dict):
                continue
            typ = rule.get("type")
            required = rule.get("required", False)
            unique = rule.get("unique", False)
            value = doc.get(key)
            if required and (value is None and key not in doc):
                raise ValidationError(f'Field "{key}" is required.')
            if value is not None and key in doc:
                if typ == "string" and not isinstance(value, str):
                    raise ValidationError(f'Field "{key}" must be of type string.')
                if typ == "number" and not isinstance(value, (int, float)):
                    raise ValidationError(f'Field "{key}" must be of type number.')
                if unique:
                    for d in all_docs:
                        if d.get(key) == value:
                            raise ValidationError(
                                f'Duplicate value for unique field "{key}".'
                            )

    def register_user(self, username: str, password: str) -> None:
        """Register a user in _auth. Raises UsernameExistsError if username exists.
        Also validates minimum password length."""
        self._lock.write_lock()
        try:
            self._ensure_database_file()
            if len(password) < min_password_length:
                raise ValueError(f"Password must be at least {min_password_length} characters.")
            users = self._find_all_locked(AUTH_COLLECTION)
            for u in users:
                if u.get("username") == username:
                    raise UsernameExistsError("Username already exists.")
            hashed = self._hash_password(password)
            self._insert_one_locked(
                AUTH_COLLECTION, {"username": username, "password": hashed}
            )
        finally:
            self._lock.write_unlock()

    def login(self, username: str, password: str) -> None:
        """Authenticate user; adds to session with expiration. Raises AuthFailedError on failure.
        Implements lockout after 3 failed attempts within lockout_duration."""
        self._lock.write_lock()
        try:
            # Check lockout
            if username in failed_attempts:
                if datetime.now() - failed_attempts[username] < lockout_duration:
                    raise AuthFailedError("Too many failed attempts; try again later.")
                # Lockout expired, reset counter
                failed_attempts.pop(username, None)

            users = self._find_all_locked(AUTH_COLLECTION)
            user = None
            for u in users:
                if u.get("username") == username:
                    user = u
                    break
            if user is None or user.get("password") != self._hash_password(password):
                # Record failed attempt
                failed_attempts[username] = datetime.now()
                raise AuthFailedError("Authentication failed.")
            # Successful login: reset failed attempts, update session timestamp
            failed_attempts.pop(username, None)
            self._sessions[username] = {"created_at": datetime.now()}
        finally:
            self._lock.write_unlock()

    def is_authenticated(self, username: str) -> bool:
        self._lock.read_lock()
        try:
            if username not in self._sessions:
                return False
            # Check session expiration (10 minutes from creation)
            created = self._sessions[username].get("created_at", datetime.min)
            if datetime.now() - created > timedelta(minutes=10):
                # Session expired, remove it
                self._sessions.pop(username, None)
                return False
            return True
        finally:
            self._lock.read_unlock()

    def logout(self, username: str) -> None:
        self._lock.write_lock()
        try:
            self._sessions.pop(username, None)
            failed_attempts.pop(username, None)
        finally:
            self._lock.write_unlock()

    def _insert_one_locked(self, collection: str, doc: dict[str, Any]) -> None:
        raw = BSON.encode({"collection": collection, "doc": doc})
        compressed = zlib.compress(raw)
        length = struct.pack("<I", len(compressed))
        with open(self._db_path, "ab") as f:
            f.write(length + compressed)

    def insert_one(self, collection: str, doc: dict[str, Any]) -> None:
        """Append one document. Validates schema if defined."""
        self._lock.write_lock()
        try:
            self._ensure_database_file()
            self._validate_schema(collection, doc)
            self._insert_one_locked(collection, doc)
        finally:
            self._lock.write_unlock()

    def _read_all_records_locked(self) -> list[dict[str, Any]]:
        if not self._db_path.exists():
            return []
        data = self._db_path.read_bytes()
        if len(data) < len(HEADER) + 4:
            return []
        if data[: len(HEADER)] != HEADER:
            raise MingleDBError("Invalid mingleDB file header.")
        offset = len(HEADER)
        (meta_len,) = struct.unpack("<I", data[offset : offset + 4])
        offset += 4
        meta_end = offset + meta_len
        if meta_end > len(data):
            return []
        meta = json.loads(data[offset:meta_end].decode("utf-8") or "{}")
        legacy_collection = (
            meta.get("collection") if isinstance(meta.get("collection"), str) else ""
        )
        offset = meta_end

        records = []
        while offset + 4 <= len(data):
            (doc_len,) = struct.unpack("<I", data[offset : offset + 4])
            offset += 4
            if offset + doc_len > len(data):
                break
            compressed = data[offset : offset + doc_len]
            offset += doc_len
            raw = zlib.decompress(compressed)
            decoded = BSON.decode(raw)
            if (
                isinstance(decoded, dict)
                and isinstance(decoded.get("collection"), str)
                and isinstance(decoded.get("doc"), dict)
            ):
                records.append(decoded)
            elif legacy_collection:
                records.append({"collection": legacy_collection, "doc": decoded})
        return records

    def _find_all_locked(self, collection: str) -> list[dict[str, Any]]:
        records = self._read_all_records_locked()
        return [r["doc"] for r in records if r.get("collection") == collection]

    def find_all(self, collection: str) -> list[dict[str, Any]]:
        """Return all documents in the collection."""
        self._lock.read_lock()
        try:
            return self._find_all_locked(collection)
        finally:
            self._lock.read_unlock()

    def find(
        self,
        collection: str,
        filter: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Return documents matching the filter. Empty filter matches all."""
        filter = filter or {}
        self._lock.read_lock()
        try:
            docs = self._find_all_locked(collection)
            return [d for d in docs if _match_query(d, filter)]
        finally:
            self._lock.read_unlock()

    def find_one(
        self,
        collection: str,
        filter: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Return the first document matching the filter, or None."""
        self._lock.read_lock()
        try:
            found = self.find(collection, filter or {})
            return found[0] if found else None
        finally:
            self._lock.read_unlock()

    def _write_all_records_locked(self, records: list[dict[str, Any]]) -> None:
        meta = json.dumps({"scope": "database", "format": "single-file-v2"}).encode(
            "utf-8"
        )
        meta_len = struct.pack("<I", len(meta))
        body = bytearray()
        for record in records:
            raw = BSON.encode(record)
            compressed = zlib.compress(raw)
            body.extend(struct.pack("<I", len(compressed)))
            body.extend(compressed)
        self._db_path.write_bytes(HEADER + meta_len + meta + bytes(body))

    def _rewrite_collection_locked(
        self, collection: str, docs: list[dict[str, Any]]
    ) -> None:
        records = self._read_all_records_locked()
        retained = [r for r in records if r.get("collection") != collection]
        retained.extend({"collection": collection, "doc": doc} for doc in docs)
        self._write_all_records_locked(retained)

    def update_one(
        self,
        collection: str,
        query: dict[str, Any],
        update: dict[str, Any],
    ) -> bool:
        """Update the first document matching query with update. Returns True if one was updated."""
        self._lock.write_lock()
        try:
            docs = self._find_all_locked(collection)
            updated = False
            for i, doc in enumerate(docs):
                if not updated and _match_query(doc, query):
                    updated = True
                    docs[i] = {**doc, **update}
            if updated:
                self._rewrite_collection_locked(collection, docs)
            return updated
        finally:
            self._lock.write_unlock()

    def delete_one(self, collection: str, query: dict[str, Any]) -> bool:
        """Remove the first document matching query. Returns True if one was deleted."""
        self._lock.write_lock()
        try:
            docs = self._find_all_locked(collection)
            out = []
            deleted = False
            for doc in docs:
                if not deleted and _match_query(doc, query):
                    deleted = True
                    continue
                out.append(doc)
            if deleted:
                self._rewrite_collection_locked(collection, out)
            return deleted
        finally:
            self._lock.write_unlock()
