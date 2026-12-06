from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
from typing import Any
from uuid import uuid4

from syncforge_cli.chunker import iter_chunks
from syncforge_cli.client import ServerClient
from syncforge_cli.crypto import (
    DEFAULT_CHUNK_SIZE,
    VaultKeys,
    blob_id,
    decrypt_chunk,
    decrypt_manifest,
    derive_keys,
    encrypt_chunk,
    encrypt_manifest,
    make_namespace,
    make_path_id,
)
from syncforge_cli.errors import (
    ManifestError,
    ResyncRequired,
    RollbackDetectedError,
    SyncForgeCLIError,
)
from syncforge_cli.paths import local_path_ok, normalize_path
from syncforge_cli.planner import Action, plan
from syncforge_cli.scanner import hash_file, scan_tree
from syncforge_cli.state import SkippedEntry, StateEntry, StateStore
from syncforge_cli.vault import create_keyfile, get_passphrase, unlock_keyfile


@dataclass(frozen=True)
class ClientConfig:
    """Persisted client configuration at .syncforge/config.json."""

    server: str
    client_id: str
    chunk_size: int
    namespace: str


@dataclass(frozen=True)
class StatusResult:
    """Offline status summary."""

    new: list[str]
    modified: list[str]
    deleted: list[str]
    skipped: list[SkippedEntry]


def _syncforge_dir(root: Path) -> Path:
    return Path(root) / ".syncforge"


def _load_config(root: Path) -> ClientConfig:
    cfg_path = _syncforge_dir(root) / "config.json"
    data = json.loads(cfg_path.read_text(encoding="utf-8"))
    return ClientConfig(
        server=str(data["server"]),
        client_id=str(data["client_id"]),
        chunk_size=int(data["chunk_size"]),
        namespace=str(data["namespace"]),
    )


def _unlock_keys(root: Path) -> tuple[ClientConfig, VaultKeys, StateStore]:
    cfg = _load_config(root)
    passphrase = get_passphrase(confirm=False)
    vault_key = unlock_keyfile(_syncforge_dir(root) / "keyfile.json", passphrase)
    keys = derive_keys(vault_key)
    state = StateStore(_syncforge_dir(root) / "state.db")
    return cfg, keys, state


def init_client(
    root: Path,
    server: str,
    from_keyfile: Path | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    scrypt_n: int = 2**15,
) -> ClientConfig:
    """Initialize a SyncForge client directory with keyfile, config, and state DB."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    root = Path(root)
    sf_dir = _syncforge_dir(root)
    sf_dir.mkdir(parents=True, exist_ok=True)
    (sf_dir / "tmp").mkdir(parents=True, exist_ok=True)

    passphrase = get_passphrase(confirm=(from_keyfile is None))
    kf_dest = sf_dir / "keyfile.json"
    if from_keyfile is not None:
        vault_key = unlock_keyfile(Path(from_keyfile), passphrase)
        create_keyfile(kf_dest, passphrase, vault_key=vault_key, scrypt_n=scrypt_n)
    else:
        vault_key = create_keyfile(kf_dest, passphrase, scrypt_n=scrypt_n)

    keys = derive_keys(vault_key)
    namespace = make_namespace(keys)
    cfg = ClientConfig(
        server=server.rstrip("/"),
        client_id=uuid4().hex,
        chunk_size=chunk_size,
        namespace=namespace,
    )
    (sf_dir / "config.json").write_text(
        json.dumps(
            {
                "server": cfg.server,
                "client_id": cfg.client_id,
                "chunk_size": cfg.chunk_size,
                "namespace": cfg.namespace,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    StateStore(sf_dir / "state.db")
    return cfg


def status_client(root: Path) -> StatusResult:
    """Compute offline status by comparing local tree against state.db."""
    root = Path(root)
    _load_config(root)  # Ensure initialized
    state = StateStore(_syncforge_dir(root) / "state.db")
    entries = {e.path: e for e in state.list_entries()}
    new: list[str] = []
    modified: list[str] = []
    seen: set[str] = set()

    for rel, sz, mtime_ns in scan_tree(root):
        seen.add(rel)
        entry = entries.get(rel)
        if entry is None:
            new.append(rel)
        else:
            sha = hash_file(root / rel, sz, mtime_ns, state_entry=entry)
            if sha != entry.plaintext_sha256:
                modified.append(rel)

    deleted = sorted(p for p in entries if p not in seen)
    return StatusResult(
        new=sorted(new),
        modified=sorted(modified),
        deleted=deleted,
        skipped=state.list_skipped(),
    )


def _conflict_path(root: Path, rel_path: str, client_id: str) -> Path:
    dest = root / rel_path
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    suffix = dest.suffix
    stem = dest.stem
    candidate = dest.with_name(f"{stem} (conflict {client_id[:6]} {stamp}){suffix}")
    counter = 1
    while candidate.exists():
        candidate = dest.with_name(
            f"{stem} (conflict {client_id[:6]} {stamp}-{counter}){suffix}"
        )
        counter += 1
    return candidate


def _pull_file(
    root: Path,
    client: ServerClient,
    keys: VaultKeys,
    state: StateStore,
    rel_path: str,
    path_id: str,
    manifest: dict[str, Any],
    remote_version: int,
    scanned_stat: tuple[int, int] | None,
    client_id: str,
) -> bool:
    """Download, decrypt, verify, and atomically materialize a file. Returns True if conflict copy created."""
    tmp_dir = _syncforge_dir(root) / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.NamedTemporaryFile(
        mode="wb", dir=tmp_dir, prefix="pull-", suffix=".tmp", delete=False
    )
    tmp_path = Path(tmp.name)
    hasher = hashlib.sha256()
    total = 0
    try:
        for chunk_info in manifest["chunks"]:
            enc_blob = client.get_blob(chunk_info["id"])
            pt = decrypt_chunk(keys, enc_blob)
            tmp.write(pt)
            hasher.update(pt)
            total += len(pt)
        tmp.flush()
        os.fsync(tmp.fileno())
        tmp.close()

        if total != manifest["size"] or hasher.hexdigest() != manifest["plaintext_sha256"]:
            raise ManifestError(f"Decrypted content mismatch for {rel_path}")

        dest = root / rel_path
        dest.parent.mkdir(parents=True, exist_ok=True)

        # Re-stat destination to catch concurrent local modification during download
        conflict_created = False
        if dest.exists():
            st = dest.stat()
            cur_stat = (int(st.st_size), int(st.st_mtime_ns))
            if scanned_stat is None or cur_stat != scanned_stat:
                dest.replace(_conflict_path(root, rel_path, client_id))
                conflict_created = True

        os.replace(tmp_path, dest)
        mtime_ns = int(manifest["mtime_ns"])
        if mtime_ns > 0:
            try:
                os.utime(dest, ns=(mtime_ns, mtime_ns))
            except OSError:
                pass

        st_after = dest.stat()
        state.upsert_entry(
            StateEntry(
                path=rel_path,
                path_id=path_id,
                base_version=remote_version,
                plaintext_sha256=manifest["plaintext_sha256"],
                size=int(st_after.st_size),
                mtime_ns=int(st_after.st_mtime_ns),
            )
        )
        state.clear_skipped(path_id)
        return conflict_created
    except BaseException:
        try:
            if not tmp.closed:
                tmp.close()
        except OSError:
            pass
        try:
            tmp_path.unlink()
        except FileNotFoundError:
            pass
        raise


def _fetch_all_changes(
    client: ServerClient,
    state: StateStore,
) -> tuple[dict[str, dict[str, Any]], int, bool]:
    """Fetch remote changes since last_seq, handling 410 resync_required."""
    since = state.get_last_seq()
    resync = False
    while True:
        changes_by_pid: dict[str, dict[str, Any]] = {}
        try:
            cursor = since
            while True:
                page = client.changes(cursor)
                for item in page["changes"]:
                    changes_by_pid[item["path"]] = item
                cursor = int(page["next_seq"])
                if not page["has_more"]:
                    return changes_by_pid, cursor, resync
        except ResyncRequired:
            if resync:
                raise
            resync = True
            head_info = client.head()
            since = int(head_info["min_valid_seq"])
            state.set_last_seq(since)


def _pull_phase(
    root: Path,
    cfg: ClientConfig,
    keys: VaultKeys,
    state: StateStore,
    client: ServerClient,
    *,
    allow_conflict_copy: bool,
    dry_run: bool,
    verbose: bool,
) -> tuple[bool, bool]:
    """Run the pull phase. Returns (had_conflicts, had_skipped)."""
    changes_by_pid, next_seq, resync = _fetch_all_changes(client, state)
    entries = state.list_entries()
    state_by_path = {e.path: e for e in entries}
    state_by_pid = {e.path_id: e for e in entries}

    if resync:
        for e in entries:
            if e.path_id not in changes_by_pid:
                remote_state = client.get_file(e.path_id)
                if remote_state is None:
                    changes_by_pid[e.path_id] = {
                        "path": e.path_id,
                        "version": e.base_version + 1,
                        "blob_sha256": None,
                        "deleted": True,
                    }
                else:
                    changes_by_pid[e.path_id] = remote_state

    # Decrypt manifests and perform rollback + path_id binding checks
    remote_by_path: dict[str, tuple[str, dict[str, Any], dict[str, Any] | None]] = {}
    for pid, entry in changes_by_pid.items():
        if entry["deleted"]:
            local_entry = state_by_pid.get(pid)
            if local_entry is not None:
                if int(entry["version"]) < local_entry.base_version:
                    raise RollbackDetectedError(
                        f"Rollback detected on {local_entry.path}: "
                        f"remote={entry['version']} < local={local_entry.base_version}"
                    )
                remote_by_path[local_entry.path] = (pid, entry, None)
            continue

        m_blob = client.get_blob(entry["blob_sha256"])
        manifest = decrypt_manifest(keys, pid, m_blob)
        rel_path = normalize_path(manifest["path"])
        if make_path_id(keys, rel_path) != pid:
            raise ManifestError(f"path_id mismatch for {rel_path}")

        local_entry = state_by_pid.get(pid) or state_by_path.get(rel_path)
        if local_entry is not None and int(entry["version"]) < local_entry.base_version:
            raise RollbackDetectedError(
                f"Rollback detected on {rel_path}: "
                f"remote={entry['version']} < local={local_entry.base_version}"
            )
        remote_by_path[rel_path] = (pid, entry, manifest)

    # Scan local tree
    local_scan: dict[str, tuple[int, int, str]] = {}
    for rel, sz, mtime_ns in scan_tree(root):
        l_sha = hash_file(root / rel, sz, mtime_ns, state_entry=state_by_path.get(rel))
        local_scan[rel] = (sz, mtime_ns, l_sha)

    all_paths = sorted(set(state_by_path) | set(local_scan) | set(remote_by_path))
    seen_casefold = {p.casefold(): p for p in local_scan}

    had_conflicts = False
    had_skipped = False

    for rel in all_paths:
        st_entry = state_by_path.get(rel)
        base_sha = st_entry.plaintext_sha256 if st_entry is not None else None
        loc = local_scan.get(rel)
        local_sha = loc[2] if loc is not None else None
        scanned_stat = (loc[0], loc[1]) if loc is not None else None

        rem = remote_by_path.get(rel)
        if rem is not None:
            pid, rem_entry, manifest = rem
            rem_ver = int(rem_entry["version"])
            remote_sha = manifest["plaintext_sha256"] if manifest is not None else None
            if remote_sha == base_sha and base_sha is not None and manifest is not None:
                remote_changed = False
                if not dry_run and st_entry is not None and rem_ver > st_entry.base_version:
                    state.upsert_entry(
                        StateEntry(
                            path=rel,
                            path_id=pid,
                            base_version=rem_ver,
                            plaintext_sha256=st_entry.plaintext_sha256,
                            size=st_entry.size,
                            mtime_ns=st_entry.mtime_ns,
                        )
                    )
            else:
                remote_changed = True
        else:
            pid = st_entry.path_id if st_entry is not None else make_path_id(keys, rel)
            rem_ver = st_entry.base_version if st_entry is not None else 0
            manifest = None
            remote_sha = None
            remote_changed = False

        action = plan(base_sha, local_sha, remote_changed, remote_sha)
        if verbose:
            print(f"[pull] {action.value}: {rel}")
        if dry_run:
            continue

        if action == Action.PULL:
            assert manifest is not None
            ok, reason = local_path_ok(rel)
            if not ok:
                state.add_skipped(pid, rel, reason)
                had_skipped = True
                continue
            if os.name == "nt":
                cf = rel.casefold()
                existing_cf = seen_casefold.get(cf)
                if existing_cf is not None and existing_cf != rel:
                    state.add_skipped(pid, rel, f"Case collision with {existing_cf}")
                    had_skipped = True
                    continue
                seen_casefold[cf] = rel
            if _pull_file(root, client, keys, state, rel, pid, manifest, rem_ver, scanned_stat, cfg.client_id):
                had_conflicts = True
        elif action == Action.DELETE_LOCAL:
            dest = root / rel
            if dest.exists():
                st_now = dest.stat()
                cur_sha = hash_file(dest, int(st_now.st_size), int(st_now.st_mtime_ns))
                if cur_sha == base_sha:
                    dest.unlink()
                    state.delete_entry(rel)
                else:
                    had_conflicts = True
            else:
                state.delete_entry(rel)
        elif action == Action.ADOPT:
            if remote_sha is None:
                state.delete_entry(rel)
            elif loc is not None:
                state.upsert_entry(
                    StateEntry(
                        path=rel,
                        path_id=pid,
                        base_version=rem_ver,
                        plaintext_sha256=remote_sha,
                        size=loc[0],
                        mtime_ns=loc[1],
                    )
                )
        elif action == Action.CONFLICT:
            had_conflicts = True
            if allow_conflict_copy and manifest is not None:
                dest = root / rel
                if dest.exists():
                    dest.replace(_conflict_path(root, rel, cfg.client_id))
                _pull_file(root, client, keys, state, rel, pid, manifest, rem_ver, None, cfg.client_id)

    if not dry_run:
        state.set_last_seq(next_seq)
    return had_conflicts, had_skipped


def _prepare_push_file(
    root: Path,
    keys: VaultKeys,
    rel: str,
    chunk_size: int,
) -> tuple[int, int, str, list[dict[str, Any]]] | None:
    """Pass 1: stream-encrypt chunks to compute chunk IDs and whole-file SHA-256."""
    file_path = root / rel
    st1 = file_path.stat()
    size1 = int(st1.st_size)
    mtime1 = int(st1.st_mtime_ns)

    hasher = hashlib.sha256()
    chunks_meta: list[dict[str, Any]] = []
    with open(file_path, "rb") as f:
        for pt in iter_chunks(f, chunk_size):
            hasher.update(pt)
            enc = encrypt_chunk(keys, pt)
            chunks_meta.append({"id": blob_id(enc), "len": len(pt)})

    st2 = file_path.stat()
    if int(st2.st_size) != size1 or int(st2.st_mtime_ns) != mtime1:
        return None
    return size1, mtime1, hasher.hexdigest(), chunks_meta


def _push_phase(
    root: Path,
    cfg: ClientConfig,
    keys: VaultKeys,
    state: StateStore,
    client: ServerClient,
    *,
    allow_conflict_copy: bool,
    jobs: int,
    dry_run: bool,
    verbose: bool,
) -> tuple[bool, bool]:
    """Run the push phase. Returns (had_conflicts, had_skipped)."""
    entries = state.list_entries()
    state_by_path = {e.path: e for e in entries}

    local_scan: dict[str, tuple[int, int, str]] = {}
    for rel, sz, mtime_ns in scan_tree(root):
        l_sha = hash_file(root / rel, sz, mtime_ns, state_entry=state_by_path.get(rel))
        local_scan[rel] = (sz, mtime_ns, l_sha)

    to_push: list[str] = []
    to_delete: list[str] = []
    for rel in sorted(set(state_by_path) | set(local_scan)):
        st_entry = state_by_path.get(rel)
        base_sha = st_entry.plaintext_sha256 if st_entry is not None else None
        loc = local_scan.get(rel)
        local_sha = loc[2] if loc is not None else None
        if local_sha != base_sha:
            if local_sha is not None:
                to_push.append(rel)
            else:
                to_delete.append(rel)

    if verbose:
        for rel in to_push:
            print(f"[push] PUSH: {rel}")
        for rel in to_delete:
            print(f"[push] PUSH_DELETE: {rel}")
    if dry_run or (not to_push and not to_delete):
        return False, False

    prepared: dict[str, tuple[int, int, str, list[dict[str, Any]]]] = {}
    all_chunk_ids: list[str] = []
    for rel in to_push:
        prep = _prepare_push_file(root, keys, rel, cfg.chunk_size)
        if prep is not None:
            prepared[rel] = prep
            all_chunk_ids.extend(c["id"] for c in prep[3])

    def _upload_missing_chunks(chunk_ids: list[str]) -> None:
        missing_set = set(client.missing(chunk_ids))
        if not missing_set:
            return
        upload_tasks: list[tuple[str, bytes]] = []
        seen_upload: set[str] = set()
        for rel, (_, _, _, chunks_meta) in prepared.items():
            if not any(c["id"] in missing_set and c["id"] not in seen_upload for c in chunks_meta):
                continue
            with open(root / rel, "rb") as f:
                for pt, meta in zip(iter_chunks(f, cfg.chunk_size), chunks_meta):
                    cid = meta["id"]
                    if cid in missing_set and cid not in seen_upload:
                        enc = encrypt_chunk(keys, pt)
                        assert blob_id(enc) == cid
                        seen_upload.add(cid)
                        upload_tasks.append((cid, enc))

        with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
            list(pool.map(lambda pair: client.put_blob(pair[0], pair[1]), upload_tasks))

    _upload_missing_chunks(all_chunk_ids)

    # Build manifests & upload manifest blobs
    pending_items: dict[str, tuple[str, dict[str, Any], dict[str, Any] | None, bytes | None]] = {}
    for rel, (size, mtime_ns, pt_sha, chunks_meta) in prepared.items():
        pid = make_path_id(keys, rel)
        manifest = {
            "v": 1,
            "path": normalize_path(rel),
            "size": size,
            "mtime_ns": mtime_ns,
            "plaintext_sha256": pt_sha,
            "chunk_size": cfg.chunk_size,
            "chunks": chunks_meta,
        }
        m_blob = encrypt_manifest(keys, pid, manifest)
        m_id = blob_id(m_blob)
        client.put_blob(m_id, m_blob)
        st_entry = state_by_path.get(rel)
        base_ver = st_entry.base_version if st_entry is not None else 0
        item = {
            "path": pid,
            "op": "put",
            "base_version": base_ver,
            "blob_sha256": m_id,
            "size_bytes": len(m_blob),
        }
        pending_items[pid] = (rel, item, manifest, m_blob)

    for rel in to_delete:
        st_entry = state_by_path[rel]
        pid = st_entry.path_id
        item = {
            "path": pid,
            "op": "delete",
            "base_version": st_entry.base_version,
        }
        pending_items[pid] = (rel, item, None, None)

    had_conflicts = False
    active_pids = list(pending_items.keys())
    reupload_done = False

    for _round in range(3):
        if not active_pids:
            break
        next_round_pids: list[str] = []
        for i in range(0, len(active_pids), 200):
            batch_pids = active_pids[i : i + 200]
            batch_items = [pending_items[pid][1] for pid in batch_pids]
            results = client.commit_batch(batch_items, cfg.client_id, uuid4().hex)
            for pid, res in zip(batch_pids, results):
                rel, item, manifest, m_blob = pending_items[pid]
                status = res["status"]
                if status in ("applied", "noop", "replayed"):
                    ver = int(res["file"]["version"])
                    if item["op"] == "delete":
                        state.delete_entry(rel)
                    else:
                        assert manifest is not None
                        state.upsert_entry(
                            StateEntry(
                                path=rel,
                                path_id=pid,
                                base_version=ver,
                                plaintext_sha256=manifest["plaintext_sha256"],
                                size=int(manifest["size"]),
                                mtime_ns=int(manifest["mtime_ns"]),
                            )
                        )
                elif status == "conflict":
                    current = res.get("current")
                    if current is None:
                        had_conflicts = True
                        continue
                    cur_ver = int(current["version"])
                    if current["deleted"]:
                        rem_sha = None
                        rem_manifest = None
                    else:
                        rem_blob = client.get_blob(current["blob_sha256"])
                        rem_manifest = decrypt_manifest(keys, pid, rem_blob)
                        rem_sha = rem_manifest["plaintext_sha256"]

                    st_entry = state_by_path.get(rel)
                    base_sha = st_entry.plaintext_sha256 if st_entry is not None else None
                    local_sha = manifest["plaintext_sha256"] if manifest is not None else None
                    re_action = plan(base_sha, local_sha, True, rem_sha)

                    if re_action == Action.PUSH:
                        item["base_version"] = cur_ver
                        next_round_pids.append(pid)
                    elif re_action == Action.ADOPT and manifest is not None:
                        state.upsert_entry(
                            StateEntry(
                                path=rel,
                                path_id=pid,
                                base_version=cur_ver,
                                plaintext_sha256=manifest["plaintext_sha256"],
                                size=int(manifest["size"]),
                                mtime_ns=int(manifest["mtime_ns"]),
                            )
                        )
                    else:
                        had_conflicts = True
                        if allow_conflict_copy and rem_manifest is not None:
                            dest = root / rel
                            if dest.exists():
                                dest.replace(_conflict_path(root, rel, cfg.client_id))
                            _pull_file(
                                root,
                                client,
                                keys,
                                state,
                                rel,
                                pid,
                                rem_manifest,
                                cur_ver,
                                None,
                                cfg.client_id,
                            )
                elif status == "rejected":
                    err_code = (res.get("error") or {}).get("code")
                    if err_code == "blob_missing" and not reupload_done:
                        reupload_done = True
                        if manifest is not None and m_blob is not None:
                            _upload_missing_chunks([c["id"] for c in manifest["chunks"]])
                            client.put_blob(item["blob_sha256"], m_blob)
                        next_round_pids.append(pid)
                    else:
                        raise SyncForgeCLIError(f"Commit rejected for {rel}: {res.get('error')}")
        active_pids = next_round_pids

    if active_pids:
        had_conflicts = True

    return had_conflicts, False


def run_pull(root: Path, *, dry_run: bool = False, verbose: bool = False) -> int:
    """Execute pull command. Returns exit code (0, 1, or 2)."""
    root = Path(root)
    cfg, keys, state = _unlock_keys(root)
    with ServerClient(cfg.server, cfg.namespace) as client:
        had_conflicts, had_skipped = _pull_phase(
            root,
            cfg,
            keys,
            state,
            client,
            allow_conflict_copy=True,
            dry_run=dry_run,
            verbose=verbose,
        )
    return 1 if (had_conflicts or had_skipped) else 0


def run_push(
    root: Path, *, jobs: int = 4, dry_run: bool = False, verbose: bool = False
) -> int:
    """Execute push command. Returns exit code (0, 1, or 2)."""
    root = Path(root)
    cfg, keys, state = _unlock_keys(root)
    with ServerClient(cfg.server, cfg.namespace) as client:
        had_conflicts, had_skipped = _push_phase(
            root,
            cfg,
            keys,
            state,
            client,
            allow_conflict_copy=False,
            jobs=jobs,
            dry_run=dry_run,
            verbose=verbose,
        )
    return 1 if (had_conflicts or had_skipped) else 0


def run_sync(
    root: Path, *, jobs: int = 4, dry_run: bool = False, verbose: bool = False
) -> int:
    """Execute pull-then-push sync. Returns exit code (0, 1, or 2)."""
    root = Path(root)
    cfg, keys, state = _unlock_keys(root)
    with ServerClient(cfg.server, cfg.namespace) as client:
        pull_conflicts, pull_skipped = _pull_phase(
            root,
            cfg,
            keys,
            state,
            client,
            allow_conflict_copy=True,
            dry_run=dry_run,
            verbose=verbose,
        )
        push_conflicts, push_skipped = _push_phase(
            root,
            cfg,
            keys,
            state,
            client,
            allow_conflict_copy=True,
            jobs=jobs,
            dry_run=dry_run,
            verbose=verbose,
        )
    return 1 if (pull_conflicts or pull_skipped or push_conflicts or push_skipped) else 0
