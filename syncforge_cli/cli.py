import argparse
from pathlib import Path
import sys

from syncforge_cli.crypto import DEFAULT_CHUNK_SIZE
from syncforge_cli.engine import init_client, run_pull, run_push, run_sync, status_client
from syncforge_cli.errors import SyncForgeCLIError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="syncforge",
        description="SyncForge end-to-end encrypted file synchronization client",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize a SyncForge vault in a directory")
    p_init.add_argument("--server", required=True, help="SyncForge server base URL")
    p_init.add_argument("--dir", default=".", help="Local directory to initialize")
    p_init.add_argument("--from-keyfile", default=None, help="Import an existing keyfile")
    p_init.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help=f"Chunk size in bytes (default: {DEFAULT_CHUNK_SIZE})",
    )

    p_status = sub.add_parser("status", help="Show offline local changes vs sync state")
    p_status.add_argument("--dir", default=".", help="Local SyncForge directory")

    for name, help_text in [
        ("push", "Encrypt and upload local changes"),
        ("pull", "Download and decrypt remote changes"),
        ("sync", "Pull remote changes then push local changes"),
    ]:
        p_cmd = sub.add_parser(name, help=help_text)
        p_cmd.add_argument("--dir", default=".", help="Local SyncForge directory")
        p_cmd.add_argument("--dry-run", action="store_true", help="Print plan without modifying anything")
        p_cmd.add_argument("--jobs", type=int, default=4, help="Parallel chunk upload workers")
        p_cmd.add_argument("--verbose", action="store_true", help="Print per-file actions")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    root = Path(args.dir)

    try:
        if args.command == "init":
            cfg = init_client(
                root=root,
                server=args.server,
                from_keyfile=Path(args.from_keyfile) if args.from_keyfile else None,
                chunk_size=args.chunk_size,
            )
            print(f"Initialized SyncForge vault (namespace={cfg.namespace})")
            return 0
        if args.command == "status":
            st = status_client(root)
            for p in st.new:
                print(f"new:      {p}")
            for p in st.modified:
                print(f"modified: {p}")
            for p in st.deleted:
                print(f"deleted:  {p}")
            for s in st.skipped:
                print(f"skipped:  {s.path} ({s.reason})")
            return 1 if st.skipped else 0
        if args.command == "push":
            return run_push(root, jobs=args.jobs, dry_run=args.dry_run, verbose=args.verbose)
        if args.command == "pull":
            return run_pull(root, dry_run=args.dry_run, verbose=args.verbose)
        if args.command == "sync":
            return run_sync(root, jobs=args.jobs, dry_run=args.dry_run, verbose=args.verbose)
    except SyncForgeCLIError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
