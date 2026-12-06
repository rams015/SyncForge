# SyncForge Roadmap

- [x] Stream uploads to avoid loading large files into memory.
- [x] Add content-addressed deduplication and missing-blob verification.
- [x] Add immutable file versions, tombstones, and version history.
- [x] Add optimistic concurrency control (HTTP 409) for conflict detection.
- [x] Add incremental sync protocol (`changes`/`head`), atomic batch commits, and idempotency keys.
- [x] Add integration, atomicity, model-based, and multi-threaded concurrency tests.
- [ ] Build E2EE CLI Client.
- [ ] Migrate metadata store to PostgreSQL.
- [ ] Add chunk upload sessions and resume tokens.
- [ ] Add user authentication, authorization, and per-user storage isolation.
- [ ] Add encryption-at-rest strategy and backup/restore tests.
