from enum import Enum


class Action(str, Enum):
    """Sync action for a single path."""

    NOOP = "NOOP"
    PUSH = "PUSH"
    PUSH_DELETE = "PUSH_DELETE"
    PULL = "PULL"
    DELETE_LOCAL = "DELETE_LOCAL"
    ADOPT = "ADOPT"
    CONFLICT = "CONFLICT"


def plan(
    base_sha: str | None,
    local_sha: str | None,
    remote_changed: bool,
    remote_sha: str | None,
) -> Action:
    """Pure 3-way sync planner. None denotes absent/deleted."""
    local_changed = local_sha != base_sha

    if not local_changed and not remote_changed:
        return Action.NOOP
    if local_changed and not remote_changed:
        return Action.PUSH if local_sha is not None else Action.PUSH_DELETE
    if not local_changed and remote_changed:
        return Action.PULL if remote_sha is not None else Action.DELETE_LOCAL

    # Both local and remote changed
    if local_sha == remote_sha:
        return Action.ADOPT
    if local_sha is None:
        return Action.PULL
    if remote_sha is None:
        return Action.PUSH
    return Action.CONFLICT
