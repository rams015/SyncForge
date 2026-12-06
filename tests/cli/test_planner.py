import pytest

from syncforge_cli.planner import Action, plan

# Full literal truth table for (base_sha, local_sha, remote_changed, remote_sha) -> Action
# base in {None, "A"}, local in {None, "A", "B"}, remote_changed in {False, True}, remote in {None, "A", "B"}
LITERAL_TABLE = [
    # base=None, remote_changed=False
    (None, None, False, None, Action.NOOP),
    (None, None, False, "A", Action.NOOP),
    (None, None, False, "B", Action.NOOP),
    (None, "A", False, None, Action.PUSH),
    (None, "A", False, "A", Action.PUSH),
    (None, "A", False, "B", Action.PUSH),
    (None, "B", False, None, Action.PUSH),
    (None, "B", False, "A", Action.PUSH),
    (None, "B", False, "B", Action.PUSH),
    # base=None, remote_changed=True
    (None, None, True, None, Action.DELETE_LOCAL),
    (None, None, True, "A", Action.PULL),
    (None, None, True, "B", Action.PULL),
    (None, "A", True, None, Action.PUSH),
    (None, "A", True, "A", Action.ADOPT),
    (None, "A", True, "B", Action.CONFLICT),
    (None, "B", True, None, Action.PUSH),
    (None, "B", True, "A", Action.CONFLICT),
    (None, "B", True, "B", Action.ADOPT),
    # base="A", remote_changed=False
    ("A", None, False, None, Action.PUSH_DELETE),
    ("A", None, False, "A", Action.PUSH_DELETE),
    ("A", None, False, "B", Action.PUSH_DELETE),
    ("A", "A", False, None, Action.NOOP),
    ("A", "A", False, "A", Action.NOOP),
    ("A", "A", False, "B", Action.NOOP),
    ("A", "B", False, None, Action.PUSH),
    ("A", "B", False, "A", Action.PUSH),
    ("A", "B", False, "B", Action.PUSH),
    # base="A", remote_changed=True
    ("A", None, True, None, Action.ADOPT),
    ("A", None, True, "A", Action.PULL),
    ("A", None, True, "B", Action.PULL),
    ("A", "A", True, None, Action.DELETE_LOCAL),
    ("A", "A", True, "A", Action.PULL),
    ("A", "A", True, "B", Action.PULL),
    ("A", "B", True, None, Action.PUSH),
    ("A", "B", True, "A", Action.CONFLICT),
    ("A", "B", True, "B", Action.ADOPT),
]


@pytest.mark.parametrize("base_sha,local_sha,remote_changed,remote_sha,expected", LITERAL_TABLE)
def test_planner_full_truth_table(
    base_sha: str | None,
    local_sha: str | None,
    remote_changed: bool,
    remote_sha: str | None,
    expected: Action,
) -> None:
    assert plan(base_sha, local_sha, remote_changed, remote_sha) == expected


def test_planner_never_destroys_local_edits() -> None:
    for base_sha in (None, "A"):
        for local_sha in (None, "A", "B"):
            for remote_changed in (False, True):
                for remote_sha in (None, "A", "B"):
                    action = plan(base_sha, local_sha, remote_changed, remote_sha)
                    if action == Action.DELETE_LOCAL:
                        assert local_sha == base_sha
                    if action == Action.PULL and local_sha is not None:
                        assert local_sha == base_sha
