"""What the workflow and its activities pass each other: plain dataclasses, ids and decisions only,
never a person's record (it lands in Temporal's history, which keeps it as long as the namespace's
retention). Fetch records inside activities, by id."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Request:
    """The example: a request someone must approve before it's applied."""

    id: str
    tenant: str


@dataclass(frozen=True)
class Decision:
    """A person's decision. The product's API sends it as the `decide` signal after checking the
    person's token and that they may decide this request (never the person who made it)."""

    approved: bool
    by: str  # the person's id (the token's subject)
    reason: str = ""


@dataclass(frozen=True)
class Outcome:
    status: str  # approved | rejected | expired
    by: str = ""
