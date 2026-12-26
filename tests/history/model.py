"""Bounded single-key checker for fresh clients. Each attempt has its own interval."""
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class Attempt:
    start: int
    end: int
    op: str
    key: str
    client: str = ""
    request: int = 0
    value: str = ""
    expected: int = 0
    status: str = "PENDING"
    revision: int = 0
    result: str = ""


def check(history):
    """Search real-time-compatible orders. PENDING has no known completion."""
    events = tuple(history)
    if len({e.key for e in events}) != 1 or any(e.end < e.start for e in events):
        return False
    # A lost reply may take effect any time after invocation. Candidate versions
    # need only include observed versions and the smallest unused one.
    observed = {n for e in events for n in (e.revision, e.expected) if n}
    predecessors = [sum(1 << j for j, p in enumerate(events)
                        if p.status != "PENDING" and p.end < e.start) for e in events]

    @lru_cache(None)
    def search(left, value, rev, high, clients):
        if not left:
            return True
        for i, e in enumerate(events):
            bit = 1 << i
            if not left & bit or predecessors[i] & left:
                continue
            rest = left ^ bit
            pending = e.status == "PENDING"
            if pending and search(rest, value, rev, high, clients):
                return True
            actual = (e.status, e.revision, e.result)
            if e.op == "get":
                if (not e.request and actual == ("OK" if rev else "NOT_FOUND", rev, value)
                        and search(rest, value, rev, high, clients)):
                    return True
                continue
            if not e.client or e.op not in ("put", "delete", "cas"):
                continue
            records = dict(clients)
            last, args, cached = records.get(e.client, (0, None, None))
            cmd = (e.op, e.key, e.value, e.expected)
            if e.request != last + 1:
                if e.request == last and cmd == args:
                    answer = cached
                else:
                    answer = ("STALE_REQUEST" if 0 < e.request < last else "INVALID", 0, "")
                if actual == answer and search(rest, value, rev, high, clients):
                    return True
                continue
            if e.op == "cas" and e.expected != rev:
                answers = [("CONFLICT", rev, "")]
            elif e.op == "delete" and not rev:
                answers = [("NOT_FOUND", 0, "")]
            else:
                versions = observed | {high + 1} if pending else {e.revision}
                answers = [("OK", n, "") for n in versions if n > high]
            for answer in answers:
                if not pending and answer != actual:
                    continue
                records[e.client] = (e.request, cmd, answer)
                state = value, rev, high
                if answer[0] == "OK":
                    state = ("", 0, answer[1]) if e.op == "delete" else (e.value, answer[1], answer[1])
                if search(rest, *state, tuple(sorted(records.items()))):
                    return True
        return False

    return search((1 << len(events)) - 1, "", 0, 0, ())
