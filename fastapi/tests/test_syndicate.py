from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from routers.syndicate import _enter_open, needs_payment
from routers.txn import _check_bets


class FakeConn:
    """Answers each execute() with the next canned row and records its params."""
    def __init__(self, *rows):
        self.rows, self.params = list(rows), []

    def execute(self, _query, params):
        self.params.append(params)
        row = self.rows.pop(0)
        return SimpleNamespace(fetchone=lambda: row)


@pytest.mark.parametrize("membership,prepaid,owed", [
    ("pro", 0, False), ("free", 1, False), ("free", 0, True),
])
def test_needs_payment(membership, prepaid, owed):
    assert needs_payment(membership, prepaid) is owed


def _open(**kw):
    return SimpleNamespace(**{"syndicate_id": 7, "league_id": 2, "yr": 2026, "start_units": None, "is_completed": False, **kw})


def test_enter_open_logs_season_and_grants_100():
    conn = FakeConn((1,), SimpleNamespace(_mapping={}))
    _enter_open(conn, 1, _open())
    assert conn.params[0]["season_id"] == 202026
    assert conn.params[1]["unit"] == 100
    assert conn.params[1]["syndicate_id"] == 7


@pytest.mark.parametrize("conn,syndicate", [
    (FakeConn(), _open(is_completed=True)),  # season over
    (FakeConn(None), _open()),               # already joined: the UPDATE matches nothing
])
def test_enter_open_rejected(conn, syndicate):
    with pytest.raises(HTTPException) as e:
        _enter_open(conn, 1, syndicate)
    assert e.value.status_code == 409


def test_bet_needs_a_runner_in_the_syndicate():
    with pytest.raises(HTTPException) as e:
        _check_bets(FakeConn(None), 1, 0, ["hash"])
    assert e.value.status_code == 403
