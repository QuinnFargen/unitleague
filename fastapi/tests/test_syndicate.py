import pytest

from routers.syndicate import needs_payment


@pytest.mark.parametrize("membership,prepaid,owed", [
    ("pro", 0, False), ("free", 1, False), ("free", 0, True),
])
def test_needs_payment(membership, prepaid, owed):
    assert needs_payment(membership, prepaid) is owed
