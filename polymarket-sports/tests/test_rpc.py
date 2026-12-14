"""Multicall3 aggregate3 encoding round trip, against an independent ABI decoder and encoder."""

import spike as S

CALLS = [
    (
        "0x4d97dcd97ec945f40cf65f87097ace5ea0476045",
        "0x00fdd58e" + "0" * 24 + "11" * 20 + format(7, "064x"),
    ),
    (
        "0x4d97dcd97ec945f40cf65f87097ace5ea0476045",
        "0x00fdd58e" + "0" * 24 + "22" * 20 + format(9, "064x"),
    ),
    (
        "0x4d97dcd97ec945f40cf65f87097ace5ea0476045",
        "0x00fdd58e" + "0" * 24 + "33" * 20 + format(7, "064x"),
    ),
]


def _word(b: bytes, at: int) -> int:
    return int.from_bytes(b[at : at + 32], "big")


def _parse_calldata(calldata: str) -> list[tuple[str, int, bytes]]:
    """Decode aggregate3 calldata into (target, allowFailure, callData) tuples."""
    b = bytes.fromhex(calldata[2:])
    assert b[:4].hex() == S.AGGREGATE3[2:]
    b = b[4:]
    base = _word(b, 0)
    n = _word(b, base)
    out = []
    for i in range(n):
        el = base + 32 + _word(b, base + 32 + 32 * i)
        target = "0x" + b[el + 12 : el + 32].hex()
        boff = el + _word(b, el + 64)
        size = _word(b, boff)
        out.append((target, _word(b, el + 32), b[boff + 32 : boff + 32 + size]))
    return out


def _encode_results(results: list[tuple[bool, bytes]]) -> str:
    """ABI encoding of Result[] = (bool success, bytes returnData)[] as returned by aggregate3."""

    def word(n: int) -> bytes:
        return n.to_bytes(32, "big")

    elems = []
    for ok, data in results:
        padded = data + b"\0" * (-len(data) % 32)
        elems.append(word(int(ok)) + word(0x40) + word(len(data)) + padded)
    offsets, pos = [], 32 * len(elems)
    for e in elems:
        offsets.append(word(pos))
        pos += len(e)
    body = word(0x20) + word(len(elems)) + b"".join(offsets) + b"".join(elems)
    return "0x" + body.hex()


def test_aggregate3_calldata_round_trips():
    parsed = _parse_calldata(S._aggregate3_calldata(CALLS))
    assert parsed == [(t.lower(), 1, bytes.fromhex(d[2:])) for t, d in CALLS]


def test_aggregate3_results_decode_round_trip():
    balances = [7, 0, 2**200 + 5]
    results = [(True, b.to_bytes(32, "big")) for b in balances]
    results[1] = (False, b"")
    decoded = S._decode_aggregate3(_encode_results(results))
    assert decoded == [(ok, data) for ok, data in results]
    assert [int.from_bytes(d, "big") for ok, d in decoded if ok] == [7, 2**200 + 5]


def test_api_rows_raises_when_cursor_is_missing(monkeypatch):
    page = {"data": [{"x": 1}], "pagination": {"has_more": True, "next_cursor": ""}}
    monkeypatch.setattr(S, "api_get", lambda path, params: page)
    try:
        S.api_rows("/trades", {})
    except RuntimeError:
        return
    raise AssertionError("api_rows must raise when has_more is true without a cursor")
