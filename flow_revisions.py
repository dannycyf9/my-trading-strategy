"""Order upstream revisions independently of the local archive append order."""


def aggregate_key(row):
    return str(row.get("aggregate_id") or row.get("id") or row.get("trade_id") or "").strip()


def is_busted(row):
    flag = row.get("is_busted", row.get("isBusted", False))
    return (str(flag).strip().lower() not in {"false", "0", "none", ""}
            or str(row.get("kind", "")).lower() in {"bust", "cancel", "cancelled"})


def revision_rank(row):
    """Unsequenced cancellations and malformed sequence numbers fail closed."""
    seq = row.get("revision_seq", row.get("revisionSeq"))
    bust = int(is_busted(row))
    if seq is None:
        return (bust, -1, bust)
    if not str(seq).isascii() or not str(seq).isdigit() or len(str(seq)) > 20:
        return (1, -1, 1)
    return (0, int(seq), bust)


def scan_candidates(rows, book, session):
    """Reduce a complete poll before evaluating any alert. Persist upstream watermarks."""
    grouped = {}
    for i, row in enumerate(rows):
        key = aggregate_key(row)
        rank = revision_rank(row)
        if not key and rank != (0, -1, 0):
            continue
        slot = key or i
        if slot not in grouped or rank >= grouped[slot][0]:
            grouped[slot] = rank, row
    for key, (rank, row) in grouped.items():
        if isinstance(key, str):
            name = f"flow_revision:{session}:{key}"
            prior = book.get_meta(name)
            if prior and rank <= tuple(map(int, prior.split(","))):
                continue
            if rank != (0, -1, 0):
                book.set_meta(name, ",".join(map(str, rank)))
        if not rank[2]:
            yield row
