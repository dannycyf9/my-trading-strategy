"""Retrospective proxies only. Do not use prints as poll receipts or complete NBBO paths."""
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .rules import MAX_QUOTE_AGE, Signal, hours

COLUMNS = ["occurred_at", "contract_symbol", "canceled", "nbbo_bid_usd", "nbbo_ask_usd",
           "nbbo_bid_at", "nbbo_ask_at", "expiration"]


def micros(column):
    return column.cast(pa.timestamp("us", tz="UTC")).cast("int64")


def clean(batch, day):
    op, cl = hours(day)
    c = batch.column
    t = micros(c("occurred_at"))
    ok = pc.and_(pc.invert(c("canceled")), pc.and_(pc.greater_equal(t, int(op * 1e6)),
                                                   pc.less(t, int(cl * 1e6))))
    for side in ("bid", "ask"):
        age = pc.subtract(t, micros(c("nbbo_" + side + "_at")))
        ok = pc.and_(ok, pc.and_(pc.greater_equal(age, 0), pc.less_equal(age, MAX_QUOTE_AGE * 1000000)))
    ok = pc.and_(ok, pc.and_(pc.greater(c("nbbo_bid_usd"), 0),
                              pc.greater_equal(c("nbbo_ask_usd"), c("nbbo_bid_usd"))))
    return batch.filter(ok)


def buckets(file, day):
    """Combine same-contract ask prints in a completed 250 ms interval, across row groups."""
    cols = COLUMNS + ["price_usd", "premium_usd", "underlying_price_usd", "session_volume", "open_interest"]
    parts = []
    with pq.ParquetFile(file) as f:
        conditions = "trade_condition" in f.schema_arrow.names
        if conditions:
            cols.append("trade_condition")
        for batch in f.iter_batches(columns=cols, batch_size=131072):
            c = batch.column
            mask = pc.and_(pc.greater(c("expiration"), day), pc.greater_equal(c("price_usd"), c("nbbo_ask_usd")))
            if conditions:
                # Skip tagged multi-leg, stock-tied and contingent prints when available.
                excluded = pc.match_substring_regex(c("trade_condition"), "^(ML|TL|M[AE]S|SLC|QCC|STOCK)")
                mask = pc.and_(mask, pc.invert(pc.fill_null(excluded, False)))
            subset = clean(batch.filter(mask), day)
            if not len(subset):
                continue
            c = subset.column
            parts.append(pa.table({
                "sym": c("contract_symbol"), "slot": pc.divide(micros(c("occurred_at")), 250000),
                "cents": pc.round(pc.multiply(c("premium_usd").cast("float64"), 100)).cast("int64"),
                "spot": c("underlying_price_usd"), "vol": c("session_volume"), "oi": c("open_interest"),
            }))
    if not parts:
        return
    grouped = pa.concat_tables(parts).group_by(["sym", "slot"], use_threads=False).aggregate(
        [("cents", "sum"), ("spot", "mean"), ("vol", "max"), ("oi", "max")])
    candidates = grouped.filter(pc.and_(pc.greater_equal(grouped["cents_sum"], 15000000),
                                         pc.greater(grouped["vol_max"], grouped["oi_max"])))
    for sym, slot, cents, spot, vol, oi in zip(*[col.to_pylist() for col in candidates.columns]):
        s = Signal(sym, slot / 4, (slot + 1) / 4, cents / 100, spot or 0, vol, oi)
        try:
            if s.eligible():
                yield s
        except ValueError:  # adjusted symbols outside standard OCC format
            continue


def observations(file, day, wanted, target, schema):
    symbols = pa.array(sorted(wanted), type=pa.string())
    with pq.ParquetFile(file) as f, pq.ParquetWriter(target, schema, compression="zstd") as out:
        for batch in f.iter_batches(columns=COLUMNS + ["nbbo_bid_size", "nbbo_ask_size"], batch_size=131072):
            quotes = clean(batch.filter(pc.is_in(batch.column("contract_symbol"), value_set=symbols)), day)
            if not len(quotes):
                continue
            c = quotes.column
            seen = pc.divide(micros(c("occurred_at")).cast("float64"), 1e6)
            at = pc.divide(pc.min_element_wise(micros(c("nbbo_bid_at")), micros(c("nbbo_ask_at"))).cast("float64"), 1e6)
            out.write_table(pa.Table.from_arrays([c("contract_symbol"), seen, at,
                                                  c("nbbo_bid_usd").cast("float64"),
                                                  c("nbbo_ask_usd").cast("float64"),
                                                  c("nbbo_bid_size"), c("nbbo_ask_size")], schema=schema))
