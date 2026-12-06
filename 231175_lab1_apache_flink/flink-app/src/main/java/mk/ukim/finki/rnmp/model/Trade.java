package mk.ukim.finki.rnmp.model;

/**
 * One Binance spot trade, as sent by the producer (JSON, Kafka key = symbol).
 * Public fields + no-arg constructor make it a Flink POJO and a plain Jackson bean.
 */
public class Trade {
    public String symbol;
    public long tradeId;
    public double price;
    /** Base asset amount, e.g. BTC. */
    public double qty;
    /** Quote asset amount, i.e. USDT value of the trade (price * qty). */
    public double quoteQty;
    /** true: the buyer was the maker, so the aggressor (taker) was a seller. */
    public boolean isBuyerMaker;
    /** Event time, epoch milliseconds (the original Binance timestamp). */
    public long ts;

    public Trade() {
    }

    public Trade(String symbol, long tradeId, double price, double qty, boolean isBuyerMaker, long ts) {
        this.symbol = symbol;
        this.tradeId = tradeId;
        this.price = price;
        this.qty = qty;
        this.quoteQty = price * qty;
        this.isBuyerMaker = isBuyerMaker;
        this.ts = ts;
    }

    /** The taker bought (pushed the price up). */
    public boolean takerBuy() {
        return !isBuyerMaker;
    }

    @Override
    public String toString() {
        return symbol + "#" + tradeId + "@" + price + " x " + qty + " ts=" + ts;
    }
}
