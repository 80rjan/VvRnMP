package mk.ukim.finki.rnmp.analytics;

/**
 * Running state of one candle while its window is open. Open and close are chosen by event time
 * (ties broken by trade id), not by arrival order, so out-of-order trades do not change the result.
 */
public class CandleAccumulator {
    public long count;

    public double openPrice;
    public long openTs = Long.MAX_VALUE;
    public long openTradeId;

    public double closePrice;
    public long closeTs = Long.MIN_VALUE;
    public long closeTradeId;

    public double high = Double.NEGATIVE_INFINITY;
    public double low = Double.POSITIVE_INFINITY;

    public double volume;
    public double quoteVolume;
    public double takerBuyQuote;
    public double maxTradeQuote;

    public CandleAccumulator() {
    }
}
