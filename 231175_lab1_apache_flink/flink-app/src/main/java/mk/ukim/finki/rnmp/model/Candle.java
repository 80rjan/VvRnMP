package mk.ukim.finki.rnmp.model;

/** Output of the analytics module: an OHLCV candle of one symbol for one event-time window. */
public class Candle {
    public String symbol;
    public long windowStart;
    public long windowEnd;
    /** windowStart as ISO-8601 UTC, for humans. */
    public String window;

    public double open;
    public double high;
    public double low;
    public double close;
    /** Close vs open, percent. */
    public double changePct;
    /** (high - low) / open, percent: how volatile the minute was. */
    public double rangePct;

    public long trades;
    /** Traded base volume (e.g. BTC). */
    public double volume;
    /** Traded quote volume in USDT. */
    public double quoteVolume;
    /** Volume-weighted average price. */
    public double vwap;
    /** USDT volume of trades where the taker bought / sold. */
    public double takerBuyQuote;
    public double takerSellQuote;
    /** takerBuyQuote / quoteVolume: above 0.5 = buyers were more aggressive. */
    public double takerBuyRatio;
    /** Largest single trade in USDT. */
    public double maxTradeQuote;

    /** Processing (wall-clock) time when the window fired. Not part of the result itself. */
    public long emittedAt;

    public Candle() {
    }
}
