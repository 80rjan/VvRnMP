package mk.ukim.finki.rnmp.analytics;

import mk.ukim.finki.rnmp.model.Candle;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;

/**
 * Runs once per window when the watermark passes the window end. Receives the single pre-aggregated
 * accumulator and adds what only the window knows: the key and the window bounds.
 */
public class CandleWindowFunction
        extends ProcessWindowFunction<CandleAccumulator, Candle, String, TimeWindow> {

    @Override
    public void process(String symbol, Context ctx, Iterable<CandleAccumulator> accs, Collector<Candle> out) {
        CandleAccumulator a = accs.iterator().next();
        TimeWindow w = ctx.window();

        Candle c = new Candle();
        c.symbol = symbol;
        c.windowStart = w.getStart();
        c.windowEnd = w.getEnd();
        c.window = Instant.ofEpochMilli(w.getStart()).toString();
        c.open = a.openPrice;
        c.high = a.high;
        c.low = a.low;
        c.close = a.closePrice;
        c.changePct = round((a.closePrice - a.openPrice) / a.openPrice * 100, 4);
        c.rangePct = round((a.high - a.low) / a.openPrice * 100, 4);
        c.trades = a.count;
        c.volume = round(a.volume, 8);
        c.quoteVolume = round(a.quoteVolume, 2);
        c.vwap = round(a.quoteVolume / a.volume, 6);
        c.takerBuyQuote = round(a.takerBuyQuote, 2);
        c.takerSellQuote = round(a.quoteVolume - a.takerBuyQuote, 2);
        c.takerBuyRatio = round(a.takerBuyQuote / a.quoteVolume, 4);
        c.maxTradeQuote = round(a.maxTradeQuote, 2);
        c.emittedAt = System.currentTimeMillis();
        out.collect(c);
    }

    static double round(double v, int decimals) {
        double f = Math.pow(10, decimals);
        return Math.round(v * f) / f;
    }
}
