package mk.ukim.finki.rnmp.analytics;

import mk.ukim.finki.rnmp.model.Trade;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Incremental aggregation of trades into a candle: each trade is folded into the accumulator as it
 * arrives, so the window keeps one small object per symbol instead of every trade.
 */
public class CandleAggregate implements AggregateFunction<Trade, CandleAccumulator, CandleAccumulator> {

    @Override
    public CandleAccumulator createAccumulator() {
        return new CandleAccumulator();
    }

    @Override
    public CandleAccumulator add(Trade t, CandleAccumulator acc) {
        acc.count++;
        if (t.ts < acc.openTs || (t.ts == acc.openTs && t.tradeId < acc.openTradeId)) {
            acc.openTs = t.ts;
            acc.openTradeId = t.tradeId;
            acc.openPrice = t.price;
        }
        if (t.ts > acc.closeTs || (t.ts == acc.closeTs && t.tradeId > acc.closeTradeId)) {
            acc.closeTs = t.ts;
            acc.closeTradeId = t.tradeId;
            acc.closePrice = t.price;
        }
        acc.high = Math.max(acc.high, t.price);
        acc.low = Math.min(acc.low, t.price);
        acc.volume += t.qty;
        acc.quoteVolume += t.quoteQty;
        if (t.takerBuy()) {
            acc.takerBuyQuote += t.quoteQty;
        }
        acc.maxTradeQuote = Math.max(acc.maxTradeQuote, t.quoteQty);
        return acc;
    }

    @Override
    public CandleAccumulator getResult(CandleAccumulator acc) {
        return acc;
    }

    /** Only needed by merging windows (session windows); kept so the assigner can be swapped. */
    @Override
    public CandleAccumulator merge(CandleAccumulator a, CandleAccumulator b) {
        if (b.count == 0) {
            return a;
        }
        if (a.count == 0) {
            return b;
        }
        CandleAccumulator m = new CandleAccumulator();
        m.count = a.count + b.count;
        boolean aOpens = a.openTs < b.openTs || (a.openTs == b.openTs && a.openTradeId <= b.openTradeId);
        CandleAccumulator first = aOpens ? a : b;
        m.openTs = first.openTs;
        m.openTradeId = first.openTradeId;
        m.openPrice = first.openPrice;
        boolean aCloses = a.closeTs > b.closeTs || (a.closeTs == b.closeTs && a.closeTradeId >= b.closeTradeId);
        CandleAccumulator last = aCloses ? a : b;
        m.closeTs = last.closeTs;
        m.closeTradeId = last.closeTradeId;
        m.closePrice = last.closePrice;
        m.high = Math.max(a.high, b.high);
        m.low = Math.min(a.low, b.low);
        m.volume = a.volume + b.volume;
        m.quoteVolume = a.quoteVolume + b.quoteVolume;
        m.takerBuyQuote = a.takerBuyQuote + b.takerBuyQuote;
        m.maxTradeQuote = Math.max(a.maxTradeQuote, b.maxTradeQuote);
        return m;
    }
}
