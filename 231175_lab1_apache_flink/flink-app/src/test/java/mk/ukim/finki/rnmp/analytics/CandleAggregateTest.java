package mk.ukim.finki.rnmp.analytics;

import mk.ukim.finki.rnmp.model.Trade;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CandleAggregateTest {

    private final CandleAggregate agg = new CandleAggregate();

    @Test
    void openAndCloseFollowEventTimeNotArrivalOrder() {
        CandleAccumulator acc = agg.createAccumulator();
        agg.add(new Trade("X", 2, 101, 1, false, 2_000), acc);
        agg.add(new Trade("X", 3, 103, 1, true, 3_000), acc);
        agg.add(new Trade("X", 1, 100, 2, false, 1_000), acc); // arrives late, but is the first trade
        assertEquals(100, acc.openPrice);
        assertEquals(103, acc.closePrice);
        assertEquals(103, acc.high);
        assertEquals(100, acc.low);
        assertEquals(3, acc.count);
        assertEquals(4, acc.volume);
        assertEquals(301, acc.takerBuyQuote);  // trades 1 and 2: the taker bought
    }

    @Test
    void mergeEqualsSequentialAdd() {
        CandleAccumulator a = agg.createAccumulator();
        CandleAccumulator b = agg.createAccumulator();
        agg.add(new Trade("X", 1, 100, 1, false, 1_000), a);
        agg.add(new Trade("X", 3, 99, 1, true, 3_000), a);
        agg.add(new Trade("X", 2, 105, 1, false, 2_000), b);
        CandleAccumulator m = agg.merge(a, b);
        assertEquals(100, m.openPrice);
        assertEquals(99, m.closePrice);
        assertEquals(105, m.high);
        assertEquals(3, m.count);
    }
}
