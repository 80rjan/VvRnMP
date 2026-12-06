package mk.ukim.finki.rnmp.alerts;

import mk.ukim.finki.rnmp.model.Alert;
import mk.ukim.finki.rnmp.model.Trade;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MarketAlertFunctionTest {

    private static final long T0 = 1_792_065_600_000L; // 2026-10-15T12:00:00Z
    private KeyedOneInputStreamOperatorTestHarness<String, Trade, Alert> h;
    private long tradeId;

    @BeforeEach
    void setUp() throws Exception {
        // 1% in 60 s, follow-up after 300 s, whale >= 100k
        h = ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                new MarketAlertFunction(1.0, 60_000, 300_000, 100_000), t -> t.symbol, Types.STRING);
    }

    @AfterEach
    void tearDown() throws Exception {
        h.close();
    }

    private void trade(long offsetMs, double price, double qty) throws Exception {
        Trade t = new Trade("BTCUSDT", ++tradeId, price, qty, false, T0 + offsetMs);
        h.processElement(t, t.ts);
    }

    private List<Alert> alerts() {
        return h.extractOutputValues();
    }

    @Test
    void pumpInsideWindowThenSustained() throws Exception {
        trade(0, 100.0, 0.01);
        trade(10_000, 99.5, 0.01);     // window low
        trade(30_000, 100.6, 0.01);    // +1.1% from the low -> PUMP
        assertEquals(1, alerts().size());
        Alert pump = alerts().get(0);
        assertEquals(Alert.PUMP, pump.type);
        assertEquals(99.5, pump.referencePrice);

        trade(200_000, 100.5, 0.01);   // still up when the follow-up is due
        trade(400_000, 95.0, 0.01);    // after the deadline: must be ignored by the follow-up
        h.processWatermark(T0 + 30_000 + 300_000);
        Alert follow = alerts().get(1);
        assertEquals(Alert.MOVE_SUSTAINED, follow.type);
        assertEquals(pump.alertId, follow.alertId);
        assertEquals(100.5, follow.price);
    }

    @Test
    void dumpThenReverted() throws Exception {
        trade(0, 100.0, 0.01);
        trade(20_000, 98.9, 0.01);     // -1.1% from the high -> DUMP
        assertEquals(Alert.DUMP, alerts().get(0).type);
        trade(100_000, 99.9, 0.01);    // bounced back most of the way
        h.processWatermark(T0 + 20_000 + 300_000);
        assertEquals(Alert.MOVE_REVERTED, alerts().get(1).type);
    }

    @Test
    void slowMoveAcrossWindowsIsNoAlert() throws Exception {
        trade(0, 100.0, 0.01);
        trade(50_000, 100.6, 0.01);
        trade(70_000, 101.2, 0.01);    // new window starts here (>= 60 s after the first)
        trade(100_000, 101.5, 0.01);
        assertTrue(alerts().isEmpty());
    }

    @Test
    void timerDoesNotFireBeforeWatermark() throws Exception {
        trade(0, 100.0, 0.01);
        trade(5_000, 101.5, 0.01);     // PUMP
        h.processWatermark(T0 + 5_000 + 299_999);
        assertEquals(1, alerts().size());
        h.processWatermark(T0 + 5_000 + 300_000);
        assertEquals(2, alerts().size());
    }

    @Test
    void delayedTradeFromBeforeTheWindowDoesNotRepeatTheAlert() throws Exception {
        trade(0, 100.0, 0.01);
        trade(10_000, 98.9, 0.01);     // DUMP, new window starts at 10 s
        trade(8_000, 100.0, 0.01);     // arrives late, from before the new window
        trade(11_000, 98.85, 0.01);    // would be another -1.1% if the late trade counted
        assertEquals(1, alerts().size());
    }

    @Test
    void twoAlertsGetTwoFollowUps() throws Exception {
        trade(0, 100.0, 0.01);
        trade(1_000, 101.1, 0.01);     // PUMP, window restarts at 101.1
        trade(2_000, 102.3, 0.01);     // PUMP again
        h.processWatermark(Long.MAX_VALUE); // end of input: all timers fire
        assertEquals(List.of(Alert.PUMP, Alert.PUMP, Alert.MOVE_SUSTAINED, Alert.MOVE_SUSTAINED),
                alerts().stream().map(a -> a.type).toList());
    }

    @Test
    void whaleTradesAreCounted() throws Exception {
        trade(0, 100_000.0, 1.5);      // 150k USDT
        trade(1_000, 100_000.0, 0.5);  // 50k: not a whale
        trade(2_000, 100_000.0, 2.0);  // 200k
        List<Alert> a = alerts();
        assertEquals(2, a.size());
        assertEquals(Alert.WHALE_BUY, a.get(0).type);
        assertTrue(a.get(1).message.contains("whale #2"));
    }
}
