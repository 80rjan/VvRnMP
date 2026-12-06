package mk.ukim.finki.rnmp.alerts;

import mk.ukim.finki.rnmp.model.Alert;
import mk.ukim.finki.rnmp.model.Trade;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Event-driven module, run separately for every symbol (keyed stream).
 *
 * <ol>
 *   <li><b>PUMP / DUMP</b> (state): the price rose at least {@code movePct}% above the lowest price
 *       (or fell that much below the highest) of the current observation window of
 *       {@code moveWindowMs} event time. After an alert the window restarts at that trade.</li>
 *   <li><b>MOVE_SUSTAINED / MOVE_REVERTED</b> (state + event-time timer): {@code followUpMs} after a
 *       PUMP/DUMP a timer fires and checks the last price before that moment. If at least half of the
 *       move is still there the move is SUSTAINED, otherwise it REVERTED (a fake-out).</li>
 *   <li><b>WHALE_BUY / WHALE_SELL</b> (state): a single trade worth at least {@code whaleUsd} USDT,
 *       with how many whales this symbol has had so far.</li>
 * </ol>
 *
 * The decisions depend only on event timestamps and on the order in which a symbol's trades arrive
 * (one Kafka partition, so always the same order), never on when watermarks happen to advance.
 * That is why the results do not depend on whether the job reads from earliest or latest.
 */
public class MarketAlertFunction extends KeyedProcessFunction<String, Trade, Alert> {

    private final double movePct;
    private final long moveWindowMs;
    private final long followUpMs;
    private final double whaleUsd;

    private transient ValueState<MoveWindow> window;
    /** PUMP/DUMP alerts waiting for their follow-up timer, keyed by alert id. */
    private transient MapState<String, FollowUp> followUps;
    private transient ValueState<Long> alertSeq;
    private transient ValueState<Long> whaleCount;

    public MarketAlertFunction(double movePct, long moveWindowMs, long followUpMs, double whaleUsd) {
        this.movePct = movePct;
        this.moveWindowMs = moveWindowMs;
        this.followUpMs = followUpMs;
        this.whaleUsd = whaleUsd;
    }

    @Override
    public void open(OpenContext openContext) {
        window = getRuntimeContext().getState(new ValueStateDescriptor<>("moveWindow", MoveWindow.class));
        followUps = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("followUps", String.class, FollowUp.class));
        alertSeq = getRuntimeContext().getState(new ValueStateDescriptor<>("alertSeq", Long.class));
        whaleCount = getRuntimeContext().getState(new ValueStateDescriptor<>("whaleCount", Long.class));
    }

    @Override
    public void processElement(Trade t, Context ctx, Collector<Alert> out) throws Exception {
        detectWhale(t, out);
        trackFollowUps(t);
        detectMove(t, ctx, out);
    }

    private void detectWhale(Trade t, Collector<Alert> out) throws Exception {
        if (t.quoteQty < whaleUsd) {
            return;
        }
        long n = (whaleCount.value() == null ? 0 : whaleCount.value()) + 1;
        whaleCount.update(n);
        String side = t.takerBuy() ? "buy" : "sell";
        Alert a = alert(t.symbol, t.takerBuy() ? Alert.WHALE_BUY : Alert.WHALE_SELL, t.ts, t.price);
        a.referencePrice = t.price;
        a.quoteQty = round(t.quoteQty, 2);
        a.message = String.format(Locale.ROOT, "%s whale %s: %,.0f USDT at %s (whale #%d for this symbol)",
                t.symbol, side, t.quoteQty, fmt(t.price), n);
        out.collect(a);
    }

    /** Remember, for each pending follow-up, the latest price at or before its deadline. */
    private void trackFollowUps(Trade t) throws Exception {
        List<Map.Entry<String, FollowUp>> changed = new ArrayList<>();
        for (Map.Entry<String, FollowUp> e : followUps.entries()) {
            FollowUp f = e.getValue();
            if (t.ts <= f.alertTs + followUpMs && t.ts >= f.lastTs) {
                f.lastTs = t.ts;
                f.lastPrice = t.price;
                changed.add(e);
            }
        }
        for (Map.Entry<String, FollowUp> e : changed) {
            followUps.put(e.getKey(), e.getValue());
        }
    }

    private void detectMove(Trade t, Context ctx, Collector<Alert> out) throws Exception {
        MoveWindow w = window.value();
        if (w == null || t.ts - w.startTs >= moveWindowMs) {
            window.update(MoveWindow.startingAt(t.ts, t.price));
            return;
        }
        if (t.ts < w.startTs) {
            // A delayed trade from before this window: that period was already evaluated. Letting its
            // (older) price into the window would compare against stale prices and repeat alerts.
            return;
        }
        w.add(t.ts, t.price);

        double risePct = (t.price - w.low) / w.low * 100;
        double dropPct = (w.high - t.price) / w.high * 100;
        String type = null;
        double base = 0;
        long baseTs = 0;
        if (risePct >= movePct && w.lowTs <= t.ts) {
            type = Alert.PUMP;
            base = w.low;
            baseTs = w.lowTs;
        } else if (dropPct >= movePct && w.highTs <= t.ts) {
            type = Alert.DUMP;
            base = w.high;
            baseTs = w.highTs;
        }
        if (type == null) {
            window.update(w);
            return;
        }

        double changePct = (t.price - base) / base * 100;
        Alert a = alert(t.symbol, type, t.ts, t.price);
        a.referencePrice = base;
        a.changePct = round(changePct, 4);
        a.message = String.format(Locale.ROOT, "%s %s %+.2f%% in %.0fs (%s -> %s)",
                t.symbol, type, changePct, (t.ts - baseTs) / 1000.0, fmt(base), fmt(t.price));
        out.collect(a);

        // Schedule the follow-up: an event-time timer, fires once the watermark passes the deadline.
        FollowUp f = new FollowUp();
        f.alertId = a.alertId;
        f.type = type;
        f.alertTs = t.ts;
        f.alertPrice = t.price;
        f.basePrice = base;
        f.lastPrice = t.price;
        f.lastTs = t.ts;
        followUps.put(f.alertId, f);
        ctx.timerService().registerEventTimeTimer(t.ts + followUpMs);

        // Start a fresh observation window, so one move gives one alert.
        window.update(MoveWindow.startingAt(t.ts, t.price));
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        // Every follow-up whose deadline has been reached (at the end of a bounded input the final
        // watermark fires all remaining timers at once).
        List<FollowUp> due = new ArrayList<>();
        for (FollowUp f : followUps.values()) {
            if (f.alertTs + followUpMs <= timestamp) {
                due.add(f);
            }
        }
        due.sort((x, y) -> Long.compare(x.alertTs, y.alertTs));
        for (FollowUp f : due) {
            followUps.remove(f.alertId);
            out.collect(followUp(f, ctx.getCurrentKey()));
        }
    }

    private Alert followUp(FollowUp f, String symbol) {
        long deadline = f.alertTs + followUpMs;
        double move = f.alertPrice - f.basePrice;
        double kept = (f.lastPrice - f.basePrice) / move; // 1 = held fully, 0 = back to the start
        boolean sustained = kept >= 0.5;
        double sinceAlertPct = (f.lastPrice - f.alertPrice) / f.alertPrice * 100;

        Alert a = new Alert();
        a.alertId = f.alertId;
        a.symbol = symbol;
        a.type = sustained ? Alert.MOVE_SUSTAINED : Alert.MOVE_REVERTED;
        a.eventTime = deadline;
        a.time = Instant.ofEpochMilli(deadline).toString();
        a.price = f.lastPrice;
        a.referencePrice = f.alertPrice;
        a.changePct = round(sinceAlertPct, 4);
        a.message = String.format(Locale.ROOT, "%s %s %ds after %s %s: price %s -> %s (%+.2f%%), %.0f%% of the move kept",
                a.symbol, sustained ? "move held" : "move faded", followUpMs / 1000, f.type, f.alertId,
                fmt(f.alertPrice), fmt(f.lastPrice), sinceAlertPct, kept * 100);
        a.emittedAt = System.currentTimeMillis();
        return a;
    }

    private Alert alert(String symbol, String type, long ts, double price) throws Exception {
        long seq = (alertSeq.value() == null ? 0 : alertSeq.value()) + 1;
        alertSeq.update(seq);
        Alert a = new Alert();
        a.alertId = symbol + "-" + seq;
        a.symbol = symbol;
        a.type = type;
        a.eventTime = ts;
        a.time = Instant.ofEpochMilli(ts).toString();
        a.price = price;
        a.emittedAt = System.currentTimeMillis();
        return a;
    }

    private static String fmt(double price) {
        return String.format(Locale.ROOT, price >= 100 ? "%.2f" : "%.4f", price);
    }

    private static double round(double v, int decimals) {
        double f = Math.pow(10, decimals);
        return Math.round(v * f) / f;
    }
}
