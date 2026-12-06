package mk.ukim.finki.rnmp.alerts;

/**
 * Keyed state: the current observation window of one symbol for PUMP/DUMP detection.
 * It starts at a trade and lasts {@code moveWindowMs} of event time; it keeps the lowest and
 * highest price seen in it and when they happened.
 */
public class MoveWindow {
    public long startTs;
    public double low;
    public long lowTs;
    public double high;
    public long highTs;

    public MoveWindow() {
    }

    public static MoveWindow startingAt(long ts, double price) {
        MoveWindow w = new MoveWindow();
        w.startTs = ts;
        w.low = price;
        w.lowTs = ts;
        w.high = price;
        w.highTs = ts;
        return w;
    }

    public void add(long ts, double price) {
        if (price < low) {
            low = price;
            lowTs = ts;
        }
        if (price > high) {
            high = price;
            highTs = ts;
        }
    }
}
