package mk.ukim.finki.rnmp.model;

/** Output of the event-driven module. */
public class Alert {

    /** Price rose / fell by at least the threshold inside the observation window. */
    public static final String PUMP = "PUMP";
    public static final String DUMP = "DUMP";
    /** Follow-up of a PUMP/DUMP, decided by a timer: did the move hold or fade? */
    public static final String MOVE_SUSTAINED = "MOVE_SUSTAINED";
    public static final String MOVE_REVERTED = "MOVE_REVERTED";
    /** Single very large trade; side = the taker's side. */
    public static final String WHALE_BUY = "WHALE_BUY";
    public static final String WHALE_SELL = "WHALE_SELL";

    /** symbol-sequence number, e.g. BTCUSDT-7. A follow-up carries the id of its PUMP/DUMP. */
    public String alertId;
    public String symbol;
    public String type;
    /** Event time the alert refers to (epoch ms) and the same as ISO-8601 UTC. */
    public long eventTime;
    public String time;

    public double price;
    /** The price the change is measured from (window low/high, or the alert price for follow-ups). */
    public double referencePrice;
    public double changePct;
    /** USDT value (whale alerts). */
    public double quoteQty;
    public String message;

    /** Processing (wall-clock) time when the alert was emitted. Not part of the result itself. */
    public long emittedAt;

    public Alert() {
    }
}
