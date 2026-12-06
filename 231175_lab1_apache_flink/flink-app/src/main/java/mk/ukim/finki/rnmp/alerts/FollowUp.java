package mk.ukim.finki.rnmp.alerts;

/**
 * Keyed state: a PUMP/DUMP waiting for its follow-up timer. Until the deadline it tracks the
 * price of the latest trade (by event time) that is not after the deadline.
 */
public class FollowUp {
    public String alertId;
    public String type;
    public long alertTs;
    public double alertPrice;
    /** Where the move started: the window low for a PUMP, the window high for a DUMP. */
    public double basePrice;

    public double lastPrice;
    public long lastTs;

    public FollowUp() {
    }
}
