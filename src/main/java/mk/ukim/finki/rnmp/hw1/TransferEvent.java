package mk.ukim.finki.rnmp.hw1;

/**
 * One token transfer. A Flink POJO: public class, public no-arg constructor, public fields.
 * JSON fields are mapped by name.
 */
public class TransferEvent {
    public String token;
    public String symbol;
    public String from;
    public String to;
    public double amount;
    public String tx;
    public long block;
    public long timestamp;  // event time, epoch millis
    public long arrivalTime;

    public TransferEvent() {}

    @Override
    public String toString() {
        return String.format("%-5s %,18.2f block %d happened %s", symbol, amount, block, Common.time(timestamp));
    }
}
