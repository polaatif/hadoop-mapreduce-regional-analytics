package task12;

import org.apache.hadoop.io.Writable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Custom Writable that carries two values through the shuffle:
 * the visitor total and how many stores contributed to it.
 * write() and readFields() must use the same field order.
 */
public class StoreWritable implements Writable {

    private long totalVisitors;
    private int storeCount;

    public StoreWritable() {
    }

    public StoreWritable(long totalVisitors, int storeCount) {
        this.totalVisitors = totalVisitors;
        this.storeCount = storeCount;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(totalVisitors);
        out.writeInt(storeCount);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        totalVisitors = in.readLong();
        storeCount = in.readInt();
    }

    public long getTotalVisitors() { return totalVisitors; }
    public void setTotalVisitors(long totalVisitors) { this.totalVisitors = totalVisitors; }
    public int getStoreCount() { return storeCount; }
    public void setStoreCount(int storeCount) { this.storeCount = storeCount; }

    @Override
    public String toString() {
        return totalVisitors + "\t" + storeCount;
    }
}
