package task12;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

public class StoreReducer extends Reducer<Text, StoreWritable, Text, Text> {

    @Override
    protected void reduce(Text region, Iterable<StoreWritable> values, Context context)
            throws IOException, InterruptedException {

        long totalVisitors = 0;
        int storeCount = 0;

        for (StoreWritable value : values) {
            totalVisitors += value.getTotalVisitors();
            storeCount += value.getStoreCount();
        }

        double avgVisitors = 0;
        if (storeCount > 0) {
            avgVisitors = (double) totalVisitors / storeCount;
        }

        String output = String.format("Total Visitors: %d\tStores: %d\tAvg Visitors: %.2f",
                totalVisitors, storeCount, avgVisitors);
        context.write(region, new Text(output));
    }
}
