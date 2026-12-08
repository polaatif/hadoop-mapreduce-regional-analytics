package task12;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

public class RegionCombiner extends Reducer<Text, StoreWritable, Text, StoreWritable> {
    private final StoreWritable result = new StoreWritable();
    @Override
    protected void reduce(Text key, Iterable<StoreWritable> values, Context context)
            throws IOException, InterruptedException {
        long totalVisitors = 0;
        int  storeCount    = 0;
        // Locally sum all records for this region on this node
        for (StoreWritable val : values) {
            totalVisitors += val.getTotalVisitors();
            storeCount    += val.getStoreCount();
        }
        // Emit one pre-aggregated record per region per node
        result.setTotalVisitors(totalVisitors);
        result.setStoreCount(storeCount);
        context.write(key, result);
    }
}
