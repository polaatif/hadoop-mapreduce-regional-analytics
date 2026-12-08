package task12;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;

public class RegionMapper extends Mapper<LongWritable, Text, Text, StoreWritable> {
    private final Text          regionKey = new Text();
    private final StoreWritable outValue  = new StoreWritable();
    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        // Skip header row and blank lines
        if (line.isEmpty() || line.startsWith("store_id")) {
            return;
        }
        String[] fields = line.split(",");
        // Data validation: must have exactly 5 fields
        if (fields.length != 5) {
            context.getCounter("ERRORS", "MALFORMED_LINE").increment(1);
            return;
        }
        try {
            String region   = fields[1].trim();
            long   visitors = Long.parseLong(fields[2].trim());
            // Validate region is not empty
            if (region.isEmpty()) {
                context.getCounter("ERRORS", "EMPTY_REGION").increment(1);
                return;
            }
            // Validate visitors is non-negative
            if (visitors < 0) {
                context.getCounter("ERRORS", "NEGATIVE_VISITORS").increment(1);
                return;
            }
            // Emit: region -> (visitors, 1 store)
            regionKey.set(region);
            outValue.setTotalVisitors(visitors);
            outValue.setStoreCount(1);
            context.write(regionKey, outValue);
        } catch (NumberFormatException e) {
            context.getCounter("ERRORS", "UNPARSEABLE_NUMBER").increment(1);
        }
    }
}
