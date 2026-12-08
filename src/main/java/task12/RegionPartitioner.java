package task12;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class RegionPartitioner extends Partitioner<Text, StoreWritable> {

    @Override
    public int getPartition(Text region, StoreWritable value, int numReduceTasks) {
        String regionStr = region.toString().trim().toLowerCase();

        if (regionStr.equals("north")) {
            return 0;
        } else if (regionStr.equals("south")) {
            return 1;
        } else if (regionStr.equals("east")) {
            return 2;
        } else if (regionStr.equals("west")) {
            return 3;
        } else {
            // Handle unknown regions gracefully by distributing to available reducers
            return Math.abs(regionStr.hashCode()) % numReduceTasks;
        }
    }
}
