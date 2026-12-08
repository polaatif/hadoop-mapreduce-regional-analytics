package task12;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Usage: hadoop jar regional-analytics.jar task12.Task12Driver <input> <output> [--no-combiner]
 */
public class Task12Driver {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: Task12Driver <input> <output> [--no-combiner]");
            System.exit(2);
        }
        boolean useCombiner = !(args.length > 2 && args[2].equals("--no-combiner"));

        Job job = Job.getInstance(new Configuration(), "regional store analytics");
        job.setJarByClass(Task12Driver.class);

        job.setMapperClass(RegionMapper.class);
        if (useCombiner) {
            job.setCombinerClass(RegionCombiner.class);
        }
        job.setPartitionerClass(RegionPartitioner.class);
        job.setReducerClass(StoreReducer.class);
        job.setNumReduceTasks(4); // one reducer per region

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(StoreWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
