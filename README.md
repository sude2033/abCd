TemperatureMapper.java
package temperature_analysis;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class TemperatureMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private Text year = new Text();
    private IntWritable temperature = new IntWritable();

    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String[] data = value.toString().split("\\s+");

        if (data.length == 2) {
            year.set(data[0]);
            temperature.set(Integer.parseInt(data[1]));
            context.write(year, temperature);
        }
    }
}
TemperatureReducer.java
package temperature_analysis;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class TemperatureReducer extends Reducer<Text, IntWritable, Text, Text> {
    private Text result = new Text();

    public void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {
        int sum = 0;
        int count = 0;
        int max = Integer.MIN_VALUE;
        int min = Integer.MAX_VALUE;

        for (IntWritable value : values) {
            int temp = value.get();
            sum += temp;
            count++;
            if (temp > max)
                max = temp;
            if (temp < min)
                min = temp;
        }

        float average = (float) sum / count;
        result.set("Avg=" + average + "\tMax=" + max + "\tMin=" + min);
        context.write(key, result);
    }
}
TemperatureDriver.java
package temperature_analysis;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TemperatureDriver {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "temperature_analysis");

        job.setJarByClass(TemperatureDriver.class);
        job.setMapperClass(TemperatureMapper.class);
        job.setReducerClass(TemperatureReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
Execute
Save all files; export the Eclipse project as a JAR file to /home/cloudera/temperature_analysis.jar.

Terminal:
cd /home/cloudera
ls
nano temperature.txt
Input — temperature.txt:
2023 20
2023 30
2024 31
2024 32
2025 18
Save and close Nano, then run:
hdfs dfs -mkdir -p /home/cloudera/input
hdfs dfs -put temperature.txt /home/cloudera/input
hdfs dfs -ls /home/cloudera/input
hadoop jar temperature_analysis.jar temperature_analysis.TemperatureDriver /home/cloudera/input /home/cloudera/output
hdfs dfs -cat /home/cloudera/output/part-r-00000
Expected result for the actual input (the printed result in the manual uses different data):
2023    Avg=25.0    Max=30    Min=20
2024    Avg=31.5    Max=32    Min=31
2025    Avg=18.0    Max=18    Min=18
For a repeat run, choose a new HDFS output path; Hadoop rejects an existing output directory.
Experiment 2 — Sales Analysis using Hadoop MapReduce (pages 15–18)
Eclipse setup
Package: sales_analysis. Create the following three classes in a new project with the same Hadoop JARs, or in a new package of the Experiment 1 project.
SalesMapper.java
package sales_analysis;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class SalesMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private Text product = new Text();
    private IntWritable amount = new IntWritable();

    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String[] data = value.toString().split("\\s+");

        if (data.length == 2) {
            product.set(data[0]);
            amount.set(Integer.parseInt(data[1]));
            context.write(product, amount);
        }
    }
}
SalesReducer.java
package sales_analysis;

import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class SalesReducer extends Reducer<Text, IntWritable, Text, Text> {
    private Text result = new Text();

    public void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {
        int totalSales = 0;

        for (IntWritable value : values) {
            totalSales += value.get();
        }

        result.set("Total Sales = " + totalSales);
        context.write(key, result);
    }
}
SalesDriver.java
package sales_analysis;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class SalesDriver {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "sales_analysis");

        job.setJarByClass(SalesDriver.class);
        job.setMapperClass(SalesMapper.class);
        job.setReducerClass(SalesReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
Execute
Export the Eclipse project to /home/cloudera/sales_analysis.jar.

Terminal:
cd /home/cloudera
ls
nano sales.txt
Input — sales.txt:
Laptop 50000
Mobile 20000
Laptop 30000
Mobile 25000
Tablet 15000
Laptop 10000
Tablet 5000
Save and close Nano, then run:
hdfs dfs -mkdir -p /home/cloudera/sales
hdfs dfs -put sales.txt /home/cloudera/sales
hdfs dfs -ls /home/cloudera/sales
hadoop jar sales_analysis.jar sales_analysis.SalesDriver /home/cloudera/sales /home/cloudera/sales_output
hdfs dfs -cat /home/cloudera/sales_output/part-r-00000
Expected:
Laptop    Total Sales = 90000
Mobile    Total Sales = 45000
Tablet    Total Sales = 20000
Experiment 3 — Hive Temperature Analysis (page 19)
Terminal:
cd /home/cloudera
nano temperature3.txt
Input — temperature3.txt:
2023 35
2023 36
2023 34
2024 38
2024 40
2024 37
Save and close Nano, then start Hive:
hive
HiveQL program
CREATE DATABASE WeatherDB;

USE WeatherDB;

CREATE TABLE Temperature (
    temp_year INT,
    temp_value INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ' ';

LOAD DATA LOCAL INPATH '/home/cloudera/temperature3.txt'
OVERWRITE INTO TABLE Temperature;

SELECT * FROM Temperature;

SELECT temp_year, AVG(temp_value) AS average_temperature
FROM Temperature
GROUP BY temp_year;

SELECT temp_year, MAX(temp_value) AS maximum_temperature,
       MIN(temp_value) AS minimum_temperature
FROM Temperature
GROUP BY temp_year;

SELECT temp_year, AVG(temp_value) AS average_temperature,
       MAX(temp_value) AS maximum_temperature,
       MIN(temp_value) AS minimum_temperature
FROM Temperature
GROUP BY temp_year
ORDER BY temp_year;

INSERT OVERWRITE DIRECTORY '/home/cloudera/weather_output'
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
SELECT temp_year, AVG(temp_value),
       MAX(temp_value), MIN(temp_value)
FROM Temperature
GROUP BY temp_year
ORDER BY temp_year;

EXIT;
Terminal:
hdfs dfs -ls /home/cloudera/weather_output
hdfs dfs -cat /home/cloudera/weather_output/*
