--- PRG 2 ---

import java.io.IOException;
import java.util.HashMap;
import org.apache.hadoop.conf.*;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
public class MatMul {
public static class MatrixMapper extends
Mapper<LongWritable,Text, Text, Text>
{
public void map(LongWritable key, Text value, Context
context)
throws IOException, InterruptedException {
Configuration conf = context.getConfiguration();
int m = Integer.parseInt(conf.get("m"));
int p = Integer.parseInt(conf.get("p"));
String line = value.toString();
String[] indicesAndValue = line.split(",");
Text outputKey = new Text(); //object for output key
Text outputValue = new Text(); // object for output
key
if (indicesAndValue[0].equals("M"))
{
for (int k = 0; k < p; k++)
{
outputKey.set(indicesAndValue[1] + "," +
k);
outputValue.set("M," + indicesAndValue[2]
+ "," + indicesAndValue[3]);
context.write(outputKey, outputValue);
}
}
else
{
for (int i = 0; i < m; i++)
{
outputKey.set(i + "," +
indicesAndValue[2]);
outputValue.set("N," + indicesAndValue[1]
+ "," + indicesAndValue[3]);
context.write(outputKey, outputValue);
}
}
}
}
public static class MatrixReducer extends Reducer<Text, Text,
Text, Text>
{
public void reduce(Text key, Iterable<Text> values,
Context context)
throws IOException, InterruptedException
{
String[] value;
HashMap<Integer, Float> hashA = new HashMap<Integer,
Float>();
HashMap<Integer, Float> hashB = new HashMap<Integer,
Float>();
for (Text val : values)
{
value = val.toString().split(",");
if (value[0].equals("M"))
hashA.put(Integer.parseInt(value[1]),Float.parseFloat(value[2]))
;
else
hashB.put(Integer.parseInt(value[1]),
Float.parseFloat(value[2]));
}
int n =
Integer.parseInt(context.getConfiguration().get("n"));
float result = 0.0f;
for (int j = 0; j < n; j++)
{
float a_ij = hashA.containsKey(j) ?
hashA.get(j) : 0.0f;
float b_jk = hashB.containsKey(j) ?
hashB.get(j) : 0.0f;
result += a_ij * b_jk;
}
if (result != 0.0f)
context.write(null, new Text(key.toString() +
"," + Float.toString(result)));
}
}
public static void main(String[] args) throws Exception
{
Configuration conf = new Configuration(); // M is an mby-n matrix; N is an n-by-p matrix
conf.set("m", "2");
conf.set("n", "2");
conf.set("p", "2");
Job job = Job.getInstance(conf, "MatrixMultiplication");
job.setJarByClass(MatMul.class);
job.setOutputKeyClass(Text.class);
job.setOutputValueClass(Text.class);
job.setMapperClass(MatrixMapper.class);
job.setReducerClass(MatrixReducer.class);
job.setInputFormatClass(TextInputFormat.class);
job.setOutputFormatClass(TextOutputFormat.class);
FileInputFormat.addInputPath(job, new Path(args[0]));
FileOutputFormat.setOutputPath(job, new Path(args[1]));
job.waitForCompletion(true);
}
}

[cloudera@quickstart Desktop]$ hadoop dfs -mkdir /matin
[cloudera@quickstart Desktop]$ hadoop dfs -copyFromLocal matrix.txt /matin
[cloudera@quickstart Desktop]$ hadoop dfs -cat /user/root/matin/matrix.txt
[cloudera@quickstart Desktop]$ hadoop jar MatMul.jar MatMul /user/root/matin
/user/root/matout
[cloudera@quickstart Desktop]$ hadoop dfs -cat /user/root/matout/part-r-00000




















--- PRG 3 ---

import java.io.IOException;
import java.util.Iterator;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.conf.Configuration;
public class MyMaxMin {
//Mapper
public static class MaxTemperatureMapper extends
Mapper<LongWritable, Text, Text, Text> {
@Override
public void map(LongWritable arg0, Text Value, Context
context)
throws IOException, InterruptedException {
//Converting the record (single line) to String and
storing it in a String variable line
String line = Value.toString();
//Checking if the line is not empty
if (!(line.length() == 0))
{
 String date = line.substring(6, 14); //date
float temp_Max = Float.parseFloat(line.substring(39,
45).trim()); //maximum temperature
float temp_Min = Float.parseFloat(line.substring(47,
53).trim()); //minimum temperature
//if maximum temperature is greater than 35 , its a hot day
if (temp_Max > 35.0) {
context.write(new Text("Hot Day " + date),new
Text(String.valueOf(temp_Max))); // Hot day
 }
//if minimum temperature is less than 10 , its a cold day
if (temp_Min < 10) {
context.write(new Text("Cold Day " + date),new
Text(String.valueOf(temp_Min))); // Cold day
 }
}
}
}
//Reducer
public static class MaxTemperatureReducer extends
Reducer<Text, Text, Text, Text> {
public void reduce(Text Key, Iterator<Text> Values,
Context context)
throws IOException, InterruptedException {
//putting all the values in temperature variable of
type String
String temperature = Values.next().toString();
context.write(Key, new Text(temperature));
}
}
public static void main(String[] args) throws Exception {
//reads the default configuration of cluster from the configuration
xml files
Configuration conf = new Configuration();
//Initializing the job with the default configuration of the cluster
Job job = new Job(conf, "weather example");

job.setJarByClass(MyMaxMin.class); //Assigning the driver
job.setMapOutputKeyClass(Text.class); //Key type coming
out of mapper
job.setMapOutputValueClass(Text.class); //value type
coming out of mapper
job.setMapperClass(MaxTemperatureMapper.class);
//Defining the mapper class name
job.setReducerClass(MaxTemperatureReducer.class);
//Defining the reducer class name
//Defining input Format class which is responsible to
parse the dataset into a key value pair
job.setInputFormatClass(TextInputFormat.class);
//Defining output Format class which is responsible to
parse the dataset into a key value pair
job.setOutputFormatClass(TextOutputFormat.class);
//setting the second argument as a path in a path variable
Path OutputPath = new Path(args[1]);
//Configuring the input path from the filesystem into the
job
FileInputFormat.addInputPath(job, new Path(args[0]));
//Configuring the output path from the filesystem into the
job
FileOutputFormat.setOutputPath(job, new Path(args[1]));
//deleting the context path automatically from hdfs so
that we don't have delete it explicitly
OutputPath.getFileSystem(conf).delete(OutputPath);
//exiting the job only if the flag value becomes false
System.exit(job.waitForCompletion(true) ? 0 : 1);
}
}

Right click on your project -> Export -> Java - > JAR file -> Select
your file -> select export destination ->Desktop -> Finish

[cloudera@quickstart ~]$ hdfs dfs –mkdir /maxinput
[cloudera@quickstart ~]$ cd Desktop
[cloudera@quickstart Desktop]$ hdfs dfs -copyFromLocal datafileofweather.txt /maxinput
[cloudera@quickstart Desktop]$ hdfs jar MaxTemp.jar MyMaxMin /maxinput /maxoutput
[cloudera@quickstart Desktop]$ hdfs dfs -cat /maxoutput/part-r-00000










-- PRG 4 ---

import java.io.IOException;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.*;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
public class MovieTagsJoin {
public static class MovieMapper extends Mapper<LongWritable,
Text, Text, Text> {
public void map(LongWritable key, Text value, Context
context)
throws IOException, InterruptedException {
String line = value.toString();
if (key.get() == 0 && line.contains("movieId"))
return; // skip header
String[] fields = line.split(",", 3); //
movieId,title,genres
if (fields.length >= 2) {
String movieId = fields[0].trim();
String title = fields[1].trim();
context.write(new Text(movieId), new
Text("MOVIE::" + title));
}
}
}
public static class TagMapper extends Mapper<LongWritable, Text,
Text, Text> {
public void map(LongWritable key, Text value, Context
context)
throws IOException, InterruptedException {
String line = value.toString(); // Read the line from
the tags.txt
if (key.get() == 0 && line.contains("userId"))
return; // skip header
String[] fields = line.split(",", 4); //
userId,movieId,tag,timestamp
if (fields.length >= 3) {
String movieId = fields[1].trim();
String tag = fields[2].trim();
context.write(new Text(movieId), new
Text("TAG::" + tag));
}
}
}
public static class JoinReducer extends Reducer<Text, Text,
Text, Text> {
public void reduce(Text key, Iterable<Text> values,
Context context)
throws IOException, InterruptedException {
String movieTitle = null;
List<String> tags = new ArrayList<>();
for (Text val : values) {
String value = val.toString();
if (value.startsWith("MOVIE::"))
movieTitle = value.substring(7);
else if (value.startsWith("TAG::"))
tags.add(value.substring(5));
}
if (movieTitle != null && !tags.isEmpty()) {
context.write(new Text(movieTitle), new
Text("," + tags));
}
}
}
public static void main(String[] args) throws Exception {
Configuration conf = new Configuration();
Job job = Job.getInstance(conf, "Movie Tags Join");
job.setJarByClass(MovieTagsJoin.class);
// Set Mappers
MultipleInputs.addInputPath(job, new Path(args[0]),
TextInputFormat.class, MovieMapper.class);
MultipleInputs.addInputPath(job, new Path(args[1]),
TextInputFormat.class, TagMapper.class);
job.setReducerClass(JoinReducer.class);
// Output Types
job.setOutputKeyClass(Text.class);
job.setOutputValueClass(Text.class);
FileOutputFormat.setOutputPath(job, new Path(args[2]));
job.waitForCompletion(true);
}
}

[cloudera@quickstart ~]$ hdfs dfs -mkdir /movie
[cloudera@quickstart ~]$ hdfs dfs -mkdir /tag
[cloudera@quickstart ~]$ cd Desktop
[cloudera@quickstart Desktop]$ hdfs dfs -copyFromLocal Movie.txt /movie
[cloudera@quickstart Desktop]$ hdfs dfs -copyFromLocal Tags.txt /tag
[cloudera@quickstart Desktop]$ hdfs dfs -cat /movie/Movie.txt












--- PRG 6 ---

--load data
students = LOAD '/user/root/pigdata/students.txt' USING
PigStorage(',') AS (id:int, name:chararray, dept:chararray,
marks:int);
-- Filter students with marks > 80
high_scorers = FILTER students BY marks > 80;
-- Sort all students by marks descending
sorted_students = ORDER students BY marks DESC;
--Project only name and marks
projected = FOREACH students GENERATE name, marks;
-- Group by department and find average marks
grouped = GROUP students BY dept;
average_marks = FOREACH grouped GENERATE group AS department,
AVG(students.marks) AS avg_marks;
STORE sorted_students INTO '/user/root/pigoutput/sorted_students'
USING PigStorage(',');
STORE high_scorers INTO '/user/root/pigoutput/high_scorers' USING
PigStorage(',');
STORE projected INTO '/user/root/pigoutput/projected' USING
PigStorage(',');
STORE average_marks INTO '/user/root/pigoutput/average_marks' USING
PigStorage(',');

[cloudera@quickstart ~]$ hdfs dfs -mkdir /user/root/pigdata
[cloudera@quickstart ~]$ hdfs dfs -copyFromLocal students.txt /user/root/pigdata
[cloudera@quickstart ~]$ hdfs dfs -cat /user/root/pigdata/students.txt
[cloudera@quickstart ~]$ pig -x mapreduce PigExample.pig /user/root/pigdata/studets.txt
[cloudera@quickstart ~]$ hdfs dfs -ls /user/root/pigoutput
[cloudera@quickstart ~]$ hdfs dfs -ls /user/root/pigoutput/projected
[cloudera@quickstart ~]$ hdfs dfs -ls /user/root/pigoutput/average_marks
[cloudera@quickstart ~]$ hdfs dfs -ls /user/root/pigoutput/high_scorers[cloudera@quickstart ~]$ hdfs dfs -ls /user/root/pigoutput/sorted_students
[cloudera@quickstart ~]$ hdfs dfs -cat /user/root/pigoutput/average_marks/part-r-00000
[cloudera@quickstart ~]$ hdfs dfs -cat /user/root/pigoutput/high_scorers/part-m-00000
[cloudera@quickstart ~]$ hdfs dfs -cat /user/root/pigoutput/projected/part-m-00000
[cloudera@quickstart ~]$ hdfs dfs -cat /user/root/pigoutput/sorted_students/part-r-00000















--- PRG 8 ---

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;
public class WordCount {
 public static void main(String [] args) throws Exception
 {
 Configuration c=new Configuration();
 String[] files=new GenericOptionsParser(c,args).getRemainingArgs();
 Path input=new Path(files[0]);
 Path output=new Path(files[1]);
 Job j=new Job(c,"wordcount");
 j.setJarByClass(WordCount.class);
 j.setMapperClass(MapForWordCount.class);
 j.setReducerClass(ReduceForWordCount.class);
 j.setOutputKeyClass(Text.class);
 j.setOutputValueClass(IntWritable.class);
 FileInputFormat.addInputPath(j, input);
 FileOutputFormat.setOutputPath(j, output);
 System.exit(j.waitForCompletion(true)?0:1);
 }
public static class MapForWordCount extends Mapper<LongWritable, Text, Text,
IntWritable>{
 public void map(LongWritable key, Text value, Context con) throws
IOException, InterruptedException
 {
 String line = value.toString();
 String[] words=line.split(" ");
 for(String word: words )
 {
 Text outputKey = new Text(word.toUpperCase().trim());
 IntWritable outputValue = new IntWritable(1);
 con.write(outputKey, outputVal);
 }
 }
}
public static class ReduceForWordCount extends Reducer<Text, IntWritable,
Text,
IntWritable>
{
 public void reduce(Text word, Iterable<IntWritable> values, Context con)
throws IOException, InterruptedException
 {
 int sum = 0;
 for(IntWritable value : values)
 {
 sum += value.get();
 }
 con.write(word, new IntWritable(sum));
 }
}
}


[cloudera@quickstart ~]$ hdfs dfs -mkdir /input_wordCount
[cloudera@quickstart ~]$ cd Desktop
[cloudera@quickstart ~]$ hdfs dfs -copyFromLocal word.txt /input_wordCount
[cloudera@quickstart ~]$ hdfs dfs -cat /input_wordCount/word.txt
[cloudera@quickstart ~]$ hdfs dfs -ls /input_wordCount
[cloudera@quickstart ~]$ hadoop jar WordCount.jar WordCount /input_wordCount /output_dir
[cloudera@quickstart ~]$ hdfs dfs -cat /output_dir/*


from pyspark.sql import SparkSession
# Create Spark session
spark = SparkSession.builder \
.master("local") \
.appName("word_count") \
.getOrCreate()
# Get SparkContext from SparkSession
sc = spark.sparkContext
# Read the input file
text_file = sc.textFile("/content/sample_data/word.txt")
# Word count logic
counts = (text_file
.flatMap(lambda line: line.split()) # split by whitespace
.filter(lambda word: word != "") # remove empty words
.map(lambda word: (word, 1)) # map each word to (word, 1)
.reduceByKey(lambda x, y: x + y)) # reduce by key
# Collect and print output
output = counts.collect()
for (word, count) in output:
print(f"{word}: {count}")


