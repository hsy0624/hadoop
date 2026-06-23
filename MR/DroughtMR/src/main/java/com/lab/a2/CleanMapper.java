package com.lab.a2;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

public class CleanMapper extends Mapper<LongWritable, Text, Text, Text> {
    private MultipleOutputs<Text, Text> mos;
    private Text outKey = new Text();
    private Text outVal = new Text();

    @Override
    protected void setup(Context context) {
        mos = new MultipleOutputs<>(context);
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString();
        String[] cols = line.split(",", -1);
        // 假设有效数据至少有 22 列（根据你的原始 CSV）
        if (cols.length < 22) {
            return;
        }
        // 跳过标题行
        if (cols[0].equals("station_id")) {
            return;
        }
        String stationId = cols[0].trim();
        String date = cols[1].trim();
        String precip = cols[21].trim();  // PRECTOT 列
        if (precip.isEmpty() || "None".equalsIgnoreCase(precip)) {
            // 写入拒绝记录
            outKey.set(stationId);
            outVal.set(date + ",precip_missing");
            mos.write("rejected", outKey, outVal);
            return;
        }
        // 写入清洗后的记录：station_id,date,precip
        outKey.set(stationId);
        outVal.set(date + "," + precip);
        mos.write("cleaned", outKey, outVal);
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        mos.close();
    }
}