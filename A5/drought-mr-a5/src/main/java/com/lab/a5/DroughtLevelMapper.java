package com.lab.a5;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Mapper：解析 CSV 行，提取 station_id、record_date、precip。
 * Key = station_id，Value = record_date + "\t" + precip
 */
public class DroughtLevelMapper extends Mapper<LongWritable, Text, Text, Text> {

    // 对象复用：Mapper 的 map() 每行调用一次，复用 Key/Value 对象避免频繁创建
    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        String[] cols = line.split(",", -1);

        // CSV 列索引（与 A3 建表时的字段顺序一致）
        String stationId = cols[0];       // station_id
        String recordDate = cols[1];      // record_date
        String precipStr = cols[5];       // precip (PRECTOT)

        // 跳过空值
        if (precipStr == null || precipStr.isEmpty()) {
            return;
        }

        outKey.set(stationId);
        outValue.set(recordDate + "\t" + precipStr);
        context.write(outKey, outValue);
        // 注意：context.write() 后，框架立即序列化输出，
        // 后续对 outKey/outValue 的覆写不会污染已输出的数据
    }
}