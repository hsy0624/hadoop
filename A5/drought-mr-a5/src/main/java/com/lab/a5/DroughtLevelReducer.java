package com.lab.a5;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Reducer：收集每个站点的全部降水记录，排序计算百分位数阈值，
 * 然后遍历每条记录判定干旱等级并输出。
 */
public class DroughtLevelReducer extends Reducer<Text, Text, Text, Text> {

    // 对象复用：避免在迭代中反复创建对象
    private final Text outValue = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        List<Record> records = new ArrayList<>(90);    // 预分配合适容量
        List<Double> precipList = new ArrayList<>(90); // 仅用于排序计算分位数

        // ==================== 第一遍迭代：收集全部记录 ====================
        // 【重要】Hadoop 的 Iterable<Text> 迭代器复用同一个 Text 对象
        // 每次 next() 返回的是同一个引用，只是内容被新值覆盖。
        // 因此必须在循环内做深拷贝（new Text(value.toString()) 再解析），
        // 否则 ArrayList 里存的全是同一个对象，最终所有记录的值都一样。
        // 这种对象复用是 Hadoop 减少 GC 压力的核心优化——如果框架为每条
        // 记录创建新对象，9.2M 行数据将产生巨量临时对象，频繁触发 GC。
        for (Text value : values) {
            String[] parts = value.toString().split("\t", -1);
            if (parts.length < 2) continue;

            String date = parts[0];
            double precip = Double.parseDouble(parts[1]);

            records.add(new Record(date, precip));
            precipList.add(precip);
        }

        int n = precipList.size();
        if (n == 0) return;

        // ==================== 计算百分位数阈值 ====================
        Collections.sort(precipList);

        // 线性插值法计算百分位数
        // P_k = 排序后第 (n-1)*k 个位置的值
        double p10 = percentile(precipList, n, 0.10);  // 特旱上限
        double p20 = percentile(precipList, n, 0.20);  // 重旱上限
        double p30 = percentile(precipList, n, 0.30);  // 中旱上限
        double p40 = percentile(precipList, n, 0.40);  // 轻旱上限

        // ==================== 第二遍遍历：判定等级并输出 ====================
        for (Record r : records) {
            String level = classify(r.precip, p10, p20, p30, p40);
            outValue.set(r.date + "\t" + r.precip + "\t" + level);
            context.write(key, outValue);
        }
    }

    /**
     * 线性插值法计算第 k 百分位数
     * @param sorted 已排序的数值列表
     * @param n      列表大小
     * @param k      百分位数（0.0 ~ 1.0）
     * @return 第 k 百分位数值
     */
    private double percentile(List<Double> sorted, int n, double k) {
        double pos = (n - 1) * k;
        int lower = (int) Math.floor(pos);
        int upper = (int) Math.ceil(pos);
        if (lower == upper) {
            return sorted.get(lower);
        }
        double frac = pos - lower;
        return sorted.get(lower) * (1 - frac) + sorted.get(upper) * frac;
    }

    /**
     * 根据降水百分位数划分干旱等级
     */
    private String classify(double precip, double p10, double p20,
                            double p30, double p40) {
        if (precip <= p10) return "特旱";
        if (precip <= p20) return "重旱";
        if (precip <= p30) return "中旱";
        if (precip <= p40) return "轻旱";
        return "无旱";
    }

    /**
     * 内部类：存储一条观测记录（日期 + 降水量）
     */
    private static class Record {
        final String date;
        final double precip;

        Record(String date, double precip) {
            this.date = date;
            this.precip = precip;
        }
    }
}
