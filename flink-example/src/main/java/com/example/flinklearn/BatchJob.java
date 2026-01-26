package com.example.flinklearn;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.operators.DataSource;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

/**
 * Flink 批处理示例
 * 演示基本的批处理操作
 */
public class BatchJob {

    public static void main(String[] args) throws Exception {
        // 创建批处理执行环境
        ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();

        // 读取数据（示例：从文本文件）
        DataSource<String> text = env.readTextFile("src/main/resources/data/input.txt");

        // 简单的单词计数示例
        text.flatMap(new WordCountSplitter())
                .groupBy(0)
                .sum(1)
                .print();

        // 注意：Flink批处理print()会自动触发执行
    }

    // 简单的单词分割器（示例）
    public static class WordCountSplitter implements FlatMapFunction<String, Tuple2<String, Integer>> {
        @Override
        public void flatMap(String value, Collector<Tuple2<String, Integer>> out) {
            String[] words = value.toLowerCase().split("\\W+");
            for (String word : words) {
                if (word.length() > 0) {
                    out.collect(new Tuple2<>(word, 1));
                }
            }
        }
    }
}
