package com.example.datax;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Paths;

/**
 * DataX 作业运行器
 * 
 * 说明：DataX通常通过命令行运行，这里提供Java代码示例
 * 实际使用时需要：
 * 1. 下载DataX完整包：https://github.com/alibaba/DataX
 * 2. 使用命令行运行：python datax.py job.json
 * 
 * 本示例演示如何通过Java代码调用DataX
 */
public class DataXJobRunner {

    private static final String DATAX_HOME = System.getenv("DATAX_HOME");
    private static final String DATAX_PYTHON = DATAX_HOME != null 
        ? DATAX_HOME + "/bin/datax.py" 
        : "/opt/datax/bin/datax.py";

    public static void main(String[] args) {
        if (args.length < 1) {
            System.out.println("Usage: DataXJobRunner <job-config-file>");
            System.out.println("Example: DataXJobRunner mysql-to-hdfs.json");
            System.exit(1);
        }

        String jobConfigFile = args[0];
        String jobPath = "src/main/resources/job/" + jobConfigFile;

        // 检查配置文件是否存在
        File jobFile = new File(jobPath);
        if (!jobFile.exists()) {
            System.err.println("Job config file not found: " + jobPath);
            System.exit(1);
        }

        System.out.println("Starting DataX job: " + jobConfigFile);
        System.out.println("Job config path: " + jobFile.getAbsolutePath());

        try {
            // 方式1：通过命令行调用DataX（推荐）
            runDataXByCommand(jobFile.getAbsolutePath());
            
            // 方式2：通过Java API调用（需要DataX完整包）
            // runDataXByAPI(jobFile.getAbsolutePath());
            
        } catch (Exception e) {
            System.err.println("Failed to run DataX job: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }

    /**
     * 通过命令行运行DataX
     */
    private static void runDataXByCommand(String jobPath) throws Exception {
        ProcessBuilder processBuilder = new ProcessBuilder(
            "python",
            DATAX_PYTHON,
            jobPath
        );
        
        processBuilder.redirectErrorStream(true);
        Process process = processBuilder.start();

        // 读取输出
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                System.out.println(line);
            }
        }

        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new RuntimeException("DataX job failed with exit code: " + exitCode);
        }

        System.out.println("DataX job completed successfully!");
    }

    /**
     * 通过Java API运行DataX（需要DataX完整包）
     * 注意：DataX的Engine类需要从DataX完整包中获取
     */
    private static void runDataXByAPI(String jobPath) throws Exception {
        // 读取配置文件
        String jobContent = new String(Files.readAllBytes(Paths.get(jobPath)));
        
        // 解析JSON配置
        // com.alibaba.datax.core.Engine.entry(jobContent);
        
        System.out.println("Note: This method requires DataX complete package.");
        System.out.println("Please use command line method instead.");
    }
}
