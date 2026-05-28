package com.neuf.mssqllogsync;

import com.neuf.mssqllogsync.config.ConfigLoader;
import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import com.neuf.mssqllogsync.sink.ConsolePrintSink;
import com.neuf.mssqllogsync.source.FnDblogSource;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Flink job entry-point.
 *
 * <p>Usage:
 * <pre>
 *   flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
 *       mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
 *       [path/to/application.yaml]
 * </pre>
 */
public class MsSqlLogAnalysisJob {

    private static final Logger LOG = LoggerFactory.getLogger(MsSqlLogAnalysisJob.class);

    public static void main(String[] args) throws Exception {
        String configPath = (args != null && args.length > 0) ? args[0] : null;
        SyncConfig config = ConfigLoader.load(configPath);

        Configuration flinkCfg = new Configuration();
        // When running through `mvn exec:java` the application classes already live on
        // the system classloader, so we need parent-first resolution to avoid
        // ClassNotFoundException on Flink core classes inside the MiniCluster.
        flinkCfg.setString("classloader.resolve-order", "parent-first");
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(flinkCfg);
        env.setParallelism(config.getFlink().getParallelism());
        env.enableCheckpointing(config.getFlink().getCheckpointIntervalMs(), CheckpointingMode.AT_LEAST_ONCE);

        DataStream<ChangeEvent> source = env
                .addSource(new FnDblogSource(config))
                .setParallelism(1)
                .name("MSSQL-fn_dblog-Source")
                .uid("mssql-fn-dblog-source");

        RichSinkFunction<ChangeEvent> sink = buildSink(config.getSink());
        source.addSink(sink)
                .setParallelism(1)
                .name("Console-Print-Sink")
                .uid("console-print-sink");

        LOG.info("Submitting Flink job: MSSQL Log Analysis v2 (sink={})", config.getSink().getType());
        env.execute("mssql-log-analysis-job-v2");
    }

    /** Resolve a sink implementation from configuration. Only "console" is wired today. */
    private static RichSinkFunction<ChangeEvent> buildSink(SyncConfig.SinkConfig sinkCfg) {
        String type = sinkCfg.getType();
        if (type == null || "console".equalsIgnoreCase(type)) {
            return new ConsolePrintSink(sinkCfg.getConsole());
        }
        LOG.warn("Sink type '{}' is not implemented yet; falling back to console.", type);
        return new ConsolePrintSink(sinkCfg.getConsole());
    }
}
