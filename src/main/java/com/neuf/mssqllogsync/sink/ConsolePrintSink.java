package com.neuf.mssqllogsync.sink;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.neuf.mssqllogsync.config.SyncConfig;
import com.neuf.mssqllogsync.event.ChangeEvent;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * v1 sink that simply prints each {@link ChangeEvent} as JSON on stdout.
 * Pretty-printing can be enabled via {@code sink.console.pretty=true}.
 */
public class ConsolePrintSink extends RichSinkFunction<ChangeEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ConsolePrintSink.class);

    private final boolean pretty;
    private transient ObjectMapper mapper;

    public ConsolePrintSink() {
        this(new SyncConfig.ConsoleSinkConfig());
    }

    public ConsolePrintSink(SyncConfig.ConsoleSinkConfig cfg) {
        this.pretty = cfg != null && cfg.isPretty();
    }

    @Override
    public void open(Configuration parameters) {
        ObjectMapper m = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        if (pretty) {
            m.enable(SerializationFeature.INDENT_OUTPUT);
        }
        mapper = m;
    }

    @Override
    public void invoke(ChangeEvent value, Context context) {
        try {
            String json = mapper.writeValueAsString(value);
            // Print to stdout; in cluster mode this lands in the TaskManager .out log
            System.out.println(json);
        } catch (JsonProcessingException ex) {
            LOG.warn("Failed to serialize ChangeEvent: {}", ex.toString());
        }
    }
}
