package com.neuf.mssqllogsync.sink;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.neuf.mssqllogsync.event.ChangeEvent;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * v1 sink that simply prints each {@link ChangeEvent} as a JSON line on stdout.
 */
public class ConsolePrintSink extends RichSinkFunction<ChangeEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ConsolePrintSink.class);

    private transient ObjectMapper mapper;

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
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
