package ru.anovikov;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.rabbitmq.RMQSink;
import org.apache.flink.streaming.connectors.rabbitmq.common.RMQConnectionConfig;
import ru.anovikov.model.LogProcessingPayload;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Flink Streaming Job that reads CEF format files and sends data to RabbitMQ
 */
public class CEFFlinkStreamingJob {

    private static final String RABBITMQ_HOST = "localhost";
    private static final int RABBITMQ_PORT = 5672;
    private static final String RABBITMQ_USERNAME = "guest";
    private static final String RABBITMQ_PASSWORD = "guest";
    private static final String RABBITMQ_VIRTUAL_HOST = "/";
    private static final String RABBITMQ_QUEUE = "cef_events";

    public static void main(String[] args) throws Exception {

        // Set up the streaming execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // ****** Можем устанавливать парралелизм для всей потоковой джобы
        env.setParallelism(2);

        // Configure RabbitMQ connection
        final RMQConnectionConfig connectionConfig = new RMQConnectionConfig.Builder()
                .setHost(RABBITMQ_HOST)
                .setPort(RABBITMQ_PORT)
                .setUserName(RABBITMQ_USERNAME)
                .setPassword(RABBITMQ_PASSWORD)
                .setVirtualHost(RABBITMQ_VIRTUAL_HOST)
                .build();

        // ****** Здесь создаем source - откуда получаем данные, в нашем сервисе получаем из syslog-парсера
        final FileSource<String> source = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path("src/main/resources/example.cef"))
                .processStaticFileSet()
                .build();

        // Read CEF file lines
        DataStream<String> cefLines = env.fromSource(source, WatermarkStrategy.noWatermarks(), "CEF File Source");

        // ****** Здесь идет обработка по сути преобразуем вход в нужный выход, фильтруя, агрегируя и тп, в том числе и statefull, если нужно
        // ****** Параллелизм можно выставлять на весь оператор или даже на отдельные функции, что удобно
        DataStream<LogProcessingPayload> parsedCEF = cefLines
                .filter(line -> line != null && !line.trim().isEmpty())
                .filter(line -> line.startsWith("CEF:")).setParallelism(2)
                .map(new CEFParserFunction()).setParallelism(4);

        // Print to console for debugging
        parsedCEF.print("Parsed CEF");

        // ****** Отправка в RabbitMQ. Опять же паралелизм кастомизируется
        parsedCEF.addSink(new RMQSink<LogProcessingPayload>(
                connectionConfig,
                RABBITMQ_QUEUE,
                new LogProcessingPayloadSerializationSchema()
        )).setParallelism(4);

        // Execute program
        env.execute("CEF to RabbitMQ Streaming Job");
    }

    /**
     * Map function to parse CEF lines to LogProcessingPayload objects
     */
    public static class CEFParserFunction implements MapFunction<String, LogProcessingPayload> {
        @Override
        public LogProcessingPayload map(String cefLine) throws Exception {
            try {
                return CEFParser.parseToPayload(cefLine);
            } catch (Exception e) {
                System.err.println("Error parsing CEF line: " + cefLine + " - " + e.getMessage());
                // Return error payload
                LogProcessingPayload errorPayload = new LogProcessingPayload();
                errorPayload.setName("Parse Error");
                errorPayload.setSeverity("High");
                errorPayload.setOriginalLine(cefLine);
                errorPayload.setTimestamp(System.currentTimeMillis());
                return errorPayload;
            }
        }
    }

    /**
     * Serialization schema for LogProcessingPayload objects to JSON for RabbitMQ
     */
    public static class LogProcessingPayloadSerializationSchema implements SerializationSchema<LogProcessingPayload> {
        private static final ObjectMapper objectMapper = new ObjectMapper();

        @Override
        public byte[] serialize(LogProcessingPayload payload) {
            try {
                return objectMapper.writeValueAsBytes(payload);
            } catch (Exception e) {
                System.err.println("Error serializing LogProcessingPayload: " + e.getMessage());
                return ("{\"error\":\"Serialization failed\",\"timestamp\":" + System.currentTimeMillis() + "}").getBytes();
            }
        }
    }
}