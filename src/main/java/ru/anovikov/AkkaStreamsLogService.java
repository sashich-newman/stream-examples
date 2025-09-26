package ru.anovikov;

import akka.NotUsed;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.Behaviors;
import akka.stream.alpakka.amqp.*;
import akka.stream.javadsl.FileIO;
import akka.stream.javadsl.Framing;
import akka.stream.javadsl.Sink;
import akka.stream.javadsl.Source;
import akka.stream.alpakka.amqp.AmqpConnectionDetails;
import akka.stream.alpakka.amqp.javadsl.AmqpSink;
import akka.util.ByteString;
import com.fasterxml.jackson.databind.ObjectMapper;
import ru.anovikov.model.LogProcessingPayload;

import java.nio.file.Paths;
import java.util.concurrent.CompletionStage;

/**
 * Akka Streams service that reads CEF format files and publishes LogProcessingPayload objects to RabbitMQ
 */
public class AkkaStreamsLogService {

    private static final String CEF_FILE_PATH = "src/main/resources/example.cef";
    private static final String RABBITMQ_HOST = "localhost";
    private static final int RABBITMQ_PORT = 5672;
    private static final String RABBITMQ_USERNAME = "guest";
    private static final String RABBITMQ_PASSWORD = "guest";
    private static final String RABBITMQ_EXCHANGE = "cef_exchange";
    private static final String RABBITMQ_ROUTING_KEY = "cef_events";

    private final ActorSystem<Void> actorSystem;
    private final ObjectMapper objectMapper;

    public AkkaStreamsLogService() {
        this.actorSystem = ActorSystem.create(Behaviors.empty(), "CEFStreamingSystem");
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Start the CEF streaming pipeline
     * @return CompletionStage that completes when the stream finishes
     */
    public CompletionStage<akka.Done> start() {
        System.out.println("Starting Akka Streams CEF service...");
        System.out.println("Reading from: " + CEF_FILE_PATH);
        System.out.println("Publishing to RabbitMQ exchange: " + RABBITMQ_EXCHANGE + " with routing key: " + RABBITMQ_ROUTING_KEY);

        // Configure RabbitMQ connection
        AmqpConnectionProvider connectionProvider = AmqpConnectionProvider.create(
                AmqpCredentials.create(RABBITMQ_USERNAME, RABBITMQ_PASSWORD),
                RABBITMQ_HOST,
                RABBITMQ_PORT
        );

        // ****** Отправка в RabbitMQ. Можно использовать паралелизм
        AmqpSinkSettings sinkSettings = AmqpSinkSettings.create(connectionProvider)
                .withExchange(RABBITMQ_EXCHANGE)
                .withRoutingKey(RABBITMQ_ROUTING_KEY);

        // ****** Здесь создаем source - откуда получаем данные, в нашем сервисе получаем из syslog-парсера
        // ******A kka Streams использует Akka dispatchers для потоков.
        // ****** Можно настраивать конкретные dispatcher'ы для Source, Flow и Sink через .withAttributes(ActorAttributes.dispatcher("my-dispatcher")).
        // ****** В application.conf задаются параметры thread-pool и параллелизма.
        Source<ByteString, NotUsed> fileSource = FileIO.fromPath(Paths.get(CEF_FILE_PATH));

        //****** параллелизм при потоковой обработке также можно кастомизировать, см. mapAsync ниже
        return fileSource
                // Split file content into lines
                .via(Framing.delimiter(ByteString.fromString("\n"), Integer.MAX_VALUE, true))
                // Convert ByteString to String
                .map(ByteString::utf8String)
                // Filter out empty lines and non-CEF lines
                .filter(line -> line != null && !line.trim().isEmpty() && line.startsWith("CEF:"))
                // Parse CEF lines to LogProcessingPayload objects
                .mapAsync(4, this::parseCEFLine)
                // Serialize to JSON bytes for RabbitMQ
                .map(this::serializePayload)
                // Send to RabbitMQ
                .runWith(AmqpSink.simple(sinkSettings), actorSystem);
    }

    /**
     * Parse a CEF line into a LogProcessingPayload object
     * @param cefLine The CEF formatted line
     * @return CompletionStage containing the parsed payload
     */
    private CompletionStage<LogProcessingPayload> parseCEFLine(String cefLine) {
        return java.util.concurrent.CompletableFuture.supplyAsync(() -> {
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
        });
    }

    /**
     * Serialize LogProcessingPayload to ByteString for RabbitMQ
     * @param payload The payload to serialize
     * @return ByteString containing JSON representation
     */
    private ByteString serializePayload(LogProcessingPayload payload) {
        try {
            byte[] jsonBytes = objectMapper.writeValueAsBytes(payload);
            System.out.println("Publishing payload: " + payload.getName() + " (severity: " + payload.getSeverity() + ")");
            return ByteString.fromArray(jsonBytes);
        } catch (Exception e) {
            System.err.println("Error serializing LogProcessingPayload: " + e.getMessage());
            String errorJson = "{\"error\":\"Serialization failed\",\"timestamp\":" + System.currentTimeMillis() + "}";
            return ByteString.fromString(errorJson);
        }
    }

    /**
     * Shutdown the actor system
     */
    public void shutdown() {
        System.out.println("Shutting down Akka Streams CEF service...");
        actorSystem.terminate();
    }

    /**
     * Main method for testing the service independently
     */
    public static void main(String[] args) {
        AkkaStreamsLogService service = new AkkaStreamsLogService();

        service.start().whenComplete((done, throwable) -> {
            if (throwable != null) {
                System.err.println("Error running CEF streaming service: " + throwable.getMessage());
                throwable.printStackTrace();
            } else {
                System.out.println("CEF streaming service completed successfully");
            }
            service.shutdown();
        });
    }
}