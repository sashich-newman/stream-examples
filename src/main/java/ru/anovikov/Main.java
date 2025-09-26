package ru.anovikov;

public class Main {
    public static void main(String[] args) {
        System.out.println("Starting CEF Streaming Service with Akka Streams...");

        AkkaStreamsLogService service = new AkkaStreamsLogService();

        try {
            service.start().whenComplete((done, throwable) -> {
                if (throwable != null) {
                    System.err.println("Error running CEF streaming service: " + throwable.getMessage());
                    throwable.printStackTrace();
                } else {
                    System.out.println("CEF streaming service completed successfully");
                }
                service.shutdown();
            });

            // Keep the main thread alive to let the stream process
            Thread.sleep(30000); // Run for 30 seconds, adjust as needed

        } catch (Exception e) {
            System.err.println("Error starting CEF streaming service: " + e.getMessage());
            e.printStackTrace();
            service.shutdown();
        }
    }
}