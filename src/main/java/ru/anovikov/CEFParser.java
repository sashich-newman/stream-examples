package ru.anovikov;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import ru.anovikov.model.LogProcessingPayload;

import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Utility class for parsing Common Event Format (CEF) log entries
 */
public class CEFParser {

    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final Pattern CEF_HEADER_PATTERN = Pattern.compile("CEF:(\\d+)\\|([^|]*)\\|([^|]*)\\|([^|]*)\\|([^|]*)\\|([^|]*)\\|([^|]*)\\|(.*)");
    private static final Pattern EXTENSION_PATTERN = Pattern.compile("([\\w]+)=([^\\s]+(?:\\s[^=]+(?!=\\w+=))*)");

    /**
     * Parse a CEF log line into a LogProcessingPayload object
     * @param cefLine The CEF formatted log line
     * @return LogProcessingPayload object containing the parsed CEF data
     */
    public static LogProcessingPayload parseToPayload(String cefLine) {
        try {
            Matcher headerMatcher = CEF_HEADER_PATTERN.matcher(cefLine);
            if (!headerMatcher.matches()) {
                throw new IllegalArgumentException("Invalid CEF format: " + cefLine);
            }

            // Parse header fields
            String version = headerMatcher.group(1);
            String deviceVendor = headerMatcher.group(2);
            String deviceProduct = headerMatcher.group(3);
            String deviceVersion = headerMatcher.group(4);
            String deviceEventClassID = headerMatcher.group(5);
            String name = headerMatcher.group(6);
            String severity = headerMatcher.group(7);

            // Parse extensions
            String extensions = headerMatcher.group(8);
            Map<String, String> extensionMap = parseExtensions(extensions);

            // Create and return LogProcessingPayload
            return new LogProcessingPayload(
                    version, deviceVendor, deviceProduct, deviceVersion,
                    deviceEventClassID, name, severity, extensionMap,
                    System.currentTimeMillis(), cefLine
            );

        } catch (Exception e) {
            throw new RuntimeException("Error parsing CEF line: " + cefLine, e);
        }
    }

    /**
     * Parse a CEF log line into a JSON string (legacy method)
     * @param cefLine The CEF formatted log line
     * @return JSON string representation of the parsed CEF data
     */
    public static String parseToJson(String cefLine) {
        try {
            LogProcessingPayload payload = parseToPayload(cefLine);
            return objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            throw new RuntimeException("Error parsing CEF line to JSON: " + cefLine, e);
        }
    }

    /**
     * Parse the extensions part of a CEF log entry
     * @param extensions The extensions string
     * @return Map of extension key-value pairs
     */
    private static Map<String, String> parseExtensions(String extensions) {
        Map<String, String> extensionMap = new HashMap<String, String>();

        if (extensions == null || extensions.trim().isEmpty()) {
            return extensionMap;
        }

        Matcher matcher = EXTENSION_PATTERN.matcher(extensions);
        while (matcher.find()) {
            String key = matcher.group(1);
            String value = matcher.group(2).trim();
            extensionMap.put(key, value);
        }

        return extensionMap;
    }
}