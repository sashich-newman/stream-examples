package ru.anovikov.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;

/**
 * Data class for CEF log processing payloads sent to RabbitMQ
 */
public class LogProcessingPayload implements Serializable {

    @JsonProperty("version")
    private String version;

    @JsonProperty("deviceVendor")
    private String deviceVendor;

    @JsonProperty("deviceProduct")
    private String deviceProduct;

    @JsonProperty("deviceVersion")
    private String deviceVersion;

    @JsonProperty("deviceEventClassID")
    private String deviceEventClassID;

    @JsonProperty("name")
    private String name;

    @JsonProperty("severity")
    private String severity;

    @JsonProperty("extensions")
    private java.util.Map<String, String> extensions;

    @JsonProperty("timestamp")
    private long timestamp;

    @JsonProperty("originalLine")
    private String originalLine;

    // Default constructor
    public LogProcessingPayload() {
        this.extensions = new java.util.HashMap<String, String>();
    }

    // Constructor with all fields
    public LogProcessingPayload(String version, String deviceVendor, String deviceProduct,
                                String deviceVersion, String deviceEventClassID, String name,
                                String severity, java.util.Map<String, String> extensions,
                                long timestamp, String originalLine) {
        this.version = version;
        this.deviceVendor = deviceVendor;
        this.deviceProduct = deviceProduct;
        this.deviceVersion = deviceVersion;
        this.deviceEventClassID = deviceEventClassID;
        this.name = name;
        this.severity = severity;
        this.extensions = extensions != null ? extensions : new java.util.HashMap<String, String>();
        this.timestamp = timestamp;
        this.originalLine = originalLine;
    }

    // Getters and setters
    public String getVersion() { return version; }
    public void setVersion(String version) { this.version = version; }

    public String getDeviceVendor() { return deviceVendor; }
    public void setDeviceVendor(String deviceVendor) { this.deviceVendor = deviceVendor; }

    public String getDeviceProduct() { return deviceProduct; }
    public void setDeviceProduct(String deviceProduct) { this.deviceProduct = deviceProduct; }

    public String getDeviceVersion() { return deviceVersion; }
    public void setDeviceVersion(String deviceVersion) { this.deviceVersion = deviceVersion; }

    public String getDeviceEventClassID() { return deviceEventClassID; }
    public void setDeviceEventClassID(String deviceEventClassID) { this.deviceEventClassID = deviceEventClassID; }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getSeverity() { return severity; }
    public void setSeverity(String severity) { this.severity = severity; }

    public java.util.Map<String, String> getExtensions() { return extensions; }
    public void setExtensions(java.util.Map<String, String> extensions) {
        this.extensions = extensions != null ? extensions : new java.util.HashMap<String, String>();
    }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public String getOriginalLine() { return originalLine; }
    public void setOriginalLine(String originalLine) { this.originalLine = originalLine; }

    @Override
    public String toString() {
        return "LogProcessingPayload{" +
                "version='" + version + '\'' +
                ", deviceVendor='" + deviceVendor + '\'' +
                ", deviceProduct='" + deviceProduct + '\'' +
                ", deviceVersion='" + deviceVersion + '\'' +
                ", deviceEventClassID='" + deviceEventClassID + '\'' +
                ", name='" + name + '\'' +
                ", severity='" + severity + '\'' +
                ", extensions=" + extensions +
                ", timestamp=" + timestamp +
                ", originalLine='" + originalLine + '\'' +
                '}';
    }
}
