package io.quarkiverse.http.tus.spi;

import java.io.StringReader;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import jakarta.json.Json;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonObject;
import jakarta.json.JsonReader;
import jakarta.json.JsonString;

/**
 * The record of an upload. The extension decides what is in it, and an {@link UploadStore} keeps it.
 * {@link #toJson} and {@link #fromJson} convert it for storage.
 */
public class UploadInfo {

    /** The length of the upload in bytes, or -1 if the client has not declared it yet. */
    private long entityLength;
    /** The number of bytes that are part of the upload. */
    private long offset;
    /** The value of the {@code Upload-Metadata} header, or null. */
    private String metadata;
    /** Whether this is one part of a parallel upload. */
    private boolean isPartial;
    /** The {@code Upload-Concat} header of a final upload, as the client sent it, or null. */
    private String uploadConcatMergedValue;
    /** When the upload expires, or null if it does not. */
    private Instant expiresAt;
    /** Whether the client still has to declare the length. */
    private boolean deferredLength;
    /** Whether this is a final upload whose parts are not joined yet. */
    private boolean isFinalConcat;
    /** The parts of such a final upload, in the order of their bytes, or null. */
    private List<String> partialIds;
    /** The name of the user who created the upload, or null. */
    private String uploaderId;
    /** When the upload was created or received its last chunk. */
    private Instant lastActivity;

    public long getEntityLength() {
        return entityLength;
    }

    public void setEntityLength(long entityLength) {
        this.entityLength = entityLength;
    }

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    public String getMetadata() {
        return metadata;
    }

    public void setMetadata(String metadata) {
        this.metadata = metadata;
    }

    public boolean isPartial() {
        return isPartial;
    }

    public void setPartial(boolean partial) {
        isPartial = partial;
    }

    public String getUploadConcatMergedValue() {
        return uploadConcatMergedValue;
    }

    public void setUploadConcatMergedValue(String uploadConcatMergedValue) {
        this.uploadConcatMergedValue = uploadConcatMergedValue;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    public void setExpiresAt(Instant expiresAt) {
        this.expiresAt = expiresAt;
    }

    public boolean isDeferredLength() {
        return deferredLength;
    }

    public void setDeferredLength(boolean deferredLength) {
        this.deferredLength = deferredLength;
    }

    public boolean isFinalConcat() {
        return isFinalConcat;
    }

    public void setFinalConcat(boolean finalConcat) {
        isFinalConcat = finalConcat;
    }

    public List<String> getPartialIds() {
        return partialIds;
    }

    public void setPartialIds(List<String> partialIds) {
        this.partialIds = partialIds;
    }

    public String getUploaderId() {
        return uploaderId;
    }

    public void setUploaderId(String uploaderId) {
        this.uploaderId = uploaderId;
    }

    public Instant getLastActivity() {
        return lastActivity;
    }

    public void setLastActivity(Instant lastActivity) {
        this.lastActivity = lastActivity;
    }

    public String toJson() {
        var builder = Json.createObjectBuilder()
                .add("entityLength", entityLength)
                .add("offset", offset)
                .add("isPartial", isPartial)
                .add("deferredLength", deferredLength)
                .add("isFinalConcat", isFinalConcat);

        if (metadata != null) {
            builder.add("metadata", metadata);
        }
        if (uploadConcatMergedValue != null) {
            builder.add("uploadConcatMergedValue", uploadConcatMergedValue);
        }
        if (expiresAt != null) {
            builder.add("expiresAt", expiresAt.toString());
        }
        if (partialIds != null) {
            JsonArrayBuilder arr = Json.createArrayBuilder();
            partialIds.forEach(arr::add);
            builder.add("partialIds", arr);
        }
        if (uploaderId != null) {
            builder.add("uploaderId", uploaderId);
        }
        if (lastActivity != null) {
            builder.add("lastActivity", lastActivity.toString());
        }

        return builder.build().toString();
    }

    public static UploadInfo fromJson(String json) {
        try (JsonReader reader = Json.createReader(new StringReader(json))) {
            JsonObject obj = reader.readObject();
            UploadInfo info = new UploadInfo();
            info.setEntityLength(obj.getJsonNumber("entityLength").longValue());
            info.setOffset(obj.getJsonNumber("offset").longValue());
            info.setPartial(obj.getBoolean("isPartial", false));
            info.setDeferredLength(obj.getBoolean("deferredLength", false));
            info.setFinalConcat(obj.getBoolean("isFinalConcat", false));

            if (obj.containsKey("metadata") && !obj.isNull("metadata")) {
                info.setMetadata(obj.getString("metadata"));
            }
            if (obj.containsKey("uploadConcatMergedValue") && !obj.isNull("uploadConcatMergedValue")) {
                info.setUploadConcatMergedValue(obj.getString("uploadConcatMergedValue"));
            }
            if (obj.containsKey("expiresAt") && !obj.isNull("expiresAt")) {
                info.setExpiresAt(Instant.parse(obj.getString("expiresAt")));
            }
            if (obj.containsKey("partialIds") && !obj.isNull("partialIds")) {
                List<String> ids = new ArrayList<>();
                obj.getJsonArray("partialIds").forEach(v -> ids.add(((JsonString) v).getString()));
                info.setPartialIds(ids);
            }
            if (obj.containsKey("uploaderId") && !obj.isNull("uploaderId")) {
                info.setUploaderId(obj.getString("uploaderId"));
            }
            if (obj.containsKey("lastActivity") && !obj.isNull("lastActivity")) {
                info.setLastActivity(Instant.parse(obj.getString("lastActivity")));
            }

            return info;
        }
    }

    @Override
    public String toString() {
        return "UploadInfo{" +
                "entityLength=" + entityLength +
                ", offset=" + offset +
                ", metadata='" + metadata + '\'' +
                ", isPartial=" + isPartial +
                '}';
    }
}
