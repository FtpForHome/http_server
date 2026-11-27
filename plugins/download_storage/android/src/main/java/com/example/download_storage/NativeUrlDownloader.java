package com.example.download_storage;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;

final class NativeUrlDownloader {
    interface ProgressListener {
        void onProgress(long downloadedBytes, long totalBytes);
    }

    private static final int CONNECT_TIMEOUT_MS = 20_000;
    private static final int READ_TIMEOUT_MS = 90_000;
    private static final int MAX_REDIRECTS = 5;

    private final NativeHttpServer.Storage storage;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private volatile HttpURLConnection connection;

    NativeUrlDownloader(NativeHttpServer.Storage storage) {
        this.storage = storage;
    }

    String download(String rawUrl, String requestedName, ProgressListener progress)
            throws Exception {
        HttpURLConnection response = null;
        int writerId = 0;
        String fileName = null;
        try {
            response = openResponse(rawUrl);
            long totalBytes = contentLength(response);
            fileName = resolveFileName(rawUrl, response.getHeaderField("Content-Disposition"),
                    requestedName);
            writerId = storage.startWriting(fileName, false, 0);

            long downloadedBytes = 0;
            try (InputStream input = response.getInputStream()) {
                byte[] buffer = new byte[64 * 1024];
                int count;
                while ((count = input.read(buffer)) != -1) {
                    if (cancelled.get() || Thread.currentThread().isInterrupted()) {
                        throw new IOException("Download cancelled.");
                    }
                    if (count > 0) {
                        byte[] chunk = count == buffer.length
                                ? buffer
                                : java.util.Arrays.copyOf(buffer, count);
                        storage.writeChunk(writerId, chunk);
                        downloadedBytes += count;
                        progress.onProgress(downloadedBytes, totalBytes);
                    }
                }
            }
            if (cancelled.get() || Thread.currentThread().isInterrupted()) {
                throw new IOException("Download cancelled.");
            }
            storage.finishWriting(writerId);
            writerId = 0;
            progress.onProgress(downloadedBytes, totalBytes > 0 ? totalBytes : downloadedBytes);
            return fileName;
        } catch (Exception error) {
            if (writerId != 0) {
                try {
                    storage.cancelWriting(writerId);
                } catch (Exception cleanupError) {
                    error.addSuppressed(cleanupError);
                }
            }
            throw error;
        } finally {
            HttpURLConnection active = response;
            if (active != null) {
                active.disconnect();
            }
            connection = null;
        }
    }

    void cancel() {
        cancelled.set(true);
        HttpURLConnection active = connection;
        if (active != null) {
            active.disconnect();
        }
    }

    private HttpURLConnection openResponse(String rawUrl) throws Exception {
        URL current = new URL(rawUrl);
        for (int redirect = 0; redirect <= MAX_REDIRECTS; redirect++) {
            if (cancelled.get() || Thread.currentThread().isInterrupted()) {
                throw new IOException("Download cancelled.");
            }
            validateUrl(current);
            HttpURLConnection candidate = (HttpURLConnection) current.openConnection();
            candidate.setConnectTimeout(CONNECT_TIMEOUT_MS);
            candidate.setReadTimeout(READ_TIMEOUT_MS);
            candidate.setInstanceFollowRedirects(false);
            candidate.setRequestProperty("Accept-Encoding", "identity");
            connection = candidate;

            int responseCode;
            try {
                responseCode = candidate.getResponseCode();
            } catch (Exception error) {
                candidate.disconnect();
                connection = null;
                throw error;
            }
            if (responseCode >= 300 && responseCode < 400) {
                String location = candidate.getHeaderField("Location");
                candidate.disconnect();
                connection = null;
                if (location == null || location.trim().isEmpty()) {
                    throw new IOException("Download redirect did not include a destination.");
                }
                if (redirect == MAX_REDIRECTS) {
                    throw new IOException("The download exceeded the redirect limit.");
                }
                current = new URL(current, location);
                continue;
            }
            if (responseCode < 200 || responseCode >= 300) {
                candidate.disconnect();
                connection = null;
                throw new IOException("Download server returned HTTP " + responseCode + ".");
            }
            return candidate;
        }
        throw new IOException("Could not follow the download URL.");
    }

    private void validateUrl(URL url) throws IOException {
        String protocol = url.getProtocol();
        if (!"http".equalsIgnoreCase(protocol) && !"https".equalsIgnoreCase(protocol)) {
            throw new IOException("Only HTTP and HTTPS download URLs are supported.");
        }
        if (url.getHost() == null || url.getHost().isEmpty()
                || url.getUserInfo() != null) {
            throw new IOException("The download URL is invalid.");
        }
    }

    private long contentLength(HttpURLConnection connection) {
        String value = connection.getHeaderField("Content-Length");
        if (value == null) {
            return -1;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException ignored) {
            return -1;
        }
    }

    private String resolveFileName(String rawUrl, String contentDisposition, String requestedName) {
        String candidate = requestedName;
        if (candidate == null || candidate.trim().isEmpty()) {
            candidate = contentDispositionFileName(contentDisposition);
        }
        if (candidate == null || candidate.trim().isEmpty()) {
            try {
                String path = new URL(rawUrl).getPath();
                int separator = path.lastIndexOf('/');
                candidate = URLDecoder.decode(
                        separator < 0 ? path : path.substring(separator + 1),
                        StandardCharsets.UTF_8.name()
                );
            } catch (Exception ignored) {
                candidate = null;
            }
        }

        String cleaned = candidate == null ? "" : candidate
                .replaceAll("[\\\\/:*?\"<>|\\x00-\\x1F]", "_")
                .trim();
        while (cleaned.startsWith(".")) {
            cleaned = cleaned.substring(1).trim();
        }
        if (cleaned.isEmpty()) {
            cleaned = "video_" + System.currentTimeMillis() + ".mp4";
        } else if (cleaned.lastIndexOf('.') <= 0 || cleaned.endsWith(".")) {
            cleaned += ".mp4";
        }
        if (cleaned.length() > 180) {
            int dot = cleaned.lastIndexOf('.');
            String extension = dot > 0 && cleaned.length() - dot <= 16
                    ? cleaned.substring(dot)
                    : ".mp4";
            cleaned = cleaned.substring(0, Math.min(180 - extension.length(), cleaned.length()))
                    + extension;
        }
        return cleaned;
    }

    private String contentDispositionFileName(String contentDisposition) {
        if (contentDisposition == null) {
            return null;
        }
        for (String part : contentDisposition.split(";")) {
            String trimmed = part.trim();
            if (trimmed.regionMatches(true, 0, "filename*=", 0, 10)) {
                String value = trimmed.substring(10).trim();
                int encodedStart = value.indexOf("''");
                if (encodedStart >= 0) {
                    value = value.substring(encodedStart + 2);
                }
                value = stripQuotes(value);
                try {
                    return URLDecoder.decode(
                            value.replace("+", "%2B"),
                            StandardCharsets.UTF_8.name()
                    );
                } catch (Exception ignored) {
                    return value;
                }
            }
            if (trimmed.regionMatches(true, 0, "filename=", 0, 9)) {
                return stripQuotes(trimmed.substring(9).trim());
            }
        }
        return null;
    }

    private String stripQuotes(String value) {
        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }
}
