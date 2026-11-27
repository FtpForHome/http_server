package com.example.download_storage;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

final class HttpControlStorage implements NativeHttpServer.Storage {
    interface StatusProvider {
        String getStatusJson() throws Exception;
    }

    private static final String CONTROL_ROOT = ".receiver";
    private static final String JOBS_DIRECTORY = ".receiver/jobs";
    private static final String RESULTS_DIRECTORY = ".receiver/results";
    private static final int MAX_JOB_BYTES = 32 * 1024;
    private static final long PRUNE_INTERVAL_MS = 60L * 60 * 1000;
    private static final long RECORD_RETENTION_MS = 30L * 24 * 60 * 60 * 1000;

    private static final class ControlWriter {
        final File temporaryFile;
        final File targetFile;
        final FileOutputStream output;
        long bytesWritten;

        ControlWriter(File temporaryFile, File targetFile, FileOutputStream output) {
            this.temporaryFile = temporaryFile;
            this.targetFile = targetFile;
            this.output = output;
        }
    }

    private final NativeHttpServer.Storage delegate;
    private final File root;
    private final File jobsDirectory;
    private final File resultsDirectory;
    private final StatusProvider statusProvider;
    private final AtomicInteger nextControlId = new AtomicInteger();
    private final Map<Integer, InputStream> readers = new HashMap<>();
    private final Map<Integer, ControlWriter> writers = new HashMap<>();
    private long nextPruneAtMs;

    HttpControlStorage(File filesDirectory, NativeHttpServer.Storage delegate,
            StatusProvider statusProvider) throws IOException {
        this.delegate = delegate;
        this.statusProvider = statusProvider;
        root = new File(filesDirectory, "http_control");
        jobsDirectory = new File(root, "jobs");
        resultsDirectory = new File(root, "results");
        if (!jobsDirectory.isDirectory() && !jobsDirectory.mkdirs()) {
            throw new IOException("Could not create the HTTP job directory.");
        }
        if (!resultsDirectory.isDirectory() && !resultsDirectory.mkdirs()) {
            throw new IOException("Could not create the HTTP result directory.");
        }
        pruneOldRecords();
    }

    @Override
    public Map<String, String> getCredentials() throws Exception {
        return delegate.getCredentials();
    }

    @Override
    public String getDeviceUuid() throws Exception {
        return delegate.getDeviceUuid();
    }

    @Override
    public List<Map<String, Object>> listDirectory(String path) throws Exception {
        pruneOldRecordsIfDue();
        String normalized = normalize(path);
        if (normalized.isEmpty()) {
            List<Map<String, Object>> items = new ArrayList<>();
            for (Map<String, Object> item : delegate.listDirectory("")) {
                if (!CONTROL_ROOT.equals(item.get("name"))) {
                    items.add(item);
                }
            }
            items.add(metadata(CONTROL_ROOT, true, 0, root.lastModified()));
            return items;
        }
        if (CONTROL_ROOT.equals(normalized)) {
            return Arrays.asList(
                    metadata("status.json", false, statusJson().length, System.currentTimeMillis()),
                    metadata("jobs", true, 0, jobsDirectory.lastModified()),
                    metadata("results", true, 0, resultsDirectory.lastModified())
            );
        }
        if (JOBS_DIRECTORY.equals(normalized)) {
            return listFiles(jobsDirectory);
        }
        if (RESULTS_DIRECTORY.equals(normalized)) {
            return listFiles(resultsDirectory);
        }
        if (isControlPath(normalized)) {
            throw new IOException("HTTP control path does not exist.");
        }
        return delegate.listDirectory(normalized);
    }

    @Override
    public Map<String, Object> stat(String path) throws Exception {
        pruneOldRecordsIfDue();
        String normalized = normalize(path);
        if (normalized.isEmpty()) {
            return metadata("", true, 0, root.lastModified());
        }
        if (CONTROL_ROOT.equals(normalized)) {
            return metadata(CONTROL_ROOT, true, 0, root.lastModified());
        }
        if (JOBS_DIRECTORY.equals(normalized) || RESULTS_DIRECTORY.equals(normalized)) {
            File directory = JOBS_DIRECTORY.equals(normalized) ? jobsDirectory : resultsDirectory;
            return metadata(directory.getName(), true, 0, directory.lastModified());
        }
        if ((CONTROL_ROOT + "/status.json").equals(normalized)) {
            byte[] status = statusJson();
            return metadata("status.json", false, status.length, System.currentTimeMillis());
        }
        File controlFile = findControlFile(normalized);
        if (controlFile != null) {
            return metadata(controlFile.getName(), false, controlFile.length(), controlFile.lastModified());
        }
        if (isControlPath(normalized)) {
            throw new IOException("HTTP control path does not exist.");
        }
        return delegate.stat(normalized);
    }

    @Override
    public synchronized int startReading(String path, long offset) throws Exception {
        pruneOldRecordsIfDue();
        if (offset < 0) {
            throw new IOException("Invalid HTTP read offset.");
        }
        String normalized = normalize(path);
        InputStream input;
        if ((CONTROL_ROOT + "/status.json").equals(normalized)) {
            input = new ByteArrayInputStream(statusJson());
        } else {
            File file = findControlFile(normalized);
            if (file != null) {
                input = new FileInputStream(file);
            } else if (isControlPath(normalized)) {
                throw new IOException("HTTP control file does not exist.");
            } else {
                return delegate.startReading(normalized, offset);
            }
        }

        try {
            skipFully(input, offset);
        } catch (Exception error) {
            input.close();
            throw error;
        }
        int id = nextControlId.decrementAndGet();
        readers.put(id, input);
        return id;
    }

    @Override
    public synchronized byte[] readChunk(int readerId, int maxBytes) throws Exception {
        InputStream input = readers.get(readerId);
        if (input == null) {
            if (readerId < 0) {
                throw new IOException("HTTP control reader is no longer available.");
            }
            return delegate.readChunk(readerId, maxBytes);
        }
        byte[] buffer = new byte[Math.max(1, Math.min(maxBytes, 256 * 1024))];
        int count = input.read(buffer);
        if (count < 0) {
            closeReading(readerId);
            return null;
        }
        return count == buffer.length ? buffer : Arrays.copyOf(buffer, count);
    }

    @Override
    public synchronized void closeReading(int readerId) throws Exception {
        InputStream input = readers.remove(readerId);
        if (input == null) {
            if (readerId < 0) {
                return;
            }
            delegate.closeReading(readerId);
        } else {
            input.close();
        }
    }

    @Override
    public synchronized int startWriting(String path, boolean append, long offset)
            throws Exception {
        String normalized = normalize(path);
        String jobId = jobIdForPath(normalized);
        if (jobId == null) {
            if (isControlPath(normalized)) {
                throw new IOException("Only download job files can be uploaded here.");
            }
            return delegate.startWriting(normalized, append, offset);
        }
        if (append || offset != 0) {
            throw new IOException("Download job files must be uploaded from the beginning.");
        }
        File target = new File(jobsDirectory, jobId + ".json");
        if (target.exists()) {
            throw new IOException("A download job with this ID already exists.");
        }
        File temporary = File.createTempFile(".job-upload-", ".part", jobsDirectory);
        int id = nextControlId.decrementAndGet();
        writers.put(id, new ControlWriter(
                temporary,
                target,
                new FileOutputStream(temporary, false)
        ));
        return id;
    }

    @Override
    public synchronized void writeChunk(int writerId, byte[] bytes) throws Exception {
        ControlWriter writer = writers.get(writerId);
        if (writer == null) {
            if (writerId < 0) {
                throw new IOException("HTTP control writer is no longer available.");
            }
            delegate.writeChunk(writerId, bytes);
            return;
        }
        if (bytes.length > MAX_JOB_BYTES - writer.bytesWritten) {
            throw new IOException("A download job file may not exceed 32 KB.");
        }
        writer.output.write(bytes);
        writer.bytesWritten += bytes.length;
    }

    @Override
    public synchronized void finishWriting(int writerId) throws Exception {
        ControlWriter writer = writers.remove(writerId);
        if (writer == null) {
            if (writerId < 0) {
                throw new IOException("HTTP control writer is no longer available.");
            }
            delegate.finishWriting(writerId);
            return;
        }
        try {
            writer.output.flush();
            writer.output.getFD().sync();
            writer.output.close();
            if (writer.targetFile.exists() || !writer.temporaryFile.renameTo(writer.targetFile)) {
                throw new IOException("Could not finalize the download job file.");
            }
        } catch (Exception error) {
            try {
                writer.output.close();
            } catch (IOException cleanupError) {
                error.addSuppressed(cleanupError);
            }
            if (writer.temporaryFile.exists() && !writer.temporaryFile.delete()) {
                error.addSuppressed(new IOException("Could not remove the incomplete job upload."));
            }
            throw error;
        }
    }

    @Override
    public synchronized void cancelWriting(int writerId) throws Exception {
        ControlWriter writer = writers.remove(writerId);
        if (writer == null) {
            if (writerId < 0) {
                return;
            }
            delegate.cancelWriting(writerId);
            return;
        }
        IOException failure = null;
        try {
            writer.output.close();
        } catch (IOException error) {
            failure = error;
        }
        if (writer.temporaryFile.exists() && !writer.temporaryFile.delete()) {
            IOException cleanupError = new IOException(
                    "Could not remove the incomplete job upload."
            );
            if (failure == null) {
                failure = cleanupError;
            } else {
                failure.addSuppressed(cleanupError);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    public synchronized void delete(String path) throws Exception {
        String normalized = normalize(path);
        String resultId = resultIdForPath(normalized);
        if (resultId != null) {
            File result = resultFile(resultId);
            if (result.exists() && !result.delete()) {
                throw new IOException("Could not delete the HTTP job result.");
            }
            return;
        }
        if (isControlPath(normalized)) {
            throw new IOException("HTTP control files cannot be deleted here.");
        }
        delegate.delete(normalized);
    }

    @Override
    public void makeDirectory(String path) throws Exception {
        String normalized = normalize(path);
        if (isControlPath(normalized)) {
            throw new IOException("The HTTP control folders already exist.");
        }
        delegate.makeDirectory(normalized);
    }

    @Override
    public void removeDirectory(String path) throws Exception {
        String normalized = normalize(path);
        if (isControlPath(normalized)) {
            throw new IOException("HTTP control folders cannot be removed.");
        }
        delegate.removeDirectory(normalized);
    }

    @Override
    public void rename(String source, String destination) throws Exception {
        String normalizedSource = normalize(source);
        String normalizedDestination = normalize(destination);
        if (isControlPath(normalizedSource) || isControlPath(normalizedDestination)) {
            throw new IOException("HTTP control files cannot be renamed.");
        }
        delegate.rename(normalizedSource, normalizedDestination);
    }

    synchronized String readJob(String jobId) throws IOException {
        return readFile(jobFile(jobId));
    }

    synchronized void writeJobResult(String jobId, String json) throws IOException {
        pruneOldRecordsIfDue();
        writeAtomically(resultFile(jobId), json);
    }

    synchronized String readJobResult(String jobId) throws IOException {
        File file = resultFile(jobId);
        return file.isFile() ? readFile(file) : null;
    }

    synchronized List<String> listJobIds() {
        File[] files = jobsDirectory.listFiles((directory, name) -> name.endsWith(".json"));
        List<String> ids = new ArrayList<>();
        if (files == null) {
            return ids;
        }
        Arrays.sort(files, Comparator.comparingLong(File::lastModified));
        for (File file : files) {
            String name = file.getName();
            ids.add(name.substring(0, name.length() - ".json".length()));
        }
        return ids;
    }

    private byte[] statusJson() throws Exception {
        return statusProvider.getStatusJson().getBytes(StandardCharsets.UTF_8);
    }

    private List<Map<String, Object>> listFiles(File directory) throws IOException {
        File[] files = directory.listFiles((parent, name) -> name.endsWith(".json"));
        if (files == null) {
            throw new IOException("Could not list HTTP control files.");
        }
        Arrays.sort(files, Comparator.comparing(File::getName));
        List<Map<String, Object>> items = new ArrayList<>();
        for (File file : files) {
            items.add(metadata(file.getName(), false, file.length(), file.lastModified()));
        }
        return items;
    }

    private File findControlFile(String normalizedPath) throws IOException {
        String jobId = jobIdForPath(normalizedPath);
        if (jobId != null) {
            File file = jobFile(jobId);
            return file.isFile() ? file : null;
        }
        String resultId = resultIdForPath(normalizedPath);
        if (resultId != null) {
            File file = resultFile(resultId);
            return file.isFile() ? file : null;
        }
        return null;
    }

    private File jobFile(String jobId) {
        return new File(jobsDirectory, validateJobId(jobId) + ".json");
    }

    private File resultFile(String jobId) {
        return new File(resultsDirectory, validateJobId(jobId) + ".json");
    }

    private String jobIdForPath(String path) {
        String prefix = JOBS_DIRECTORY + "/";
        if (!path.startsWith(prefix) || !path.endsWith(".json")) {
            return null;
        }
        String id = path.substring(prefix.length(), path.length() - ".json".length());
        return isValidJobId(id) ? id : null;
    }

    private String resultIdForPath(String path) {
        String prefix = RESULTS_DIRECTORY + "/";
        if (!path.startsWith(prefix) || !path.endsWith(".json")) {
            return null;
        }
        String id = path.substring(prefix.length(), path.length() - ".json".length());
        return isValidJobId(id) ? id : null;
    }

    private String validateJobId(String jobId) {
        if (!isValidJobId(jobId)) {
            throw new IllegalArgumentException("Invalid HTTP job ID.");
        }
        return jobId;
    }

    private boolean isValidJobId(String jobId) {
        return jobId != null && jobId.matches("[A-Za-z0-9_-]{1,64}");
    }

    private boolean isControlPath(String path) {
        return CONTROL_ROOT.equals(path) || path.startsWith(CONTROL_ROOT + "/");
    }

    private String normalize(String path) throws IOException {
        if (path == null || path.indexOf('\\') >= 0 || path.indexOf('\0') >= 0) {
            throw new IOException("Invalid HTTP path.");
        }
        List<String> parts = new ArrayList<>();
        for (String part : path.split("/")) {
            if (part.isEmpty() || ".".equals(part)) {
                continue;
            }
            if ("..".equals(part)) {
                if (!parts.isEmpty()) {
                    parts.remove(parts.size() - 1);
                }
                continue;
            }
            if (part.length() > 255) {
                throw new IOException("HTTP path component is too long.");
            }
            parts.add(part);
        }
        return String.join("/", parts);
    }

    private Map<String, Object> metadata(String name, boolean directory, long size, long modified) {
        Map<String, Object> item = new HashMap<>();
        item.put("name", name);
        item.put("isDirectory", directory);
        item.put("size", Math.max(0, size));
        item.put("lastModified", Math.max(0, modified));
        return item;
    }

    private void skipFully(InputStream input, long bytes) throws IOException {
        long remaining = bytes;
        while (remaining > 0) {
            long skipped = input.skip(remaining);
            if (skipped == 0) {
                if (input.read() < 0) {
                    throw new IOException("HTTP read offset exceeds file size.");
                }
                skipped = 1;
            }
            remaining -= skipped;
        }
    }

    private String readFile(File file) throws IOException {
        byte[] bytes = new byte[(int) Math.min(file.length(), MAX_JOB_BYTES)];
        try (FileInputStream input = new FileInputStream(file)) {
            int offset = 0;
            while (offset < bytes.length) {
                int count = input.read(bytes, offset, bytes.length - offset);
                if (count < 0) {
                    break;
                }
                offset += count;
            }
            return new String(bytes, 0, offset, StandardCharsets.UTF_8);
        }
    }

    private void writeAtomically(File target, String contents) throws IOException {
        File temporary = File.createTempFile(".result-", ".part", resultsDirectory);
        try (FileOutputStream output = new FileOutputStream(temporary)) {
            output.write(contents.getBytes(StandardCharsets.UTF_8));
            output.flush();
            output.getFD().sync();
        } catch (IOException error) {
            removeTemporaryFile(temporary, error);
            throw error;
        }
        if (target.exists() && !target.delete()) {
            IOException error = new IOException("Could not replace the HTTP job result.");
            removeTemporaryFile(temporary, error);
            throw error;
        }
        if (!temporary.renameTo(target)) {
            IOException error = new IOException("Could not save the HTTP job result.");
            removeTemporaryFile(temporary, error);
            throw error;
        }
    }

    private void removeTemporaryFile(File temporary, IOException error) {
        if (temporary.exists() && !temporary.delete()) {
            error.addSuppressed(new IOException("Could not remove a temporary HTTP control file."));
        }
    }

    private void pruneOldRecords() throws IOException {
        long now = System.currentTimeMillis();
        long cutoff = now - RECORD_RETENTION_MS;
        pruneDirectory(jobsDirectory, cutoff);
        pruneDirectory(resultsDirectory, cutoff);
        nextPruneAtMs = now + PRUNE_INTERVAL_MS;
    }

    private synchronized void pruneOldRecordsIfDue() throws IOException {
        if (System.currentTimeMillis() >= nextPruneAtMs) {
            pruneOldRecords();
        }
    }

    private void pruneDirectory(File directory, long cutoff) throws IOException {
        File[] files = directory.listFiles();
        if (files == null) {
            throw new IOException("Could not prune HTTP control records.");
        }
        for (File file : files) {
            if (file.lastModified() < cutoff && !file.delete() && file.exists()) {
                throw new IOException("Could not remove expired HTTP control record.");
            }
        }
    }
}
