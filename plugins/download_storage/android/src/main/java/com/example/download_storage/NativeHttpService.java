package com.example.download_storage;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.net.wifi.WifiManager;
import android.net.ConnectivityManager;
import android.net.Network;
import android.os.Build;
import android.os.IBinder;
import android.util.Log;

import org.json.JSONObject;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public final class NativeHttpService extends Service {
    private static final String TAG = "NativeHttpService";
    private static final String PREFERENCES = "download_settings";
    private static final String HTTP_ENABLED_KEY = "http_enabled";
    private static final String ACTION_STOP = "com.example.http_server.STOP_HTTP";
    private static final String CHANNEL_ID = "native_http_server";
    private static final int NOTIFICATION_ID = 4212;
    private static final String JOB_PATH_PREFIX = ".receiver/jobs/";
    private static volatile boolean serviceCreated;

    private final ExecutorService serviceExecutor = Executors.newSingleThreadExecutor();
    private final ExecutorService downloadExecutor = Executors.newSingleThreadExecutor();
    private final AtomicBoolean startRequested = new AtomicBoolean();
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final Set<String> queuedJobs = ConcurrentHashMap.newKeySet();
    private volatile NativeHttpServer httpServer;
    private DownloadStoragePlugin storage;
    private HttpControlStorage controlStorage;
    private volatile NativeUrlDownloader activeDownloader;
    private volatile String startupError;
    private WifiManager.WifiLock wifiLock;
    private WifiManager.MulticastLock multicastLock;
    private ConnectivityManager connectivityManager;
    private ConnectivityManager.NetworkCallback networkCallback;

    public static Intent serviceIntent(Context context) {
        return new Intent(context, NativeHttpService.class);
    }

    public static void start(Context context) {
        if (!serviceCreated) {
            context.getSharedPreferences(PREFERENCES, Context.MODE_PRIVATE)
                    .edit()
                    .putBoolean("native_http_running", false)
                    .putInt("native_http_port", 0)
                    .putString("native_http_message", "Starting native HTTP server...")
                    .apply();
        }
        Intent intent = serviceIntent(context);
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            context.startForegroundService(intent);
        } else {
            context.startService(intent);
        }
    }

    @Override
    public void onCreate() {
        super.onCreate();
        serviceCreated = true;
        createNotificationChannel();
        startForegroundCompat(notification("Starting HTTP server..."));
        storage = new DownloadStoragePlugin(getApplicationContext());
        try {
            controlStorage = new HttpControlStorage(
                    getFilesDir(),
                    storage.nativeHttpStorage(),
                    this::buildStatusJson
            );
        } catch (IOException error) {
            startupError = "Could not initialize HTTP job storage.";
            Log.e(TAG, startupError, error);
            writeStatus(false, 0, startupError);
            updateNotification(startupError);
            recordDiagnostic("native_http_storage_init_failed", error.getMessage());
            return;
        }
        acquireWifiLock();
        registerNetworkCallback();
        writeStatus(false, 0, "Starting native HTTP server...");
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent != null && ACTION_STOP.equals(intent.getAction())) {
            SharedPreferences preferences = getSharedPreferences(PREFERENCES, MODE_PRIVATE);
            preferences.edit()
                    .putBoolean(HTTP_ENABLED_KEY, false)
                    .apply();
            recordDiagnostic("http_server_stop_requested", "Stopped from the HTTP notification.");
            stopSelf(startId);
            return START_NOT_STICKY;
        }

        if (startupError != null) {
            stopSelf(startId);
            return START_NOT_STICKY;
        }

        if (!getSharedPreferences(PREFERENCES, MODE_PRIVATE)
                .getBoolean(HTTP_ENABLED_KEY, false)) {
            stopSelf(startId);
            return START_NOT_STICKY;
        }

        if (httpServer != null && httpServer.isRunning()) {
            return START_STICKY;
        }
        if (startRequested.compareAndSet(false, true)) {
            serviceExecutor.execute(this::startServer);
        }
        return START_STICKY;
    }

    private void startServer() {
        try {
            if (stopping.get() || (httpServer != null && httpServer.isRunning())) {
                return;
            }
            NativeHttpServer server = new NativeHttpServer(
                    controlStorage,
                    new NativeHttpServer.Listener() {
                        @Override
                        public void onStatus(boolean running, int port, String message) {
                            writeStatus(running, port, message);
                            updateNotification(message);
                            recordDiagnostic(
                                    running
                                            ? "native_http_server_started"
                                            : "native_http_server_stopped",
                                    message
                            );
                        }

                        @Override
                        public void onFilePublished(String path) {
                            enqueueUploadedJob(path);
                        }

                        @Override
                        public void onDiagnostic(String event, String details) {
                            recordDiagnostic(event, details);
                        }
                    }
            );
            synchronized (this) {
                if (stopping.get()) {
                    return;
                }
                httpServer = server;
            }
            try {
                server.start();
                restorePendingJobs();
            } catch (Exception error) {
                String message = error.getMessage() == null
                        ? "Could not start the native HTTP server."
                        : error.getMessage();
                writeStatus(false, 0, message);
                updateNotification(message);
                recordDiagnostic("native_http_server_start_failed", message);
                Log.e(TAG, "Could not start the native HTTP server.", error);
                server.stop();
            }
        } finally {
            startRequested.set(false);
        }
    }

    private void enqueueUploadedJob(String path) {
        if (path == null || !path.startsWith(JOB_PATH_PREFIX) || !path.endsWith(".json")) {
            return;
        }
        String jobId = path.substring(
                JOB_PATH_PREFIX.length(),
                path.length() - ".json".length()
        );
        if (!jobId.matches("[A-Za-z0-9_-]{1,64}") || !queuedJobs.add(jobId)) {
            return;
        }
        try {
            writeJobResult(jobId, "queued", "Download job received.", null, 0, -1);
            downloadExecutor.execute(() -> processJob(jobId));
        } catch (Exception error) {
            queuedJobs.remove(jobId);
            Log.e(TAG, "Could not queue HTTP download job " + jobId, error);
            recordDiagnostic("native_download_job_queue_failed", error.getMessage());
        }
    }

    private void restorePendingJobs() {
        HttpControlStorage currentStorage = controlStorage;
        if (currentStorage == null || stopping.get()) {
            return;
        }
        for (String jobId : currentStorage.listJobIds()) {
            try {
                String result = currentStorage.readJobResult(jobId);
                if (result != null) {
                    String state = new JSONObject(result).optString("status");
                    if ("completed".equals(state) || "failed".equals(state)) {
                        continue;
                    }
                }
                if (queuedJobs.add(jobId)) {
                    downloadExecutor.execute(() -> processJob(jobId));
                }
            } catch (Exception error) {
                Log.e(TAG, "Could not restore HTTP download job " + jobId, error);
                recordDiagnostic("native_download_job_restore_failed", error.getMessage());
            }
        }
    }

    private void processJob(String jobId) {
        HttpControlStorage currentStorage = controlStorage;
        if (currentStorage == null || stopping.get()) {
            queuedJobs.remove(jobId);
            return;
        }

        long[] progressState = new long[]{0, -1, 0, 0};
        NativeUrlDownloader downloader = null;
        String terminalNotification = "HTTP server running.";
        try {
            JSONObject job = new JSONObject(currentStorage.readJob(jobId));
            String url = job.optString("url", "").trim();
            if (url.isEmpty()) {
                throw new IOException("Download job must include a URL.");
            }
            if (url.length() > 8192 || !job.optString("id", jobId).equals(jobId)) {
                throw new IOException("Download job URL or ID is invalid.");
            }
            Object nameValue = job.opt("fileName");
            String requestedName = nameValue instanceof String ? (String) nameValue : null;
            downloader = new NativeUrlDownloader(currentStorage);
            activeDownloader = downloader;
            setDownloadForegroundType(true, "Downloading job " + jobId + "...");
            writeJobResult(jobId, "running", "Downloading.", null, 0, -1);
            updateNotification("Downloading job " + jobId + "...");
            NativeUrlDownloader.ProgressListener progress = (downloaded, total) -> {
                progressState[0] = downloaded;
                progressState[1] = total;
                long percent = total > 0
                        ? Math.min(100, (long) (downloaded * 100d / total))
                        : -1;
                if (downloaded - progressState[3] >= 1024 * 1024 || downloaded == total) {
                    progressState[3] = downloaded;
                    updateNotification(percent >= 0
                            ? "Download " + percent + "% complete"
                            : "Downloaded " + readableBytes(downloaded));
                }
                if (downloaded == total || downloaded - progressState[2] >= 1024 * 1024) {
                    progressState[2] = downloaded;
                    try {
                        writeJobResult(
                                jobId,
                                "running",
                                "Downloading.",
                                null,
                                downloaded,
                                total
                        );
                    } catch (IOException error) {
                        Log.e(TAG, "Could not update download job progress " + jobId, error);
                    }
                }
            };
            String fileName = downloader.download(url, requestedName, progress);
            NativeHttpServer runningServer = httpServer;
            if (runningServer != null) runningServer.notifyContentChanged();
            writeJobResult(
                    jobId,
                    "completed",
                    "Download completed.",
                    fileName,
                    progressState[0],
                    progressState[1]
            );
            recordDiagnostic("native_download_job_completed", jobId + ": " + fileName);
            terminalNotification = "HTTP server running. Download complete.";
            updateNotification(terminalNotification);
        } catch (Exception error) {
            String message = error.getMessage() == null
                    ? "The download job failed."
                    : error.getMessage();
            boolean retryOnNextStart = stopping.get();
            try {
                writeJobResult(
                        jobId,
                        retryOnNextStart ? "queued" : "failed",
                        retryOnNextStart ? "Download interrupted; it will be retried." : message,
                        null,
                        progressState[0],
                        progressState[1]
                );
            } catch (IOException resultError) {
                error.addSuppressed(resultError);
            }
            Log.e(TAG, "HTTP download job failed: " + jobId, error);
            if (!retryOnNextStart) {
                recordDiagnostic("native_download_job_failed", jobId + ": " + message);
                terminalNotification = "Download failed: " + message;
                updateNotification(terminalNotification);
            }
        } finally {
            if (activeDownloader == downloader) {
                activeDownloader = null;
            }
            if (!stopping.get()) {
                setDownloadForegroundType(false, terminalNotification);
            }
            queuedJobs.remove(jobId);
        }
    }

    private void setDownloadForegroundType(boolean downloading, String notificationText) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) {
            return;
        }
        int serviceType = android.content.pm.ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE;
        if (downloading) {
            serviceType |= android.content.pm.ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC;
        }
        startForeground(NOTIFICATION_ID, notification(notificationText), serviceType);
    }

    private void writeJobResult(String jobId, String status, String message, String fileName,
            long downloadedBytes, long totalBytes) throws IOException {
        HttpControlStorage currentStorage = controlStorage;
        if (currentStorage == null) {
            throw new IOException("HTTP job storage is unavailable.");
        }
        try {
            JSONObject result = new JSONObject()
                    .put("id", jobId)
                    .put("status", status)
                    .put("message", message)
                    .put("updatedAtMs", System.currentTimeMillis())
                    .put("downloadedBytes", downloadedBytes)
                    .put("totalBytes", totalBytes);
            if (fileName != null) {
                result.put("fileName", fileName);
            }
            currentStorage.writeJobResult(jobId, result.toString());
        } catch (org.json.JSONException error) {
            throw new IOException("Could not serialize HTTP download job status.", error);
        }
    }

    private String buildStatusJson() throws Exception {
        SharedPreferences preferences = getSharedPreferences(PREFERENCES, MODE_PRIVATE);
        JSONObject status = new JSONObject()
                .put("httpRunning", preferences.getBoolean("native_http_running", false))
                .put("httpPort", preferences.getInt("native_http_port", 0))
                .put("device", Build.MODEL != null && !Build.MODEL.isEmpty() ? Build.MODEL : "Old Phone Media Node")
                .put("message", preferences.getString(
                        "native_http_message",
                        "Native HTTP service is stopped."
                ))
                .put("updatedAtMs", System.currentTimeMillis());
        NativeHttpServer server = httpServer;
        if (server != null && server.isRunning()) {
            status.put("contentUpdateId", server.getSystemUpdateId())
                    .put("activeConnections", server.getActiveConnectionCount());
        }
        File batteryFile = new File(getFilesDir(), "battery_state.json");
        if (batteryFile.isFile()) {
            byte[] bytes = new byte[(int) Math.min(batteryFile.length(), 4096)];
            try (FileInputStream input = new FileInputStream(batteryFile)) {
                int count = input.read(bytes);
                if (count > 0) {
                    status.put("battery", new JSONObject(
                            new String(bytes, 0, count, StandardCharsets.UTF_8)
                    ));
                }
            }
        }
        return status.toString();
    }

    private String readableBytes(long bytes) {
        if (bytes < 1024 * 1024) {
            return (bytes / 1024) + " KB downloaded";
        }
        return String.format(java.util.Locale.ROOT, "%.1f MB downloaded", bytes / 1048576d);
    }

    private void writeStatus(boolean running, int port, String message) {
        getSharedPreferences(PREFERENCES, MODE_PRIVATE)
                .edit()
                .putBoolean("native_http_running", running)
                .putInt("native_http_port", port)
                .putString("native_http_message", message)
                .apply();
    }

    private void recordDiagnostic(String event, String message) {
        DownloadStoragePlugin currentStorage = storage;
        if (currentStorage == null) {
            return;
        }
        try {
            serviceExecutor.execute(() -> {
                try {
                    currentStorage.recordNativeDiagnostic(event, message);
                } catch (Exception error) {
                    Log.e(TAG, "Could not write HTTP diagnostic event: " + event, error);
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException error) {
            Log.w(TAG, "Skipped diagnostic event after service shutdown: " + event, error);
        }
    }

    private void acquireWifiLock() {
        Object service = getApplicationContext().getSystemService(Context.WIFI_SERVICE);
        if (!(service instanceof WifiManager)) {
            recordDiagnostic("native_http_wifi_lock_failed", "Wi-Fi service is unavailable.");
            return;
        }
        WifiManager manager = (WifiManager) service;
        int mode = Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q
                ? WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                : WifiManager.WIFI_MODE_FULL_HIGH_PERF;
        try {
            wifiLock = manager.createWifiLock(mode, "http_server:native_http");
            wifiLock.setReferenceCounted(false);
            wifiLock.acquire();
            recordDiagnostic(
                    "native_http_wifi_lock_acquired",
                    Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q
                            ? "full_low_latency"
                            : "full_high_performance"
            );
        } catch (SecurityException error) {
            wifiLock = null;
            recordDiagnostic("native_http_wifi_lock_failed", error.getMessage());
        }
        try {
            multicastLock = manager.createMulticastLock("http_server:upnp");
            multicastLock.setReferenceCounted(false);
            multicastLock.acquire();
        } catch (SecurityException error) {
            multicastLock = null;
            recordDiagnostic("native_http_multicast_lock_failed", error.getMessage());
        }
    }

    private void releaseWifiLock() {
        WifiManager.MulticastLock multicast = multicastLock;
        multicastLock = null;
        if (multicast != null && multicast.isHeld()) multicast.release();
        WifiManager.WifiLock lock = wifiLock;
        wifiLock = null;
        if (lock != null && lock.isHeld()) {
            lock.release();
            recordDiagnostic("native_http_wifi_lock_released", "HTTP service stopped.");
        }
    }

    private void registerNetworkCallback() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.N) return;
        Object service = getSystemService(Context.CONNECTIVITY_SERVICE);
        if (!(service instanceof ConnectivityManager)) return;
        connectivityManager = (ConnectivityManager) service;
        networkCallback = new ConnectivityManager.NetworkCallback() {
            @Override public void onAvailable(Network network) { refreshDiscovery(); }
            @Override public void onLost(Network network) { refreshDiscovery(); }
            private void refreshDiscovery() {
                serviceExecutor.execute(() -> {
                    NativeHttpServer server = httpServer;
                    if (server != null && server.isRunning()) server.refreshDiscovery();
                });
            }
        };
        try {
            connectivityManager.registerDefaultNetworkCallback(networkCallback);
        } catch (RuntimeException error) {
            networkCallback = null;
            recordDiagnostic("http_network_callback_failed", String.valueOf(error.getMessage()));
        }
    }

    private void unregisterNetworkCallback() {
        ConnectivityManager manager = connectivityManager;
        ConnectivityManager.NetworkCallback callback = networkCallback;
        connectivityManager = null;
        networkCallback = null;
        if (manager != null && callback != null) {
            try { manager.unregisterNetworkCallback(callback); }
            catch (RuntimeException ignored) { }
        }
    }

    private void createNotificationChannel() {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) {
            return;
        }
        NotificationChannel channel = new NotificationChannel(
                CHANNEL_ID,
                "HTTP server",
                NotificationManager.IMPORTANCE_LOW
        );
        channel.setDescription("Shows the status of the native HTTP server.");
        NotificationManager manager = (NotificationManager) getSystemService(
                Context.NOTIFICATION_SERVICE
        );
        if (manager != null) {
            manager.createNotificationChannel(channel);
        }
    }

    private Notification notification(String content) {
        Intent stopIntent = serviceIntent(this).setAction(ACTION_STOP);
        int pendingIntentFlags = PendingIntent.FLAG_UPDATE_CURRENT;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            pendingIntentFlags |= PendingIntent.FLAG_IMMUTABLE;
        }
        PendingIntent stopPendingIntent = PendingIntent.getService(
                this,
                1,
                stopIntent,
                pendingIntentFlags
        );
        Notification.Builder builder = Build.VERSION.SDK_INT >= Build.VERSION_CODES.O
                ? new Notification.Builder(this, CHANNEL_ID)
                : new Notification.Builder(this);
        builder
                .setSmallIcon(android.R.drawable.stat_sys_upload_done)
                .setContentTitle("HTTP server")
                .setContentText(content)
                .setOngoing(true)
                .setOnlyAlertOnce(true)
                .addAction(
                        android.R.drawable.ic_media_pause,
                        "Stop HTTP server",
                        stopPendingIntent
                );
        return builder.build();
    }

    private void startForegroundCompat(Notification notification) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(
                    NOTIFICATION_ID,
                    notification,
                    android.content.pm.ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE
            );
        } else {
            startForeground(NOTIFICATION_ID, notification);
        }
    }

    private void updateNotification(String content) {
        NotificationManager manager = (NotificationManager) getSystemService(
                Context.NOTIFICATION_SERVICE
        );
        if (manager != null) {
            manager.notify(NOTIFICATION_ID, notification(content));
        }
    }

    @Override
    public void onDestroy() {
        serviceCreated = false;
        stopping.set(true);
        unregisterNetworkCallback();
        NativeUrlDownloader downloader = activeDownloader;
        if (downloader != null) {
            downloader.cancel();
        }
        downloadExecutor.shutdownNow();
        NativeHttpServer server;
        synchronized (this) {
            server = httpServer;
            httpServer = null;
        }
        if (server != null) {
            server.stop();
        }
        releaseWifiLock();
        writeStatus(false, 0, "Native HTTP service stopped.");
        DownloadStoragePlugin currentStorage = storage;
        storage = null;
        if (currentStorage != null) {
            serviceExecutor.execute(() -> {
                try {
                    downloadExecutor.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS);
                    currentStorage.closeNativeStorage();
                } catch (Exception error) {
                    Log.e(TAG, "Could not clean up native HTTP storage.", error);
                }
            });
        }
        serviceExecutor.shutdown();
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
