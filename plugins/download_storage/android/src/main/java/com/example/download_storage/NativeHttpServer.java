package com.example.download_storage;

import android.util.Base64;

import org.json.JSONArray;
import org.json.JSONObject;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URL;
import java.net.SocketException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.io.StringReader;
import javax.xml.parsers.DocumentBuilderFactory;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

final class NativeHttpServer {
    interface Storage {
        Map<String, String> getCredentials() throws Exception;
        default String getDeviceUuid() throws Exception { return "uuid:" + UUID.randomUUID(); }
        List<Map<String, Object>> listDirectory(String path) throws Exception;
        Map<String, Object> stat(String path) throws Exception;
        int startReading(String path, long offset) throws Exception;
        byte[] readChunk(int readerId, int maxBytes) throws Exception;
        void closeReading(int readerId) throws Exception;
        int startWriting(String path, boolean append, long offset) throws Exception;
        void writeChunk(int writerId, byte[] bytes) throws Exception;
        void finishWriting(int writerId) throws Exception;
        void cancelWriting(int writerId) throws Exception;
        void delete(String path) throws Exception;
        void makeDirectory(String path) throws Exception;
        void removeDirectory(String path) throws Exception;
        void rename(String source, String destination) throws Exception;
    }

    interface Listener {
        void onStatus(boolean running, int port, String message);

        default void onFilePublished(String path) {
        }
        default void onDiagnostic(String event, String details) { }
    }

    static final int PRIMARY_PORT = 8080;
    static final int ALTERNATE_PORT = 8081;
    private static final int MAX_HEADER_BYTES = 16 * 1024;
    private static final int MAX_CONTROL_BODY_BYTES = 64 * 1024;
    private static final int STREAM_CHUNK_BYTES = 256 * 1024;
    private static final int MAX_UPNP_SCAN_DEPTH = 12;
    private static final int MAX_UPNP_MEDIA_ITEMS = 10_000;

    private final Storage storage;
    private final Listener listener;
    private final boolean allowLoopbackForTest;
    private final int portStart;
    private final int portEnd;
    private final Set<Socket> activeSockets = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean stopped = new AtomicBoolean(true);
    private volatile ServerSocket serverSocket;
    private volatile ExecutorService clientExecutor;
    private volatile int activePort;
    private volatile String username;
    private volatile String password;
    private volatile UpnpSsdpServer upnp;
    private final AtomicInteger systemUpdateId = new AtomicInteger(
            Math.max(1, (int) (System.currentTimeMillis() / 1000L)));
    private final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();
    private final Map<String, String> directorySnapshots = new ConcurrentHashMap<>();
    private final ExecutorService eventExecutor = Executors.newSingleThreadExecutor();

    private static final class Subscription {
        final String callback;
        volatile long expiresAt;
        volatile long sequence;
        Subscription(String callback, long expiresAt) {
            this.callback = callback;
            this.expiresAt = expiresAt;
        }
    }

    NativeHttpServer(Storage storage, Listener listener) {
        this(storage, listener, false, PRIMARY_PORT, ALTERNATE_PORT);
    }

    NativeHttpServer(
            Storage storage,
            Listener listener,
            boolean allowLoopbackForTest,
            int portStart,
            int portEnd
    ) {
        this.storage = storage;
        this.listener = listener;
        this.allowLoopbackForTest = allowLoopbackForTest;
        this.portStart = portStart;
        this.portEnd = portEnd;
    }

    boolean isRunning() {
        return !stopped.get() && serverSocket != null && !serverSocket.isClosed();
    }

    int getActivePort() {
        return activePort;
    }

    void start() throws Exception {
        if (isRunning()) {
            return;
        }
        Map<String, String> credentials = storage.getCredentials();
        String user = credentials.get("username");
        String pass = credentials.get("password");
        if (user == null || user.isEmpty() || pass == null || pass.isEmpty()) {
            throw new IllegalStateException("HTTP credentials are unavailable.");
        }
        this.username = user;
        this.password = pass;

        ServerSocket bound = null;
        IOException lastError = null;
        for (int port = portStart; port <= portEnd; port++) {
            try {
                ServerSocket candidate = new ServerSocket();
                candidate.setReuseAddress(true);
                candidate.bind(new InetSocketAddress(InetAddress.getByAddress(new byte[]{0, 0, 0, 0}), port), 32);
                bound = candidate;
                break;
            } catch (IOException error) {
                lastError = error;
            }
        }
        if (bound == null) {
            throw new IOException("Could not bind HTTP ports " + portStart + "-" + portEnd + ": " + lastError);
        }

        this.serverSocket = bound;
        this.activePort = bound.getLocalPort();
        this.stopped.set(false);
        this.clientExecutor = Executors.newCachedThreadPool();
        String runningMessage = "HTTP server running on port " + activePort + ".";
        try {
            UpnpSsdpServer discovery = new UpnpSsdpServer(activePort, storage.getDeviceUuid());
            discovery.start();
            upnp = discovery;
        } catch (IOException discoveryError) {
            runningMessage += " UPnP discovery unavailable: " + discoveryError.getMessage();
        }
        refreshContentDirectory();
        listener.onStatus(true, activePort, runningMessage);

        Thread acceptThread = new Thread(this::acceptLoop, "NativeHttpAccept-" + activePort);
        acceptThread.setDaemon(true);
        acceptThread.start();
    }

    void stop() {
        stopped.set(true);
        UpnpSsdpServer discovery = upnp;
        upnp = null;
        if (discovery != null) discovery.stop();
        subscriptions.clear();
        eventExecutor.shutdownNow();
        ServerSocket server = serverSocket;
        serverSocket = null;
        if (server != null) {
            try {
                server.close();
            } catch (IOException ignored) {
            }
        }
        for (Socket socket : activeSockets) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
        activeSockets.clear();
        ExecutorService executor = clientExecutor;
        clientExecutor = null;
        if (executor != null) {
            executor.shutdownNow();
        }
        activePort = 0;
        listener.onStatus(false, 0, "HTTP server stopped.");
    }

    int getSystemUpdateId() { return systemUpdateId.get(); }
    int getActiveConnectionCount() { return activeSockets.size(); }

    void refreshDiscovery() {
        UpnpSsdpServer previous = upnp;
        if (previous == null || stopped.get()) return;
        try {
            previous.stop();
            UpnpSsdpServer refreshed = new UpnpSsdpServer(activePort, previous.getUuid());
            refreshed.start();
            upnp = refreshed;
            listener.onDiagnostic("upnp_discovery_refreshed", refreshed.getLocation());
        } catch (Exception error) {
            listener.onDiagnostic("upnp_discovery_refresh_failed", String.valueOf(error.getMessage()));
        }
    }

    void notifyContentChanged() {
        systemUpdateId.updateAndGet(value -> value == Integer.MAX_VALUE ? 1 : value + 1);
        notifySubscriptions();
    }

    private void refreshContentDirectory() {
        // A new server session starts at a fresh, non-constant library version.
        notifyContentChanged();
    }

    private void notifySubscriptions() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, Subscription> entry : subscriptions.entrySet()) {
            Subscription subscription = entry.getValue();
            if (subscription.expiresAt <= now) {
                subscriptions.remove(entry.getKey(), subscription);
                continue;
            }
            eventExecutor.execute(() -> sendEvent(entry.getKey(), subscription));
        }
    }

    private void sendEvent(String sid, Subscription subscription) {
        try (Socket callbackSocket = new Socket()) {
            URL callback = new URL(subscription.callback);
            int port = callback.getPort() > 0 ? callback.getPort() : 80;
            callbackSocket.connect(new InetSocketAddress(callback.getHost(), port), 1500);
            callbackSocket.setSoTimeout(1500);
            byte[] body = ("<e:propertyset xmlns:e=\"urn:schemas-upnp-org:event-1-0\"><e:property><SystemUpdateID>"
                    + systemUpdateId.get() + "</SystemUpdateID></e:property></e:propertyset>")
                    .getBytes(StandardCharsets.UTF_8);
            String target = callback.getFile().isEmpty() ? "/" : callback.getFile();
            String request = "NOTIFY " + target + " HTTP/1.1\r\nHost: " + callback.getAuthority()
                    + "\r\nContent-Type: text/xml; charset=\"utf-8\"\r\nNT: upnp:event\r\n"
                    + "NTS: upnp:propchange\r\nSID: " + sid + "\r\nSEQ: "
                    + (subscription.sequence++) + "\r\nContent-Length: " + body.length
                    + "\r\nConnection: close\r\n\r\n";
            callbackSocket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            callbackSocket.getOutputStream().write(body);
            callbackSocket.getOutputStream().flush();
            readLine(callbackSocket.getInputStream());
        } catch (Exception error) {
            listener.onDiagnostic("upnp_event_notify_failed", String.valueOf(error.getMessage()));
        }
    }

    private void acceptLoop() {
        while (!stopped.get()) {
            ServerSocket server = serverSocket;
            if (server == null || server.isClosed()) {
                break;
            }
            try {
                Socket client = server.accept();
                if (!isAllowedRemote(client.getInetAddress())) {
                    listener.onDiagnostic("http_connection_rejected",
                            client.getInetAddress().getHostAddress());
                    client.close();
                    continue;
                }
                listener.onDiagnostic("http_connection_accepted",
                        client.getInetAddress().getHostAddress());
                ExecutorService executor = clientExecutor;
                if (executor == null || executor.isShutdown()) {
                    client.close();
                    break;
                }
                activeSockets.add(client);
                executor.execute(() -> handleClient(client));
            } catch (SocketException error) {
                if (!stopped.get()) {
                    listener.onStatus(false, 0, "HTTP listener closed: " + error.getMessage());
                }
                break;
            } catch (IOException error) {
                if (!stopped.get()) {
                    listener.onStatus(false, 0, "HTTP accept error: " + error.getMessage());
                }
                break;
            }
        }
    }

    private void handleClient(Socket socket) {
        try {
            socket.setSoTimeout(30_000);
            BufferedInputStream input = new BufferedInputStream(socket.getInputStream(), 16 * 1024);
            OutputStream output = socket.getOutputStream();

            String requestLine = readLine(input);
            if (requestLine == null || requestLine.isEmpty()) {
                return;
            }
            if (requestLine.contains("/upnp/")) {
                listener.onDiagnostic("upnp_request_line", requestLine);
            }
            String[] parts = requestLine.split(" ");
            if (parts.length < 2) {
                sendError(output, 400, "Bad Request", "Malformed request line.");
                return;
            }
            String method = parts[0].toUpperCase(Locale.ROOT);
            String rawTarget = parts[1];

            Map<String, String> headers = new HashMap<>();
            String headerLine;
            int headerBytes = requestLine.length();
            while ((headerLine = readLine(input)) != null && !headerLine.isEmpty()) {
                headerBytes += headerLine.length() + 2;
                if (headerBytes > MAX_HEADER_BYTES) {
                    sendError(output, 431, "Request Header Fields Too Large", "Headers too large.");
                    return;
                }
                int colon = headerLine.indexOf(':');
                if (colon > 0) {
                    String name = headerLine.substring(0, colon).trim().toLowerCase(Locale.ROOT);
                    String value = headerLine.substring(colon + 1).trim();
                    headers.put(name, value);
                }
            }

            String rawPath = rawTarget;
            String query = "";
            int qIndex = rawTarget.indexOf('?');
            if (qIndex >= 0) {
                rawPath = rawTarget.substring(0, qIndex);
                query = rawTarget.substring(qIndex + 1);
            }

            if (!isPublicMediaRequest(method, rawPath)
                    && !isAuthorized(headers.get("authorization"))) {
                sendUnauthorized(output);
                return;
            }

            dispatch(method, rawPath, query, headers, input, output);
        } catch (IOException ignored) {
        } catch (Exception error) {
            try {
                sendError(socket.getOutputStream(), 500, "Internal Server Error",
                        error.getMessage() == null ? "Server error." : error.getMessage());
            } catch (IOException ignored) {
            }
        } finally {
            activeSockets.remove(socket);
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }

    private void dispatch(
            String method,
            String rawPath,
            String query,
            Map<String, String> headers,
            InputStream input,
            OutputStream output
    ) throws Exception {
        if (rawPath.startsWith("/upnp/")) {
            listener.onDiagnostic("upnp_http_request", method + " " + rawPath);
        }
        if ("SUBSCRIBE".equals(method) && "/upnp/event/contentdirectory".equals(rawPath)) {
            handleSubscribe(headers, output);
            return;
        }
        if ("UNSUBSCRIBE".equals(method) && "/upnp/event/contentdirectory".equals(rawPath)) {
            String sid = headers.get("sid");
            if (sid != null) subscriptions.remove(sid);
            sendEmpty(output, 200, "OK", "");
            return;
        }
        if ("GET".equals(method) || "HEAD".equals(method)) {
            boolean headOnly = "HEAD".equals(method);
            if ("/upnp/device.xml".equals(rawPath)) {
                sendXml(output, upnpDeviceDescription(), headOnly);
                return;
            }
            if ("/upnp/contentdirectory.xml".equals(rawPath)) {
                sendXml(output, contentDirectoryScpd(), headOnly);
                return;
            }
            if ("/upnp/connectionmanager.xml".equals(rawPath)) {
                sendXml(output, connectionManagerScpd(), headOnly);
                return;
            }
            if ("/api/status".equals(rawPath) || "/.receiver/status.json".equals(rawPath)) {
                serveControlFile(".receiver/status.json", "application/json; charset=utf-8", headOnly, output);
                return;
            }
            if (rawPath.startsWith("/api/jobs/")) {
                String jobId = rawPath.substring("/api/jobs/".length());
                serveJobResult(jobId, headOnly, output);
                return;
            }
            if (rawPath.startsWith("/.receiver/results/") && rawPath.endsWith(".json")) {
                String jobId = rawPath.substring("/.receiver/results/".length(),
                        rawPath.length() - ".json".length());
                serveJobResult(jobId, headOnly, output);
                return;
            }
            if ("/playlist.m3u".equals(rawPath)) {
                servePlaylist(headers.get("host"), headOnly, output);
                return;
            }

            String storagePath = extractFilesPath(rawPath);
            if (storagePath == null) {
                sendError(output, 404, "Not Found", "Unknown endpoint.");
                return;
            }
            servePath(storagePath, query, headers, headOnly, output);
            return;
        }

        if ("POST".equals(method)) {
            if ("/upnp/control/contentdirectory".equals(rawPath)) {
                handleContentDirectorySoap(headers, input, output);
                return;
            }
            if ("/upnp/control/connectionmanager".equals(rawPath)) {
                handleConnectionManagerSoap(headers, input, output);
                return;
            }
            if ("/api/jobs".equals(rawPath)) {
                handleCreateJob(null, headers, input, output);
                return;
            }
            if ("/api/mkdir".equals(rawPath)) {
                JSONObject json = readJsonBody(headers, input);
                String path = normalizeStoragePath(json.optString("path", ""));
                storage.makeDirectory(path);
                notifyContentChanged();
                sendJson(output, 200, "OK", "{\"ok\":true}");
                return;
            }
            if ("/api/rename".equals(rawPath)) {
                JSONObject json = readJsonBody(headers, input);
                String source = normalizeStoragePath(json.optString("source", ""));
                String destination = normalizeStoragePath(json.optString("destination", ""));
                storage.rename(source, destination);
                notifyContentChanged();
                sendJson(output, 200, "OK", "{\"ok\":true}");
                return;
            }
            String storagePath = extractFilesPath(rawPath);
            if (storagePath != null && !storagePath.isEmpty()) {
                handleUpload(storagePath, headers, query, input, output);
                return;
            }
            sendError(output, 404, "Not Found", "Unknown endpoint.");
            return;
        }

        if ("PUT".equals(method)) {
            if (rawPath.startsWith("/.receiver/jobs/") && rawPath.endsWith(".json")) {
                String jobId = rawPath.substring("/.receiver/jobs/".length(),
                        rawPath.length() - ".json".length());
                handleCreateJob(jobId, headers, input, output);
                return;
            }
            String storagePath = extractFilesPath(rawPath);
            if (storagePath != null && !storagePath.isEmpty()) {
                handleUpload(storagePath, headers, query, input, output);
                return;
            }
            sendError(output, 400, "Bad Request", "Target file path is required.");
            return;
        }

        if ("DELETE".equals(method)) {
            String storagePath = extractFilesPath(rawPath);
            if (storagePath == null || storagePath.isEmpty()) {
                sendError(output, 400, "Bad Request", "Target path is required.");
                return;
            }
            Map<String, Object> item = storage.stat(storagePath);
            if (Boolean.TRUE.equals(item.get("isDirectory"))) {
                storage.removeDirectory(storagePath);
            } else {
                storage.delete(storagePath);
            }
            notifyContentChanged();
            sendJson(output, 200, "OK", "{\"ok\":true}");
            return;
        }

        sendError(output, 405, "Method Not Allowed", "Unsupported HTTP method: " + method);
    }

    private String upnpDeviceDescription() {
        UpnpSsdpServer discovery = upnp;
        String uuid = discovery == null ? "uuid:" + UUID.randomUUID() : discovery.getUuid();
        return "<?xml version=\"1.0\" encoding=\"utf-8\"?>"
                + "<root xmlns=\"urn:schemas-upnp-org:device-1-0\"><specVersion><major>1</major><minor>0</minor></specVersion>"
                + "<device><deviceType>" + UpnpSsdpServer.MEDIA_SERVER + "</deviceType>"
                + "<friendlyName>HTTP Media Server</friendlyName><manufacturer>HTTP Server</manufacturer>"
                + "<modelName>HTTP Media Server</modelName><UDN>" + uuid + "</UDN>"
                + "<dlna:X_DLNADOC xmlns:dlna=\"urn:schemas-dlna-org:device-1-0\">DMS-1.50</dlna:X_DLNADOC><serviceList>"
                + "<service><serviceType>" + UpnpSsdpServer.CONTENT_DIRECTORY + "</serviceType>"
                + "<serviceId>urn:upnp-org:serviceId:ContentDirectory</serviceId>"
                + "<SCPDURL>/upnp/contentdirectory.xml</SCPDURL><controlURL>/upnp/control/contentdirectory</controlURL>"
                + "<eventSubURL>/upnp/event/contentdirectory</eventSubURL></service>"
                + "<service><serviceType>" + UpnpSsdpServer.CONNECTION_MANAGER + "</serviceType>"
                + "<serviceId>urn:upnp-org:serviceId:ConnectionManager</serviceId>"
                + "<SCPDURL>/upnp/connectionmanager.xml</SCPDURL><controlURL>/upnp/control/connectionmanager</controlURL>"
                + "<eventSubURL>/upnp/event/connectionmanager</eventSubURL></service>"
                + "</serviceList></device></root>";
    }

    private String contentDirectoryScpd() {
        return "<?xml version=\"1.0\" encoding=\"utf-8\"?><scpd xmlns=\"urn:schemas-upnp-org:service-1-0\">"
                + "<specVersion><major>1</major><minor>0</minor></specVersion><actionList>"
                + "<action><name>Browse</name><argumentList>"
                + "<argument><name>ObjectID</name><direction>in</direction><relatedStateVariable>A_ARG_TYPE_ObjectID</relatedStateVariable></argument>"
                + "<argument><name>BrowseFlag</name><direction>in</direction><relatedStateVariable>A_ARG_TYPE_BrowseFlag</relatedStateVariable></argument>"
                + "<argument><name>Filter</name><direction>in</direction><relatedStateVariable>A_ARG_TYPE_Filter</relatedStateVariable></argument>"
                + "<argument><name>StartingIndex</name><direction>in</direction><relatedStateVariable>A_ARG_TYPE_Index</relatedStateVariable></argument>"
                + "<argument><name>RequestedCount</name><direction>in</direction><relatedStateVariable>A_ARG_TYPE_Count</relatedStateVariable></argument>"
                + "<argument><name>SortCriteria</name><direction>in</direction><relatedStateVariable>A_ARG_TYPE_SortCriteria</relatedStateVariable></argument>"
                + "<argument><name>Result</name><direction>out</direction><relatedStateVariable>A_ARG_TYPE_Result</relatedStateVariable></argument>"
                + "<argument><name>NumberReturned</name><direction>out</direction><relatedStateVariable>A_ARG_TYPE_Count</relatedStateVariable></argument>"
                + "<argument><name>TotalMatches</name><direction>out</direction><relatedStateVariable>A_ARG_TYPE_Count</relatedStateVariable></argument>"
                + "<argument><name>UpdateID</name><direction>out</direction><relatedStateVariable>SystemUpdateID</relatedStateVariable></argument>"
                + "</argumentList></action><action><name>GetSearchCapabilities</name></action>"
                + "<action><name>GetSortCapabilities</name></action><action><name>GetSystemUpdateID</name></action></actionList>"
                + "<serviceStateTable><stateVariable sendEvents=\"no\"><name>A_ARG_TYPE_ObjectID</name><dataType>string</dataType></stateVariable>"
                + "<stateVariable sendEvents=\"no\"><name>A_ARG_TYPE_BrowseFlag</name><dataType>string</dataType></stateVariable>"
                + "<stateVariable sendEvents=\"no\"><name>A_ARG_TYPE_Filter</name><dataType>string</dataType></stateVariable>"
                + "<stateVariable sendEvents=\"no\"><name>A_ARG_TYPE_Index</name><dataType>ui4</dataType></stateVariable>"
                + "<stateVariable sendEvents=\"no\"><name>A_ARG_TYPE_Count</name><dataType>ui4</dataType></stateVariable>"
                + "<stateVariable sendEvents=\"no\"><name>A_ARG_TYPE_SortCriteria</name><dataType>string</dataType></stateVariable>"
                + "<stateVariable sendEvents=\"no\"><name>A_ARG_TYPE_Result</name><dataType>string</dataType></stateVariable>"
                + "<stateVariable sendEvents=\"yes\"><name>SystemUpdateID</name><dataType>ui4</dataType></stateVariable>"
                + "</serviceStateTable></scpd>";
    }

    private String connectionManagerScpd() {
        return "<?xml version=\"1.0\" encoding=\"utf-8\"?><scpd xmlns=\"urn:schemas-upnp-org:service-1-0\">"
                + "<specVersion><major>1</major><minor>0</minor></specVersion><actionList>"
                + "<action><name>GetProtocolInfo</name></action><action><name>GetCurrentConnectionIDs</name></action>"
                + "</actionList></scpd>";
    }

    private void handleContentDirectorySoap(Map<String, String> headers, InputStream input, OutputStream output)
            throws Exception {
        listener.onDiagnostic("upnp_soap_request", "SOAPACTION=" + headers.getOrDefault("soapaction", "missing")
                + ", contentLength=" + headers.getOrDefault("content-length", "missing"));
        Document request;
        try {
            request = parseSoap(headers, input);
        } catch (Exception error) {
            listener.onDiagnostic("upnp_soap_parse_failed", String.valueOf(error.getMessage()));
            throw error;
        }
        String action = soapAction(headers, request);
        listener.onDiagnostic("upnp_soap_action", "action=" + action);
        String response;
        if ("Browse".equals(action)) {
            String objectId = soapValue(request, "ObjectID");
            String browseFlag = soapValue(request, "BrowseFlag");
            int start = parseNonNegativeInt(soapValue(request, "StartingIndex"), 0);
            int requested = parseNonNegativeInt(soapValue(request, "RequestedCount"), 0);
            BrowseResult result = browse(objectId, browseFlag, start, requested, headers.get("host"));
            listener.onDiagnostic("upnp_browse", "object=" + objectId + ", returned=" + result.returned
                    + ", total=" + result.total + ", update=" + systemUpdateId.get());
            response = "<u:BrowseResponse xmlns:u=\"" + UpnpSsdpServer.CONTENT_DIRECTORY + "\">"
                    + "<Result>" + xmlEscape(result.didllite) + "</Result>"
                    + "<NumberReturned>" + result.returned + "</NumberReturned>"
                    + "<TotalMatches>" + result.total + "</TotalMatches><UpdateID>" + systemUpdateId.get() + "</UpdateID>"
                    + "</u:BrowseResponse>";
        } else if ("GetSystemUpdateID".equals(action)) {
            response = "<u:GetSystemUpdateIDResponse xmlns:u=\"" + UpnpSsdpServer.CONTENT_DIRECTORY
                    + "\"><Id>" + systemUpdateId.get() + "</Id></u:GetSystemUpdateIDResponse>";
        } else if ("GetSearchCapabilities".equals(action)) {
            response = "<u:GetSearchCapabilitiesResponse xmlns:u=\"" + UpnpSsdpServer.CONTENT_DIRECTORY
                    + "\"><SearchCaps></SearchCaps></u:GetSearchCapabilitiesResponse>";
        } else if ("GetSortCapabilities".equals(action)) {
            response = "<u:GetSortCapabilitiesResponse xmlns:u=\"" + UpnpSsdpServer.CONTENT_DIRECTORY
                    + "\"><SortCaps></SortCaps></u:GetSortCapabilitiesResponse>";
        } else {
            sendError(output, 401, "Invalid Action", "Unsupported ContentDirectory action.");
            return;
        }
        sendSoapResponse(output, UpnpSsdpServer.CONTENT_DIRECTORY, action, response);
    }

    private void handleConnectionManagerSoap(Map<String, String> headers, InputStream input, OutputStream output)
            throws Exception {
        Document request = parseSoap(headers, input);
        String action = soapAction(headers, request);
        String response;
        if ("GetProtocolInfo".equals(action)) {
            response = "<u:GetProtocolInfoResponse xmlns:u=\"" + UpnpSsdpServer.CONNECTION_MANAGER
                    + "\"><Source>http-get:*:*:*</Source><Sink></Sink></u:GetProtocolInfoResponse>";
        } else if ("GetCurrentConnectionIDs".equals(action)) {
            response = "<u:GetCurrentConnectionIDsResponse xmlns:u=\"" + UpnpSsdpServer.CONNECTION_MANAGER
                    + "\"><ConnectionIDs></ConnectionIDs></u:GetCurrentConnectionIDsResponse>";
        } else {
            sendError(output, 401, "Invalid Action", "Unsupported ConnectionManager action.");
            return;
        }
        sendSoapResponse(output, UpnpSsdpServer.CONNECTION_MANAGER, action, response);
    }

    private BrowseResult browse(String objectId, String browseFlag, int start, int requestedCount, String host)
            throws Exception {
        String path = "0".equals(objectId) || objectId == null ? "" : normalizeStoragePath(objectId);
        List<Map<String, Object>> entries;
        boolean metadata = "BrowseMetadata".equals(browseFlag);
        if (metadata && path.isEmpty()) {
            int count = collectRootMedia().size();
            String root = "<DIDL-Lite xmlns=\"urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/\" "
                    + "xmlns:dc=\"http://purl.org/dc/elements/1.1/\" "
                    + "xmlns:upnp=\"urn:schemas-upnp-org:metadata-1-0/upnp/\">"
                    + "<container id=\"0\" parentID=\"-1\" restricted=\"1\" childCount=\"" + count
                    + "\"><dc:title>All media</dc:title><upnp:class>object.container.storageFolder</upnp:class>"
                    + "</container></DIDL-Lite>";
            return new BrowseResult(root, 1, 1);
        } else if (metadata) {
            Map<String, Object> item = storage.stat(path);
            entries = new ArrayList<>();
            entries.add(item);
        } else {
            if (path.isEmpty()) {
                entries = collectRootMedia();
            } else {
                entries = storage.listDirectory(path);
                recordDirectorySnapshot(path, entries);
            }
        }
        boolean flattenedRoot = !metadata && path.isEmpty();
        List<Map<String, Object>> visible = new ArrayList<>();
        for (Map<String, Object> entry : entries) {
            String name = String.valueOf(entry.get("name"));
            if (".receiver".equals(name)) continue;
            if (flattenedRoot || Boolean.TRUE.equals(entry.get("isDirectory")) || isMediaFile(entry, name)) visible.add(entry);
        }
        int from = metadata ? 0 : Math.min(start, visible.size());
        int to = metadata ? visible.size() : requestedCount <= 0
                ? visible.size() : Math.min(visible.size(), from + requestedCount);
        StringBuilder didl = new StringBuilder("<DIDL-Lite xmlns=\"urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/\" xmlns:dc=\"http://purl.org/dc/elements/1.1/\" xmlns:upnp=\"urn:schemas-upnp-org:metadata-1-0/upnp/\">");
        for (int index = from; index < to; index++) {
            Map<String, Object> entry = visible.get(index);
            String name = String.valueOf(entry.get("name"));
            boolean directory = Boolean.TRUE.equals(entry.get("isDirectory"));
            String childPath = metadata ? path : flattenedRoot
                    ? String.valueOf(entry.get("relativePath"))
                    : path.isEmpty() ? name : path + "/" + name;
            int lastSlash = childPath.lastIndexOf('/');
            String parent = flattenedRoot || lastSlash < 0 ? "0" : childPath.substring(0, lastSlash);
            if (directory) {
                int childCount = upnpVisibleCount(childPath);
                didl.append("<container id=\"").append(xmlEscape(childPath)).append("\" parentID=\"")
                        .append(xmlEscape(parent)).append("\" restricted=\"1\" childCount=\"")
                        .append(childCount).append("\"><dc:title>").append(xmlEscape(name))
                        .append("</dc:title><upnp:class>object.container.storageFolder</upnp:class></container>");
            } else {
                String mime = mediaMimeType(entry, name);
                String authority = host;
                if (authority == null || authority.isEmpty()) {
                    UpnpSsdpServer discovery = upnp;
                    authority = discovery == null
                            ? "127.0.0.1:" + activePort
                            : discovery.getLocation().substring(
                                    "http://".length(),
                                    discovery.getLocation().indexOf("/upnp/")
                            );
                }
                String url = "http://" + authority + "/files/" + encodePath(childPath);
                String itemClass = mime.startsWith("video/") ? "object.item.videoItem"
                        : mime.startsWith("audio/") ? "object.item.audioItem.musicTrack"
                        : mime.startsWith("image/") ? "object.item.imageItem.photo" : "object.item.videoItem";
                didl.append("<item id=\"").append(xmlEscape(childPath)).append("\" parentID=\"")
                        .append(xmlEscape(parent)).append("\" restricted=\"1\"><dc:title>")
                        .append(xmlEscape(name)).append("</dc:title><upnp:class>").append(itemClass)
                        .append("</upnp:class><res protocolInfo=\"http-get:*:").append(xmlEscape(mime))
                        .append(":DLNA.ORG_OP=01\" size=\"").append(asLong(entry.get("size")))
                        .append("\">").append(xmlEscape(url)).append("</res>");
                long modified = asLong(entry.get("lastModified"));
                if (modified > 0) {
                    java.text.SimpleDateFormat date = new java.text.SimpleDateFormat(
                            "yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US);
                    date.setTimeZone(java.util.TimeZone.getTimeZone("GMT"));
                    didl.append("<dc:date>").append(date.format(new java.util.Date(modified))).append("</dc:date>");
                }
                didl.append("</item>");
            }
        }
        didl.append("</DIDL-Lite>");
        return new BrowseResult(didl.toString(), to - from, visible.size());
    }

    private static final class BrowseResult {
        final String didllite;
        final int returned;
        final int total;

        BrowseResult(String didllite, int returned, int total) {
            this.didllite = didllite;
            this.returned = returned;
            this.total = total;
        }
    }

    private void recordDirectorySnapshot(String path, List<Map<String, Object>> entries) {
        List<String> rows = new ArrayList<>();
        for (Map<String, Object> item : entries) {
            String name = String.valueOf(item.get("name"));
            if (".receiver".equals(name)) continue;
            rows.add(name + ":" + item.get("isDirectory") + ":" + item.get("size") + ":"
                    + item.get("lastModified") + ":" + item.get("mimeType"));
        }
        java.util.Collections.sort(rows);
        String signature = Integer.toHexString(rows.hashCode());
        String prior = directorySnapshots.put(path, signature);
        if (prior != null && !prior.equals(signature)) notifyContentChanged();
    }

    private List<Map<String, Object>> collectRootMedia() throws Exception {
        List<Map<String, Object>> media = new ArrayList<>();
        try {
            collectRootMedia("", 0, media);
        } catch (Exception error) {
            listener.onDiagnostic("upnp_scan_failed", String.valueOf(error.getMessage()));
            throw error;
        }
        return media;
    }

    private void collectRootMedia(String path, int depth, List<Map<String, Object>> media)
            throws Exception {
        if (depth > MAX_UPNP_SCAN_DEPTH || media.size() >= MAX_UPNP_MEDIA_ITEMS) return;
        List<Map<String, Object>> entries = storage.listDirectory(path);
        recordDirectorySnapshot(path, entries);
        int folders = 0;
        int recognized = 0;
        int ignored = 0;
        Map<String, Integer> ignoredTypes = new HashMap<>();
        for (Map<String, Object> entry : entries) {
            if (media.size() >= MAX_UPNP_MEDIA_ITEMS) return;
            String name = String.valueOf(entry.get("name"));
            if (".receiver".equals(name) || name.startsWith(".")) continue;
            String childPath = path.isEmpty() ? name : path + "/" + name;
            if (Boolean.TRUE.equals(entry.get("isDirectory"))) {
                folders++;
                collectRootMedia(childPath, depth + 1, media);
            } else if (isMediaFile(entry, name)) {
                Map<String, Object> item = new HashMap<>(entry);
                item.put("relativePath", childPath);
                media.add(item);
                recognized++;
            } else {
                ignored++;
                String type = String.valueOf(entry.getOrDefault("mimeType", guessMimeType(name)));
                ignoredTypes.put(type, ignoredTypes.getOrDefault(type, 0) + 1);
            }
        }
        listener.onDiagnostic("upnp_scan_directory", "path=" + (path.isEmpty() ? "/" : path)
                + ", entries=" + entries.size() + ", folders=" + folders + ", media=" + recognized
                + ", ignored=" + ignored + ", ignoredTypes=" + ignoredTypes);
    }

    private static boolean isMediaFile(Map<String, Object> entry, String name) {
        String mime = mediaMimeType(entry, name);
        return mime.startsWith("video/") || mime.startsWith("audio/") || mime.startsWith("image/");
    }

    private int upnpVisibleCount(String path) throws Exception {
        int count = 0;
        for (Map<String, Object> entry : storage.listDirectory(path)) {
            String name = String.valueOf(entry.get("name"));
            if (!".receiver".equals(name)
                    && (Boolean.TRUE.equals(entry.get("isDirectory")) || isMediaFile(entry, name))) {
                count++;
            }
        }
        return count;
    }

    private static String mediaMimeType(Map<String, Object> entry, String name) {
        Object storedType = entry.get("mimeType");
        if (storedType instanceof String) {
            String mime = ((String) storedType).toLowerCase(Locale.ROOT);
            if (mime.startsWith("video/") || mime.startsWith("audio/") || mime.startsWith("image/")) {
                return mime;
            }
        }
        return guessMimeType(name);
    }

    private static int parseNonNegativeInt(String value, int fallback) {
        try {
            int parsed = Integer.parseInt(value);
            return Math.max(0, parsed);
        } catch (Exception ignored) {
            return fallback;
        }
    }

    private Document parseSoap(Map<String, String> headers, InputStream input) throws Exception {
        long length = parseContentLength(headers.get("content-length"));
        if (length < 0 || length > MAX_CONTROL_BODY_BYTES) throw new IOException("Invalid SOAP body length.");
        byte[] bytes = new byte[(int) length];
        int offset = 0;
        while (offset < bytes.length) {
            int count = input.read(bytes, offset, bytes.length - offset);
            if (count < 0) throw new IOException("Incomplete SOAP request.");
            offset += count;
        }
        String xml = new String(bytes, StandardCharsets.UTF_8);
        if (xml.toUpperCase(Locale.ROOT).contains("<!DOCTYPE")) {
            throw new IOException("DOCTYPE declarations are not allowed in SOAP requests.");
        }
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        factory.setExpandEntityReferences(false);
        try {
            factory.setXIncludeAware(false);
        } catch (UnsupportedOperationException ignored) {
            // Android's built-in parser does not implement XInclude.
        }
        setXmlFeatureIfSupported(factory, "http://apache.org/xml/features/disallow-doctype-decl", true);
        setXmlFeatureIfSupported(factory, "http://xml.org/sax/features/external-general-entities", false);
        setXmlFeatureIfSupported(factory, "http://xml.org/sax/features/external-parameter-entities", false);
        javax.xml.parsers.DocumentBuilder builder = factory.newDocumentBuilder();
        builder.setEntityResolver((publicId, systemId) -> {
            throw new SAXException("External entities are not allowed in SOAP requests.");
        });
        return builder.parse(new InputSource(new StringReader(xml)));
    }

    private static void setXmlFeatureIfSupported(DocumentBuilderFactory factory, String feature,
            boolean enabled) {
        try {
            factory.setFeature(feature, enabled);
        } catch (Exception ignored) {
            // DTD declarations are rejected before parsing, so unsupported hardening flags are safe to skip.
        }
    }

    private static String soapAction(Map<String, String> headers, Document document) {
        String value = headers.get("soapaction");
        if (value != null) {
            int hash = value.lastIndexOf('#');
            if (hash >= 0) return value.substring(hash + 1).replace("\"", "").trim();
        }
        NodeList nodes = document.getElementsByTagNameNS("*", "Body");
        if (nodes.getLength() == 0 || nodes.item(0).getFirstChild() == null) return "";
        return nodes.item(0).getFirstChild().getLocalName();
    }

    private static String soapValue(Document document, String name) {
        NodeList nodes = document.getElementsByTagNameNS("*", name);
        return nodes.getLength() == 0 ? "" : nodes.item(0).getTextContent().trim();
    }

    private static String xmlEscape(String value) {
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&apos;");
    }

    private static void sendXml(OutputStream output, String xml, boolean headOnly) throws IOException {
        byte[] body = xml.getBytes(StandardCharsets.UTF_8);
        String headers = "HTTP/1.1 200 OK\r\nContent-Type: text/xml; charset=utf-8\r\n"
                + "Content-Length: " + body.length + "\r\nConnection: close\r\n\r\n";
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        if (!headOnly) output.write(body);
        output.flush();
    }

    private static void sendSoapResponse(OutputStream output, String service, String action, String body)
            throws IOException {
        String envelope = "<?xml version=\"1.0\" encoding=\"utf-8\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body>"
                + body + "</s:Body></s:Envelope>";
        byte[] bytes = envelope.getBytes(StandardCharsets.UTF_8);
        String headers = "HTTP/1.1 200 OK\r\nContent-Type: text/xml; charset=\"utf-8\"\r\n"
                + "EXT:\r\nSOAPACTION: \"" + service + "#" + action + "\"\r\nContent-Length: "
                + bytes.length + "\r\nConnection: close\r\n\r\n";
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        output.write(bytes);
        output.flush();
    }

    private void serveControlFile(String path, String contentType, boolean headOnly, OutputStream output)
            throws Exception {
        byte[] bytes = readAllFromStorage(path);
        String headers = "HTTP/1.1 200 OK\r\n" +
                "Content-Type: " + contentType + "\r\n" +
                "Content-Length: " + bytes.length + "\r\n" +
                "Cache-Control: no-store\r\n" +
                "Connection: close\r\n\r\n";
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        if (!headOnly) {
            output.write(bytes);
        }
        output.flush();
    }

    private void serveJobResult(String jobId, boolean headOnly, OutputStream output) throws Exception {
        if (!jobId.matches("[A-Za-z0-9_-]{1,64}")) {
            sendError(output, 400, "Bad Request", "Invalid job ID.");
            return;
        }
        String path = ".receiver/results/" + jobId + ".json";
        try {
            serveControlFile(path, "application/json; charset=utf-8", headOnly, output);
        } catch (IOException notFound) {
            sendError(output, 404, "Not Found", "Job result not found.");
        }
    }

    private void handleCreateJob(
            String pathJobId,
            Map<String, String> headers,
            InputStream input,
            OutputStream output
    ) throws Exception {
        JSONObject json = readJsonBody(headers, input);
        String jobId = pathJobId != null ? pathJobId : json.optString("id", "").trim();
        if (jobId.isEmpty()) {
            jobId = "job_" + System.currentTimeMillis();
        }
        if (!jobId.matches("[A-Za-z0-9_-]{1,64}")) {
            sendError(output, 400, "Bad Request", "Invalid job ID.");
            return;
        }
        String url = json.optString("url", "").trim();
        if (url.isEmpty()) {
            sendError(output, 400, "Bad Request", "Job URL is required.");
            return;
        }
        json.put("id", jobId);
        byte[] payload = json.toString().getBytes(StandardCharsets.UTF_8);
        String jobPath = ".receiver/jobs/" + jobId + ".json";
        int writerId = storage.startWriting(jobPath, false, 0);
        boolean finished = false;
        try {
            storage.writeChunk(writerId, payload);
            storage.finishWriting(writerId);
            finished = true;
        } finally {
            if (!finished) {
                storage.cancelWriting(writerId);
            }
        }
        listener.onFilePublished(jobPath);
        JSONObject response = new JSONObject().put("ok", true).put("id", jobId);
        sendJson(output, 201, "Created", response.toString());
    }

    private void handleUpload(
            String storagePath,
            Map<String, String> headers,
            String query,
            InputStream input,
            OutputStream output
    ) throws Exception {
        boolean append = "true".equalsIgnoreCase(headers.get("x-append")) ||
                query.contains("append=true");
        long contentLength = parseContentLength(headers.get("content-length"));
        int writerId = storage.startWriting(storagePath, append, 0);
        boolean finished = false;
        try {
            byte[] buffer = new byte[STREAM_CHUNK_BYTES];
            if (contentLength >= 0) {
                long remaining = contentLength;
                while (remaining > 0) {
                    int toRead = (int) Math.min(buffer.length, remaining);
                    int count = input.read(buffer, 0, toRead);
                    if (count < 0) {
                        throw new IOException("Unexpected end of upload stream.");
                    }
                    if (count > 0) {
                        byte[] chunk = count == buffer.length
                                ? buffer
                                : java.util.Arrays.copyOf(buffer, count);
                        storage.writeChunk(writerId, chunk);
                        remaining -= count;
                    }
                }
            } else {
                int count;
                while ((count = input.read(buffer)) != -1) {
                    if (count > 0) {
                        byte[] chunk = count == buffer.length
                                ? buffer
                                : java.util.Arrays.copyOf(buffer, count);
                        storage.writeChunk(writerId, chunk);
                    }
                }
            }
            storage.finishWriting(writerId);
            finished = true;
            notifyContentChanged();
            sendJson(output, 201, "Created", "{\"ok\":true}");
        } finally {
            if (!finished) {
                storage.cancelWriting(writerId);
            }
        }
    }

    private void servePath(
            String storagePath,
            String query,
            Map<String, String> headers,
            boolean headOnly,
            OutputStream output
    ) throws Exception {
        Map<String, Object> item;
        try {
            item = storage.stat(storagePath);
        } catch (IOException error) {
            sendError(output, 404, "Not Found", "File or folder not found.");
            return;
        }

        if (Boolean.TRUE.equals(item.get("isDirectory"))) {
            List<Map<String, Object>> entries = storage.listDirectory(storagePath);
            String accept = headers.getOrDefault("accept", "");
            if (query.contains("format=json") || accept.contains("application/json")) {
                JSONArray array = new JSONArray();
                for (Map<String, Object> entry : entries) {
                    String name = String.valueOf(entry.get("name"));
                    if (".receiver".equals(name)) {
                        continue;
                    }
                    boolean isDir = Boolean.TRUE.equals(entry.get("isDirectory"));
                    JSONObject obj = new JSONObject()
                            .put("name", name)
                            .put("isDirectory", isDir)
                            .put("size", asLong(entry.get("size")))
                            .put("lastModified", asLong(entry.get("lastModified")));
                    if (!isDir) {
                        obj.put("mimeType", guessMimeType(name));
                    }
                    array.put(obj);
                }
                JSONObject wrapper = new JSONObject()
                        .put("path", storagePath)
                        .put("items", array);
                byte[] body = wrapper.toString().getBytes(StandardCharsets.UTF_8);
                String respHeaders = "HTTP/1.1 200 OK\r\n" +
                        "Content-Type: application/json; charset=utf-8\r\n" +
                        "Content-Length: " + body.length + "\r\n" +
                        "Connection: close\r\n\r\n";
                output.write(respHeaders.getBytes(StandardCharsets.US_ASCII));
                if (!headOnly) {
                    output.write(body);
                }
                output.flush();
                return;
            }

            String html = buildDirectoryHtml(storagePath, entries);
            byte[] body = html.getBytes(StandardCharsets.UTF_8);
            String respHeaders = "HTTP/1.1 200 OK\r\n" +
                    "Content-Type: text/html; charset=utf-8\r\n" +
                    "Content-Length: " + body.length + "\r\n" +
                    "Connection: close\r\n\r\n";
            output.write(respHeaders.getBytes(StandardCharsets.US_ASCII));
            if (!headOnly) {
                output.write(body);
            }
            output.flush();
            return;
        }

        long fileSize = asLong(item.get("size"));
        long modified = asLong(item.get("lastModified"));
        String etag = "\"" + Integer.toHexString((storagePath + ":" + fileSize + ":" + modified).hashCode()) + "\"";
        String lastModified = httpDate(modified);
        if (etag.equals(headers.get("if-none-match"))) {
            writeResponseHeaders(output, "HTTP/1.1 304 Not Modified\r\nETag: " + etag
                    + "\r\nLast-Modified: " + lastModified + "\r\nConnection: close\r\n\r\n");
            return;
        }
        String mimeType = mediaMimeType(item, storagePath);
        String rangeHeader = headers.get("range");
        if (rangeHeader != null) listener.onDiagnostic("http_range_request", "file=" + storagePath + ", range=" + rangeHeader);
        String ifRange = headers.get("if-range");
        if (rangeHeader != null && ifRange != null && !ifRange.equals(etag) && !ifRange.equals(lastModified)) {
            rangeHeader = null;
        }
        long start = 0;
        long end = fileSize > 0 ? fileSize - 1 : 0;
        boolean partial = false;

        if (rangeHeader != null && rangeHeader.toLowerCase(Locale.ROOT).startsWith("bytes=")) {
            if (fileSize <= 0) {
                sendRangeNotSatisfiable(output, fileSize);
                return;
            }
            String spec = rangeHeader.substring("bytes=".length()).trim();
            int comma = spec.indexOf(',');
            if (comma >= 0) {
                spec = spec.substring(0, comma).trim();
            }
            int dash = spec.indexOf('-');
            if (dash < 0) {
                sendRangeNotSatisfiable(output, fileSize);
                return;
            }
            String startStr = spec.substring(0, dash).trim();
            String endStr = spec.substring(dash + 1).trim();
            try {
                if (startStr.isEmpty()) {
                    long suffix = Long.parseLong(endStr);
                    if (suffix <= 0) {
                        sendRangeNotSatisfiable(output, fileSize);
                        return;
                    }
                    start = Math.max(0, fileSize - suffix);
                    end = fileSize - 1;
                } else {
                    start = Long.parseLong(startStr);
                    end = endStr.isEmpty() ? fileSize - 1 : Long.parseLong(endStr);
                }
            } catch (NumberFormatException error) {
                sendRangeNotSatisfiable(output, fileSize);
                return;
            }
            if (start < 0 || start >= fileSize || end < start) {
                sendRangeNotSatisfiable(output, fileSize);
                return;
            }
            end = Math.min(end, fileSize - 1);
            partial = true;
        }

        long contentLength = fileSize == 0 ? 0 : (end - start + 1);
        StringBuilder resp = new StringBuilder();
        if (partial) {
            resp.append("HTTP/1.1 206 Partial Content\r\n");
            resp.append("Content-Range: bytes ").append(start).append('-')
                    .append(end).append('/').append(fileSize).append("\r\n");
        } else {
            resp.append("HTTP/1.1 200 OK\r\n");
        }
        resp.append("Content-Type: ").append(mimeType).append("\r\n");
        resp.append("ETag: ").append(etag).append("\r\n");
        resp.append("Last-Modified: ").append(lastModified).append("\r\n");
        resp.append("Accept-Ranges: bytes\r\n");
        resp.append("Content-Length: ").append(contentLength).append("\r\n");
        resp.append("Connection: close\r\n\r\n");
        output.write(resp.toString().getBytes(StandardCharsets.US_ASCII));

        if (headOnly || contentLength == 0) {
            output.flush();
            return;
        }

        long seekStartedAt = System.currentTimeMillis();
        int readerId = storage.startReading(storagePath, start);
        if (start > 0) {
            listener.onDiagnostic("http_range_seek_ready", "file=" + storagePath
                    + ", offset=" + start + ", elapsedMs="
                    + (System.currentTimeMillis() - seekStartedAt));
        }
        try {
            long remaining = contentLength;
            while (remaining > 0) {
                int toRead = (int) Math.min(STREAM_CHUNK_BYTES, remaining);
                byte[] chunk = storage.readChunk(readerId, toRead);
                if (chunk == null || chunk.length == 0) {
                    break;
                }
                int writeCount = (int) Math.min(chunk.length, remaining);
                output.write(chunk, 0, writeCount);
                remaining -= writeCount;
            }
            output.flush();
        } finally {
            storage.closeReading(readerId);
        }
    }

    private void sendRangeNotSatisfiable(OutputStream output, long fileSize) throws IOException {
        String headers = "HTTP/1.1 416 Range Not Satisfiable\r\n" +
                "Content-Range: bytes */" + fileSize + "\r\n" +
                "Content-Length: 0\r\n" +
                "Connection: close\r\n\r\n";
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        output.flush();
    }

    private static String httpDate(long millis) {
        java.text.SimpleDateFormat format = new java.text.SimpleDateFormat(
                "EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.US);
        format.setTimeZone(java.util.TimeZone.getTimeZone("GMT"));
        return format.format(new java.util.Date(Math.max(0, millis)));
    }

    private static void writeResponseHeaders(OutputStream output, String headers) throws IOException {
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        output.flush();
    }

    private void handleSubscribe(Map<String, String> headers, OutputStream output) throws IOException {
        String sid = headers.get("sid");
        if (sid != null) {
            Subscription existing = subscriptions.get(sid);
            if (existing == null) {
                sendError(output, 412, "Precondition Failed", "Unknown subscription.");
                return;
            }
            existing.expiresAt = System.currentTimeMillis() + parseTimeout(headers.get("timeout"));
            writeResponseHeaders(output, "HTTP/1.1 200 OK\r\nSID: " + sid + "\r\nTIMEOUT: Second-1800\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            return;
        }
        String callbackHeader = headers.get("callback");
        String callback = callbackHeader == null ? null : callbackHeader.replace("<", "").replace(">", "").trim();
        String nt = headers.get("nt");
        if (callback == null || callback.isEmpty() || !"upnp:event".equalsIgnoreCase(nt)) {
            sendError(output, 412, "Precondition Failed", "Callback and NT: upnp:event are required.");
            return;
        }
        try {
            URL callbackUrl = new URL(callback);
            if (!"http".equalsIgnoreCase(callbackUrl.getProtocol())
                    || callbackUrl.getUserInfo() != null
                    || callbackUrl.getPort() > 65535) throw new IOException("Invalid callback URL.");
            InetAddress address = InetAddress.getByName(callbackUrl.getHost());
            if (!isAllowedRemote(address)) throw new IOException("Callback must be on the local network.");
        } catch (Exception error) {
            sendError(output, 412, "Precondition Failed", "Invalid local event callback.");
            return;
        }
        sid = "uuid:" + UUID.randomUUID();
        Subscription subscription = new Subscription(callback, System.currentTimeMillis() + parseTimeout(headers.get("timeout")));
        subscriptions.put(sid, subscription);
        writeResponseHeaders(output, "HTTP/1.1 200 OK\r\nSID: " + sid + "\r\nTIMEOUT: Second-1800\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        final String createdSid = sid;
        eventExecutor.execute(() -> sendEvent(createdSid, subscription));
    }

    private static long parseTimeout(String value) {
        if (value == null || !value.toLowerCase(Locale.ROOT).startsWith("second-")) return 1_800_000;
        try { return Math.min(86_400_000, Math.max(60_000, Long.parseLong(value.substring(7)) * 1000)); }
        catch (NumberFormatException ignored) { return 1_800_000; }
    }

    private void servePlaylist(String host, boolean headOnly, OutputStream output) throws Exception {
        String authority = host == null || host.isEmpty() ? "127.0.0.1:" + activePort : host;
        StringBuilder playlist = new StringBuilder("#EXTM3U\n");
        appendPlaylistEntries("", authority, playlist, 0, new int[]{0});
        byte[] body = playlist.toString().getBytes(StandardCharsets.UTF_8);
        writeResponseHeaders(output, "HTTP/1.1 200 OK\r\nContent-Type: audio/x-mpegurl; charset=utf-8\r\nContent-Length: "
                + body.length + "\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n");
        if (!headOnly) output.write(body);
        output.flush();
    }

    private void appendPlaylistEntries(String path, String authority, StringBuilder playlist,
            int depth, int[] count) throws Exception {
        if (depth > 8 || count[0] >= 5000) return;
        for (Map<String, Object> item : storage.listDirectory(path)) {
            String name = String.valueOf(item.get("name"));
            if (name.startsWith(".")) continue;
            String child = path.isEmpty() ? name : path + "/" + name;
            if (Boolean.TRUE.equals(item.get("isDirectory"))) {
                appendPlaylistEntries(child, authority, playlist, depth + 1, count);
            } else if (isMediaFile(item, name)) {
                playlist.append("#EXTINF:-1,").append(name.replace("\r", " ").replace("\n", " ")).append('\n')
                        .append("http://").append(authority).append("/files/").append(encodePath(child)).append('\n');
                count[0]++;
            }
        }
    }

    private String buildDirectoryHtml(String storagePath, List<Map<String, Object>> entries) {
        String title = storagePath.isEmpty() ? "/" : "/" + storagePath;
        StringBuilder html = new StringBuilder();
        html.append("<!doctype html><html><head><meta charset='utf-8'>")
                .append("<meta name='viewport' content='width=device-width,initial-scale=1'>")
                .append("<title>HTTP Media Server - ").append(escapeHtml(title)).append("</title>")
                .append("<style>body{font-family:system-ui,sans-serif;max-width:760px;margin:24px auto;padding:0 16px;}")
                .append("a{color:#0f766e;text-decoration:none;}li{padding:8px 0;border-bottom:1px solid #eee;display:flex;justify-content:space-between;gap:12px;}</style>")
                .append("</head><body><h2>Index of ").append(escapeHtml(title)).append("</h2><ul>");
        if (!storagePath.isEmpty()) {
            int lastSlash = storagePath.lastIndexOf('/');
            String parent = lastSlash < 0 ? "/files/" : "/files/" + encodePath(storagePath.substring(0, lastSlash));
            html.append("<li><a href='").append(parent).append("'>.. (Parent)</a><span></span></li>");
        }
        for (Map<String, Object> entry : entries) {
            String name = String.valueOf(entry.get("name"));
            if (".receiver".equals(name)) {
                continue;
            }
            boolean isDir = Boolean.TRUE.equals(entry.get("isDirectory"));
            String childPath = storagePath.isEmpty() ? name : storagePath + "/" + name;
            String href = "/files/" + encodePath(childPath) + (isDir ? "/" : "");
            String meta = isDir ? "Folder" : humanBytes(asLong(entry.get("size")));
            html.append("<li><a href='").append(href).append("'>")
                    .append(escapeHtml(name)).append(isDir ? "/" : "")
                    .append("</a><span>").append(meta).append("</span></li>");
        }
        html.append("</ul></body></html>");
        return html.toString();
    }

    private byte[] readAllFromStorage(String path) throws Exception {
        int readerId = storage.startReading(path, 0);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            while (true) {
                byte[] chunk = storage.readChunk(readerId, 32 * 1024);
                if (chunk == null || chunk.length == 0) {
                    break;
                }
                out.write(chunk);
            }
        } finally {
            storage.closeReading(readerId);
        }
        return out.toByteArray();
    }

    private JSONObject readJsonBody(Map<String, String> headers, InputStream input) throws Exception {
        long len = parseContentLength(headers.get("content-length"));
        if (len < 0 || len > MAX_CONTROL_BODY_BYTES) {
            throw new IOException("Invalid or missing Content-Length.");
        }
        byte[] buf = new byte[(int) len];
        int offset = 0;
        while (offset < buf.length) {
            int count = input.read(buf, offset, buf.length - offset);
            if (count < 0) {
                throw new IOException("Unexpected end of request body.");
            }
            offset += count;
        }
        return new JSONObject(new String(buf, StandardCharsets.UTF_8));
    }

    private String extractFilesPath(String rawPath) throws IOException {
        if ("/".equals(rawPath) || "/files".equals(rawPath) || "/files/".equals(rawPath)) {
            return "";
        }
        if (rawPath.startsWith("/files/")) {
            String sub = rawPath.substring("/files/".length());
            return normalizeStoragePath(URLDecoder.decode(sub, "UTF-8"));
        }
        return null;
    }

    private String normalizeStoragePath(String path) throws IOException {
        if (path == null || path.indexOf('\\') >= 0 || path.indexOf('\0') >= 0) {
            throw new IOException("Invalid path.");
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
            parts.add(part);
        }
        return String.join("/", parts);
    }

    private boolean isAuthorized(String authHeader) {
        if (authHeader == null || !authHeader.regionMatches(true, 0, "Basic ", 0, 6)) {
            return false;
        }
        try {
            String encoded = authHeader.substring(6).trim();
            byte[] decoded = Base64.decode(encoded, Base64.DEFAULT);
            String pair = new String(decoded, StandardCharsets.UTF_8);
            int colon = pair.indexOf(':');
            if (colon < 0) {
                return false;
            }
            String reqUser = pair.substring(0, colon);
            String reqPass = pair.substring(colon + 1);
            return constantTimeEquals(reqUser, username) && constantTimeEquals(reqPass, password);
        } catch (IllegalArgumentException error) {
            return false;
        }
    }

    private boolean isPublicMediaRequest(String method, String rawPath) throws IOException {
        boolean mediaRead = ("GET".equals(method) || "HEAD".equals(method))
                && ("/".equals(rawPath)
                || "/files".equals(rawPath)
                || "/files/".equals(rawPath)
                || rawPath.startsWith("/files/")
                || "/playlist.m3u".equals(rawPath)
                || rawPath.startsWith("/upnp/"));
        if (mediaRead && rawPath.startsWith("/files/")) {
            String storagePath = extractFilesPath(rawPath);
            if (storagePath != null
                    && (".receiver".equals(storagePath) || storagePath.startsWith(".receiver/"))) {
                return false;
            }
        }
        return mediaRead || ("SUBSCRIBE".equals(method) || "UNSUBSCRIBE".equals(method))
                && "/upnp/event/contentdirectory".equals(rawPath) || "POST".equals(method)
                && ("/upnp/control/contentdirectory".equals(rawPath)
                || "/upnp/control/connectionmanager".equals(rawPath));
    }

    private boolean isAllowedRemote(InetAddress address) {
        if (!(address instanceof Inet4Address)) {
            return false;
        }
        if (allowLoopbackForTest && address.isLoopbackAddress()) {
            return true;
        }
        byte[] b = address.getAddress();
        int b0 = b[0] & 0xFF;
        int b1 = b[1] & 0xFF;
        return b0 == 10 || (b0 == 192 && b1 == 168) || (b0 == 172 && b1 >= 16 && b1 <= 31);
    }

    private void sendUnauthorized(OutputStream output) throws IOException {
        byte[] body = "{\"error\":\"Unauthorized\"}".getBytes(StandardCharsets.UTF_8);
        String headers = "HTTP/1.1 401 Unauthorized\r\n" +
                "WWW-Authenticate: Basic realm=\"HTTP Media Server\"\r\n" +
                "Content-Type: application/json; charset=utf-8\r\n" +
                "Content-Length: " + body.length + "\r\n" +
                "Connection: close\r\n\r\n";
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        output.write(body);
        output.flush();
    }

    private void sendJson(OutputStream output, int code, String reason, String json) throws IOException {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        String headers = "HTTP/1.1 " + code + " " + reason + "\r\n" +
                "Content-Type: application/json; charset=utf-8\r\n" +
                "Content-Length: " + body.length + "\r\n" +
                "Connection: close\r\n\r\n";
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        output.write(body);
        output.flush();
    }

    private void sendError(OutputStream output, int code, String reason, String message) throws IOException {
        String json = new JSONObject(Map.of("error", message)).toString();
        sendJson(output, code, reason, json);
    }

    private static void sendEmpty(OutputStream output, int code, String reason, String extraHeaders)
            throws IOException {
        String headers = "HTTP/1.1 " + code + " " + reason + "\r\n" + extraHeaders
                + "Content-Length: 0\r\nConnection: close\r\n\r\n";
        output.write(headers.getBytes(StandardCharsets.US_ASCII));
        output.flush();
    }

    private static String readLine(InputStream input) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(128);
        int b;
        while ((b = input.read()) != -1) {
            if (b == '\n') {
                break;
            }
            if (b != '\r') {
                out.write(b);
            }
            if (out.size() > MAX_HEADER_BYTES) {
                throw new IOException("HTTP line too long.");
            }
        }
        if (b == -1 && out.size() == 0) {
            return null;
        }
        return out.toString(StandardCharsets.UTF_8.name());
    }

    private static long parseContentLength(String value) {
        if (value == null || value.isEmpty()) {
            return -1;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException ignored) {
            return -1;
        }
    }

    private static long asLong(Object value) {
        return value instanceof Number ? ((Number) value).longValue() : 0L;
    }

    private static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        return MessageDigest.isEqual(
                a.getBytes(StandardCharsets.UTF_8),
                b.getBytes(StandardCharsets.UTF_8)
        );
    }

    private static String guessMimeType(String path) {
        String lower = path.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".mp4") || lower.endsWith(".m4v")) return "video/mp4";
        if (lower.endsWith(".mkv")) return "video/x-matroska";
        if (lower.endsWith(".webm")) return "video/webm";
        if (lower.endsWith(".mov")) return "video/quicktime";
        if (lower.endsWith(".avi")) return "video/x-msvideo";
        if (lower.endsWith(".ts")) return "video/mp2t";
        if (lower.endsWith(".mpeg") || lower.endsWith(".mpg")) return "video/mpeg";
        if (lower.endsWith(".3gp")) return "video/3gpp";
        if (lower.endsWith(".wmv")) return "video/x-ms-wmv";
        if (lower.endsWith(".flv")) return "video/x-flv";
        if (lower.endsWith(".mp3")) return "audio/mpeg";
        if (lower.endsWith(".m4a")) return "audio/mp4";
        if (lower.endsWith(".aac")) return "audio/aac";
        if (lower.endsWith(".flac")) return "audio/flac";
        if (lower.endsWith(".wav")) return "audio/wav";
        if (lower.endsWith(".ogg") || lower.endsWith(".opus")) return "audio/ogg";
        if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return "image/jpeg";
        if (lower.endsWith(".png")) return "image/png";
        if (lower.endsWith(".gif")) return "image/gif";
        if (lower.endsWith(".webp")) return "image/webp";
        if (lower.endsWith(".json")) return "application/json; charset=utf-8";
        if (lower.endsWith(".txt") || lower.endsWith(".log")) return "text/plain; charset=utf-8";
        if (lower.endsWith(".html") || lower.endsWith(".htm")) return "text/html; charset=utf-8";
        return "application/octet-stream";
    }

    private static String encodePath(String path) {
        String[] parts = path.split("/");
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) out.append('/');
            try {
                out.append(URLEncoder.encode(parts[i], "UTF-8").replace("+", "%20"));
            } catch (Exception ignored) {
                out.append(parts[i]);
            }
        }
        return out.toString();
    }

    private static String escapeHtml(String s) {
        return s.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;");
    }

    private static String humanBytes(long bytes) {
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return (bytes / 1024) + " KB";
        if (bytes < 1024L * 1024 * 1024) {
            return String.format(Locale.ROOT, "%.1f MB", bytes / 1048576d);
        }
        return String.format(Locale.ROOT, "%.2f GB", bytes / (1024d * 1024d * 1024d));
    }
}
