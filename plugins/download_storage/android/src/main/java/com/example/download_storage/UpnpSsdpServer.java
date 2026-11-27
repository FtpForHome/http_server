package com.example.download_storage;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** SSDP advertisements and M-SEARCH replies for the HTTP media server. */
final class UpnpSsdpServer {
    static final String MEDIA_SERVER = "urn:schemas-upnp-org:device:MediaServer:1";
    static final String CONTENT_DIRECTORY = "urn:schemas-upnp-org:service:ContentDirectory:1";
    static final String CONNECTION_MANAGER = "urn:schemas-upnp-org:service:ConnectionManager:1";
    private static final InetAddress GROUP;

    static {
        try {
            GROUP = InetAddress.getByName("239.255.255.250");
        } catch (IOException error) {
            throw new ExceptionInInitializerError(error);
        }
    }

    private final String uuid;
    private final int httpPort;
    private final AtomicBoolean stopped = new AtomicBoolean(true);
    private volatile MulticastSocket socket;
    private volatile NetworkInterface networkInterface;
    private volatile Inet4Address localAddress;

    UpnpSsdpServer(int httpPort, String uuid) {
        this.httpPort = httpPort;
        this.uuid = uuid == null || uuid.isEmpty() ? "uuid:" + UUID.randomUUID()
                : (uuid.startsWith("uuid:") ? uuid : "uuid:" + uuid);
    }

    String getUuid() {
        return uuid;
    }

    String getLocation() {
        Inet4Address address = localAddress;
        return "http://" + (address == null ? "127.0.0.1" : address.getHostAddress())
                + ":" + httpPort + "/upnp/device.xml";
    }

    void start() throws IOException {
        if (!stopped.compareAndSet(true, false)) return;
        try {
            selectInterface();
            MulticastSocket listener = new MulticastSocket(null);
            listener.setReuseAddress(true);
            listener.bind(new InetSocketAddress(1900));
            listener.setNetworkInterface(networkInterface);
            listener.setTimeToLive(2);
            listener.setSoTimeout(900_000);
            listener.joinGroup(new InetSocketAddress(GROUP, 1900), networkInterface);
            socket = listener;
            Thread thread = new Thread(this::listen, "HttpMediaSSDP");
            thread.setDaemon(true);
            thread.start();
            sendAdvertisements("ssdp:alive");
        } catch (IOException | RuntimeException error) {
            stop();
            if (error instanceof IOException) throw (IOException) error;
            throw new IOException("Could not start UPnP discovery.", error);
        }
    }

    void stop() {
        if (!stopped.compareAndSet(false, true)) return;
        try {
            sendAdvertisements("ssdp:byebye");
        } catch (IOException ignored) {
        }
        MulticastSocket current = socket;
        socket = null;
        if (current != null) current.close();
    }

    private void selectInterface() throws IOException {
        List<NetworkInterface> interfaces = Collections.list(NetworkInterface.getNetworkInterfaces());
        for (NetworkInterface candidate : interfaces) {
            if (!candidate.isUp() || !candidate.supportsMulticast()) continue;
            for (InetAddress address : Collections.list(candidate.getInetAddresses())) {
                if (address instanceof Inet4Address && isPrivate((Inet4Address) address)) {
                    networkInterface = candidate;
                    localAddress = (Inet4Address) address;
                    return;
                }
            }
        }
        throw new SocketException("No private multicast-capable IPv4 interface is available.");
    }

    private void listen() {
        byte[] buffer = new byte[2048];
        while (!stopped.get()) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                String message = new String(packet.getData(), packet.getOffset(), packet.getLength(),
                        StandardCharsets.US_ASCII);
                if (message.toUpperCase(Locale.ROOT).startsWith("M-SEARCH ")) {
                    String target = header(message, "ST");
                    if (target != null) replyToSearch(target, packet);
                }
            } catch (SocketException closed) {
                return;
            } catch (SocketTimeoutException refresh) {
                try {
                    sendAdvertisements("ssdp:alive");
                } catch (IOException ignored) {
                    if (stopped.get()) return;
                }
            } catch (IOException ignored) {
                if (stopped.get()) return;
            }
        }
    }

    private void replyToSearch(String target, DatagramPacket request) throws IOException {
        String normalized = target.trim();
        List<String> matches = new ArrayList<>();
        if ("ssdp:all".equalsIgnoreCase(normalized)) {
            matches.add("upnp:rootdevice");
            matches.add(uuid);
            matches.add(MEDIA_SERVER);
            matches.add(CONTENT_DIRECTORY);
            matches.add(CONNECTION_MANAGER);
        } else if ("upnp:rootdevice".equalsIgnoreCase(normalized)) {
            matches.add("upnp:rootdevice");
        } else if (uuid.equalsIgnoreCase(normalized)) {
            matches.add(uuid);
        } else if (MEDIA_SERVER.equalsIgnoreCase(normalized)) {
            matches.add(MEDIA_SERVER);
        } else if (CONTENT_DIRECTORY.equalsIgnoreCase(normalized)) {
            matches.add(CONTENT_DIRECTORY);
        } else if (CONNECTION_MANAGER.equalsIgnoreCase(normalized)) {
            matches.add(CONNECTION_MANAGER);
        }
        for (String match : matches) {
            String usn = uuid + (match.equals(uuid) ? "" : "::" + match);
            String response = "HTTP/1.1 200 OK\r\n"
                    + "CACHE-CONTROL: max-age=1800\r\n"
                    + "EXT:\r\n"
                    + "LOCATION: " + getLocation() + "\r\n"
                    + "SERVER: Android/1.0 UPnP/1.1 HTTPMediaServer/1.0\r\n"
                    + "ST: " + match + "\r\n"
                    + "USN: " + usn + "\r\n\r\n";
            send(response, request.getAddress(), request.getPort());
        }
    }

    private void sendAdvertisements(String nts) throws IOException {
        MulticastSocket sender = socket;
        if (sender == null || localAddress == null) return;
        String[] types = {"upnp:rootdevice", uuid, MEDIA_SERVER, CONTENT_DIRECTORY, CONNECTION_MANAGER};
        for (String type : types) {
            String usn = uuid + (type.equals(uuid) ? "" : "::" + type);
            String message = "NOTIFY * HTTP/1.1\r\n"
                    + "HOST: 239.255.255.250:1900\r\n"
                    + "CACHE-CONTROL: max-age=1800\r\n"
                    + "LOCATION: " + getLocation() + "\r\n"
                    + "NT: " + type + "\r\n"
                    + "NTS: " + nts + "\r\n"
                    + "SERVER: Android/1.0 UPnP/1.1 HTTPMediaServer/1.0\r\n"
                    + "USN: " + usn + "\r\n\r\n";
            send(message, GROUP, 1900);
        }
    }

    private void send(String text, InetAddress address, int port) throws IOException {
        MulticastSocket current = socket;
        if (current == null || current.isClosed()) return;
        byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
        current.send(new DatagramPacket(bytes, bytes.length, address, port));
    }

    private static String header(String message, String key) {
        for (String line : message.split("\\r?\\n")) {
            int colon = line.indexOf(':');
            if (colon > 0 && key.equalsIgnoreCase(line.substring(0, colon).trim())) {
                return line.substring(colon + 1).trim();
            }
        }
        return null;
    }

    private static boolean isPrivate(Inet4Address address) {
        byte[] bytes = address.getAddress();
        int first = bytes[0] & 0xff;
        int second = bytes[1] & 0xff;
        return first == 10 || first == 192 && second == 168
                || first == 172 && second >= 16 && second <= 31;
    }
}
