import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class BrokerServer {
    private final int port;
    final ExecutorService pool;

    private final ConcurrentMap<String, CopyOnWriteArraySet<ClientHandler>> topics = new ConcurrentHashMap<>();
    private final CopyOnWriteArraySet<ClientHandler> clients = new CopyOnWriteArraySet<>();

    private final Path dataDir = Paths.get("data");
    private final ConcurrentMap<String, Object> topicLocks = new ConcurrentHashMap<>();

    public BrokerServer(int port, int maxThreads) {
        this.port = port;
        this.pool = Executors.newFixedThreadPool(maxThreads);
    }

    public void start() throws IOException {
        ensureDir();
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("Broker pornit pe portul " + port);
            while (!pool.isShutdown()) {
                Socket socket = server.accept();
                socket.setTcpNoDelay(true);
                ClientHandler handler = new ClientHandler(socket);
                clients.add(handler);
                pool.submit(handler);
            }
        }
    }


    private void ensureDir() throws IOException {
        if (Files.notExists(dataDir)) {
            Files.createDirectories(dataDir);
        }
    }

    private Path topicFile(String topic) {
        String safe = topic.toLowerCase().replaceAll("[^a-z0-9_-]", "_");
        return dataDir.resolve(safe + ".json");
    }

    private Object lockFor(String topic) {
        return topicLocks.computeIfAbsent(topic, t -> new Object());
    }

    private void appendToJsonL(String topic, String message) {
        Path f = topicFile(topic);
        String b64 = Base64.getEncoder().encodeToString(message.getBytes(StandardCharsets.UTF_8));
        String line = String.format(
                "{\"ts\":\"%s\",\"topic\":\"%s\",\"message_b64\":\"%s\"}%n",
                Instant.now().toString(), topic, b64
        );
        synchronized (lockFor(topic)) {
            try (BufferedWriter bw = Files.newBufferedWriter(
                    f, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
                bw.write(line);
            } catch (IOException e) {
                System.err.println("Eroare scriere " + f + ": " + e.getMessage());
            }
        }
    }

    private List<String> loadAllMessages(String topic) {
        Path f = topicFile(topic);
        if (!Files.exists(f)) return Collections.emptyList();

        List<String> out = new ArrayList<>();
        synchronized (lockFor(topic)) {
            try (BufferedReader br = Files.newBufferedReader(f, StandardCharsets.UTF_8)) {
                String line;
                while ((line = br.readLine()) != null) {
                    // extrage valoarea message_b64
                    int i = line.indexOf("\"message_b64\":\"");
                    if (i < 0) continue;
                    int start = i + "\"message_b64\":\"".length();
                    int end = line.indexOf('"', start);
                    if (end < 0) continue;
                    String b64 = line.substring(start, end);
                    try {
                        byte[] raw = Base64.getDecoder().decode(b64);
                        out.add(new String(raw, StandardCharsets.UTF_8));
                    } catch (IllegalArgumentException ignored) {}
                }
            } catch (IOException e) {
                System.err.println("Eroare citire " + f + ": " + e.getMessage());
            }
        }
        return out;
    }


    private void subscribe(String topic, ClientHandler client) {
        topics.computeIfAbsent(topic, t -> new CopyOnWriteArraySet<>()).add(client);

        List<String> history = loadAllMessages(topic);
        for (String msg : history) {
            client.send("MSG " + topic + " " + msg);
        }

        client.send("OK SUBSCRIBED " + topic + " (history " + history.size() + ")");
    }

    private void unsubscribe(String topic, ClientHandler client) {
        CopyOnWriteArraySet<ClientHandler> set = topics.get(topic);
        if (set != null) {
            set.remove(client);
            if (set.isEmpty()) topics.remove(topic);
        }
        client.send("OK UNSUBSCRIBED " + topic);
    }

    private void publish(String topic, String message, ClientHandler from) {
        appendToJsonL(topic, message);

        CopyOnWriteArraySet<ClientHandler> set = topics.get(topic);
        int delivered = 0;
        if (set != null && !set.isEmpty()) {
            String payload = "MSG " + topic + " " + message;
            for (ClientHandler c : set) {
                if (c.isOpen()) { c.send(payload); delivered++; }
            }
        }
        from.send("OK PUBLISHED " + topic + " (" + delivered + " subs)");
    }

    private void removeClient(ClientHandler client) {
        for (Map.Entry<String, CopyOnWriteArraySet<ClientHandler>> e : topics.entrySet()) {
            e.getValue().remove(client);
            if (e.getValue().isEmpty()) topics.remove(e.getKey());
        }
        clients.remove(client);
    }


    final class ClientHandler implements Runnable {
        private final Socket socket;
        private final AtomicBoolean open = new AtomicBoolean(true);
        private PrintWriter out;

        ClientHandler(Socket socket) { this.socket = socket; }

        boolean isOpen() { return open.get(); }

        void send(String line) {
            try {
                if (out != null) out.println(line);
            } catch (Exception ignored) {}
        }

        @Override
        public void run() {
            String remote = socket.getRemoteSocketAddress().toString();
            System.out.println("Connected: " + remote);
            try (socket;
                 BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                 PrintWriter pw = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8), true)) {

                this.out = pw;
                pw.println("OK WELCOME");

                String line;
                while ((line = in.readLine()) != null) {
                    if (line.isBlank()) continue;
                    String[] parts = line.split(" ", 3); // CMD, topic, mesaj
                    String cmd = parts[0].toUpperCase(Locale.ROOT);

                    switch (cmd) {
                        case "SUBSCRIBE" -> {
                            if (parts.length < 2) { pw.println("ERR USAGE SUBSCRIBE <topic>"); break; }
                            subscribe(parts[1], this);
                        }
                        case "UNSUBSCRIBE" -> {
                            if (parts.length < 2) { pw.println("ERR USAGE UNSUBSCRIBE <topic>"); break; }
                            unsubscribe(parts[1], this);
                        }
                        case "PUBLISH" -> {
                            if (parts.length < 3) { pw.println("ERR USAGE PUBLISH <topic> <message>"); break; }
                            publish(parts[1], parts[2], this);
                        }
                        case "PING" -> pw.println("PONG");
                        case "QUIT" -> { pw.println("OK BYE"); return; }
                        default -> pw.println("ERR UNKNOWN_CMD " + cmd);
                    }
                }
            } catch (IOException ignored) {
            } finally {
                open.set(false);
                removeClient(this);
                System.out.println("Disconnected: " + remote);
            }
        }
    }


    public static void main(String[] args) throws Exception {
        int port = 9181;
        int threads = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
        BrokerServer server = new BrokerServer(port, threads);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutdown broker…");
            server.pool.shutdownNow();
        }));

        server.start();
    }
}
