import java.io.*;
import java.net.*;
import java.util.Locale;

public class BrokerClient {
    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 9181;

        try (Socket socket = new Socket(host, port)) {
            socket.setTcpNoDelay(true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), "UTF-8"));
            PrintWriter out = new PrintWriter(new OutputStreamWriter(socket.getOutputStream(), "UTF-8"), true);

            Thread reader = new Thread(() -> {
                try {
                    String line;
                    while ((line = in.readLine()) != null) {
                        System.out.println("[SERVER] " + line);
                    }
                } catch (IOException ignored) {}
                System.out.println("Server connection closed.");
            });
            reader.setDaemon(true);
            reader.start();

            System.out.println("Connected to " + host + ":" + port);
            System.out.println("commands: SUBSCRIBE <topic> | UNSUBSCRIBE <topic> | PUBLISH <topic> <message> | PING | QUIT");

            BufferedReader console = new BufferedReader(new InputStreamReader(System.in));
            String cmd;
            while ((cmd = console.readLine()) != null) {
                cmd = cmd.trim();
                if (cmd.isEmpty()) continue;

                out.println(cmd);

                String upper = cmd.split(" ", 2)[0].toUpperCase(Locale.ROOT);
                if ("QUIT".equals(upper)) break;
            }
        }
    }
}
