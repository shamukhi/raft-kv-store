package raftkv;

import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Accepts incoming connections and hands each one to RaftNode.handle(),
 * which contains all the actual consensus logic. This class only owns
 * the socket plumbing.
 */
public class RpcServer implements Runnable {

    private final int port;
    private final RaftNode node;
    private final ExecutorService pool = Executors.newCachedThreadPool();
    private volatile boolean running = true;
    private ServerSocket serverSocket;

    public RpcServer(int port, RaftNode node) {
        this.port = port;
        this.node = node;
    }

    @Override
    public void run() {
        try {
            serverSocket = new ServerSocket(port);
            while (running) {
                Socket client = serverSocket.accept();
                pool.submit(() -> handleConnection(client));
            }
        } catch (Exception e) {
            if (running) {
                System.err.println("[" + node.getNodeId() + "] RPC server error: " + e.getMessage());
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (socket) {
            ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
            RaftMessage request = (RaftMessage) in.readObject();
            RaftMessage response = node.handle(request);

            ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
            out.writeObject(response);
            out.flush();
        } catch (Exception e) {
            // A dropped connection here is expected during the failover
            // demo (killing a node mid-request) - log at debug level only.
        }
    }

    public void shutdown() {
        running = false;
        try {
            if (serverSocket != null) serverSocket.close();
        } catch (Exception ignored) {}
        pool.shutdownNow();
    }
}
