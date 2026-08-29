package raftkv;

import java.util.ArrayList;
import java.util.List;

/**
 * Starts a single Raft node as its own process.
 *
 * Usage:
 *   java raftkv.Main <nodeId> <port> <peerId>:<peerHost>:<peerPort> [more peers...]
 *
 * Example (5-node cluster, run once per node on ports 9001-9005):
 *   java raftkv.Main node1 9001 node2:localhost:9002 node3:localhost:9003 node4:localhost:9004 node5:localhost:9005
 */
public class Main {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: java raftkv.Main <nodeId> <port> [peerId:host:port ...]");
            System.exit(1);
        }

        String nodeId = args[0];
        int port = Integer.parseInt(args[1]);

        List<PeerInfo> peers = new ArrayList<>();
        for (int i = 2; i < args.length; i++) {
            String[] parts = args[i].split(":");
            peers.add(new PeerInfo(parts[0], parts[1], Integer.parseInt(parts[2])));
        }

        RaftNode node = new RaftNode(nodeId, port, peers);
        RpcServer server = new RpcServer(port, node);

        Thread serverThread = new Thread(server);
        serverThread.setDaemon(true);
        serverThread.start();

        node.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            node.shutdown();
            server.shutdown();
        }));

        // Keep the process alive.
        Thread.currentThread().join();
    }
}
