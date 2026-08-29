package raftkv;

import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;

/**
 * Interactive client. Connects to any known node; if that node isn't
 * the leader, it replies NOT_LEADER with a hint at who the leader is
 * (when it knows), and the client retries against that node. If no
 * hint is available (e.g. mid-election), the client round-robins
 * through the known node list until one succeeds.
 *
 * Usage:
 *   java raftkv.Client node1:localhost:9001 node2:localhost:9002 ...
 *
 * Commands (typed at the prompt):
 *   SET <key> <value>
 *   GET <key>
 *   DELETE <key>
 *   QUIT
 */
public class Client {

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("Usage: java raftkv.Client <nodeId:host:port> [more nodes...]");
            System.exit(1);
        }

        List<PeerInfo> nodes = new ArrayList<>();
        for (String arg : args) {
            String[] parts = arg.split(":");
            if (parts.length != 3) {
                System.err.println("Invalid node address '" + arg + "', expected format nodeId:host:port");
                System.exit(1);
            }
            nodes.add(new PeerInfo(parts[0], parts[1], Integer.parseInt(parts[2])));
        }

        RpcClient rpcClient = new RpcClient(1000);
        int knownLeaderIdx = -1;

        Scanner scanner = new Scanner(System.in);
        System.out.println("Connected to cluster of " + nodes.size() + " known nodes. Type SET/GET/DELETE/QUIT.");
        System.out.print("> ");

        while (scanner.hasNextLine()) {
            String line = scanner.nextLine().trim();
            if (line.isEmpty()) { System.out.print("> "); continue; }
            if (line.equalsIgnoreCase("QUIT")) break;

            RaftMessage req = RaftMessage.clientCommand(line);
            boolean handled = false;

            // Try the known leader first, then fall back to scanning all nodes.
            List<Integer> tryOrder = new ArrayList<>();
            if (knownLeaderIdx >= 0) tryOrder.add(knownLeaderIdx);
            for (int i = 0; i < nodes.size(); i++) if (i != knownLeaderIdx) tryOrder.add(i);

            for (int idx : tryOrder) {
                PeerInfo node = nodes.get(idx);
                try {
                    RaftMessage resp = rpcClient.send(node.host(), node.port(), req);
                    if (resp.ok) {
                        System.out.println("OK <- " + node.id() + " : " + resp.result);
                        knownLeaderIdx = idx;
                        handled = true;
                        break;
                    } else if ("NOT_LEADER".equals(resp.result) && resp.redirectLeaderId != null) {
                        int redirectIdx = indexOf(nodes, resp.redirectLeaderId);
                        if (redirectIdx >= 0) {
                            knownLeaderIdx = redirectIdx;
                        }
                        // loop continues to try the redirected node (or others)
                    }
                } catch (Exception e) {
                    // this node unreachable, try the next one
                }
            }

            if (!handled) {
                System.out.println("FAILED: could not reach a leader among known nodes right now. Try again.");
                knownLeaderIdx = -1;
            }
            System.out.print("> ");
        }
    }

    private static int indexOf(List<PeerInfo> nodes, String id) {
        for (int i = 0; i < nodes.size(); i++) if (nodes.get(i).id().equals(id)) return i;
        return -1;
    }
}
