package raftkv;

/**
 * Debug tool: queries a single node's role, log size, commit index, and
 * (optionally) the value of one key directly from its local state
 * machine - regardless of whether that node is the leader. Used to prove
 * data has actually replicated onto a specific follower, not just that
 * the leader claims it has.
 *
 * Usage: java raftkv.Inspect <host> <port> [keyToRead]
 */
public class Inspect {
    public static void main(String[] args) throws Exception {
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        String key = args.length > 2 ? args[2] : null;

        RpcClient client = new RpcClient(1000);
        RaftMessage resp = client.send(host, port, RaftMessage.statusQuery(key));
        System.out.println(resp.result);
    }
}
