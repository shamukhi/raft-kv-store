package raftkv;

import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;

/**
 * Sends a single RaftMessage to a peer and waits for a response, with a
 * hard connect+read timeout.
 *
 * The timeout is not a minor detail: it is what stops a leader's
 * heartbeat/replication loop from hanging forever when a follower dies.
 * Without it, one dead node would stall the entire cluster's progress —
 * exactly the failure mode a "fault-tolerant" system is supposed to
 * survive.
 */
public class RpcClient {

    private final int timeoutMillis;

    public RpcClient(int timeoutMillis) {
        this.timeoutMillis = timeoutMillis;
    }

    public RaftMessage send(String host, int port, RaftMessage request) throws Exception {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), timeoutMillis);
            socket.setSoTimeout(timeoutMillis);

            ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
            out.writeObject(request);
            out.flush();

            ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
            return (RaftMessage) in.readObject();
        }
    }
}
