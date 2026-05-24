package client;

import common.RaftNodeInterface;

import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;

public class KVClient {

    private static final int    BASE_PORT    = 1099;
    private static final int    MIN_NODE_ID  = 1;
    private static final int    TOTAL_NODES  = 3;
    private static final String BIND_NAME    = "raft-node";
    private static final int    MAX_RETRIES  = 6;
    private static final long   RETRY_DELAY  = 500;

    // Leader discovery — iterates each node's own port
    private RaftNodeInterface findLeader() throws InterruptedException {
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {

            // Pass 1: direct isLeader() check
            for (int id = MIN_NODE_ID; id <= TOTAL_NODES; id++) {
                try {
                    RaftNodeInterface node = getNode(id);
                    if (node != null && node.isLeader()) return node;
                } catch (Exception ignored) {}
            }

            // Pass 2: follow getLeaderId() hint from any live node
            for (int id = MIN_NODE_ID; id <= TOTAL_NODES; id++) {
                try {
                    RaftNodeInterface node = getNode(id);
                    if (node == null) continue;
                    int leaderId = node.getLeaderId();
                    if (leaderId != -1) {
                        RaftNodeInterface leader = getNode(leaderId);
                        if (leader != null && leader.isLeader()) return leader;
                    }
                } catch (Exception ignored) {}
            }

            System.out.println("  [Client] No leader yet (attempt " + attempt
                    + "/" + MAX_RETRIES + ") — retrying in " + RETRY_DELAY + " ms...");
            Thread.sleep(RETRY_DELAY);
        }
        return null;
    }

    private RaftNodeInterface getNode(int nodeId) {
        try {
            int port = BASE_PORT + (nodeId - MIN_NODE_ID);
            Registry r = LocateRegistry.getRegistry("localhost", port);
            return (RaftNodeInterface) r.lookup(BIND_NAME);
        } catch (Exception e) {
            System.out.println("  [Client] Node " + nodeId + " unreachable");
            return null;
        }
    }

    // Public API
    public void put(String key, String value) throws Exception {
        RaftNodeInterface leader = findLeader();
        if (leader == null) { System.out.println("[Client] ERROR: no leader available."); return; }
        System.out.println("[Client] PUT → " + leader.put(key, value));
    }

    public void get(String key) throws Exception {
        RaftNodeInterface leader = findLeader();
        if (leader == null) { System.out.println("[Client] ERROR: no leader available."); return; }
        System.out.println("[Client] GET '" + key + "' → " + leader.get(key));
    }

    public void log() {
        System.out.println("========== CLUSTER LOG ==========");
        for (int id = MIN_NODE_ID; id <= TOTAL_NODES; id++) {
            try {
                RaftNodeInterface node = getNode(id);
                if (node != null) System.out.print(node.fetchLog());
                else              System.out.println("[Node " + id + "] offline.");
            } catch (Exception e) {
                System.out.println("[Node " + id + "] offline.");
            }
        }
        System.out.println("=================================");
    }
}