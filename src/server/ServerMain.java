package server;

import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.util.ArrayList;
import java.util.List;

public class ServerMain {

    static final int    BASE_PORT   = 1099;
    static final int    TOTAL_NODES = 3;
    static final int    MIN_NODE_ID = 1;
    static final String BIND_NAME   = "raft-node";

    public static void main(String[] args) throws Exception {

        if (args.length < 1) {
            System.err.println("Usage: java server.ServerMain <nodeId>  (nodeId: 1, 2, or 3)");
            System.exit(1);
        }

        int nodeId = Integer.parseInt(args[0]);
        if (nodeId < MIN_NODE_ID || nodeId > TOTAL_NODES) {
            System.err.println("nodeId must be between " + MIN_NODE_ID + " and " + TOTAL_NODES);
            System.exit(1);
        }

        int port = portFor(nodeId);

        // Each node creates its OWN registry on its OWN port
        Registry ownRegistry = LocateRegistry.createRegistry(port);
        System.out.println("[Node " + nodeId + "] Registry started on port " + port);

        // Peer list: IDs of every node that is NOT us
        List<Integer> peerIds = new ArrayList<>();
        for (int i = MIN_NODE_ID; i <= TOTAL_NODES; i++) {
            if (i != nodeId) peerIds.add(i);
        }

        // Create and register this node under the fixed name "raft-node"
        RaftNode node = new RaftNode(nodeId, peerIds);
        ownRegistry.rebind(BIND_NAME, node);

        System.out.println("[Node " + nodeId + "] Registered as '" + BIND_NAME
                + "' | peers: " + peerIds);

        Thread.currentThread().join(); // block forever
    }

        // Maps node ID → RMI port
    public static int portFor(int nodeId) {
        return BASE_PORT + (nodeId - MIN_NODE_ID);
    }
}