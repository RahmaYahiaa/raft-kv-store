package server;

import common.*;

import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class RaftNode extends UnicastRemoteObject implements RaftNodeInterface {

    //  Persistent state
    private int                  currentTerm = 0;
    private Integer              votedFor    = null;
    private final List<LogEntry> log         = new ArrayList<>();

    //  Volatile state — all nodes
    private volatile NodeState state         = NodeState.FOLLOWER;
    private volatile int       commitIndex   = -1;
    private volatile int       lastApplied   = -1;
    private volatile int       knownLeaderId = -1;

    //  Leader-only state
    private final Map<Integer, Integer> nextIndex  = new ConcurrentHashMap<>();
    private final Map<Integer, Integer> matchIndex = new ConcurrentHashMap<>();

    //  State machine
    private final Map<String, String> store = new ConcurrentHashMap<>();

    //  Config
    private final int           nodeId;
    private final List<Integer> peerIds;

    //  Election timer
    private volatile long lastHeartbeat = System.currentTimeMillis();

    public RaftNode(int nodeId, List<Integer> peerIds) throws RemoteException {
        super();
        this.nodeId  = nodeId;
        this.peerIds = Collections.unmodifiableList(new ArrayList<>(peerIds));
        startElectionThread();
        System.out.println("[Node " + nodeId + "] Started as FOLLOWER");
    }

    // RMI — requestVote
    @Override
    public synchronized RequestVoteResponse requestVote(RequestVoteRequest req)
            throws RemoteException {
        if (req.term < currentTerm)
            return new RequestVoteResponse(currentTerm, false);
        if (req.term > currentTerm)
            stepDown(req.term);

        int myLastIdx  = log.size() - 1;
        int myLastTerm = myLastIdx >= 0 ? log.get(myLastIdx).getTerm() : 0;
        boolean logOk  = (req.lastLogTerm > myLastTerm) ||
                (req.lastLogTerm == myLastTerm && req.lastLogIndex >= myLastIdx);

        if ((votedFor == null || votedFor == req.candidateId) && logOk) {
            votedFor      = req.candidateId;
            lastHeartbeat = System.currentTimeMillis();
            System.out.println("[Node " + nodeId + "] Voted for Node "
                    + req.candidateId + " in term " + currentTerm);
            return new RequestVoteResponse(currentTerm, true);
        }
        return new RequestVoteResponse(currentTerm, false);
    }

    // RMI — appendEntries
    @Override
    public synchronized AppendEntriesResponse appendEntries(AppendEntriesRequest req)
            throws RemoteException {
        if (req.term < currentTerm)
            return new AppendEntriesResponse(currentTerm, false);

        lastHeartbeat = System.currentTimeMillis();
        knownLeaderId = req.leaderId;

        if (req.term > currentTerm) stepDown(req.term);
        state = NodeState.FOLLOWER;

        // Consistency check
        if (req.prevLogIndex >= 0) {
            if (log.size() <= req.prevLogIndex)
                return new AppendEntriesResponse(currentTerm, false);
            if (log.get(req.prevLogIndex).getTerm() != req.prevLogTerm) {
                log.subList(req.prevLogIndex, log.size()).clear();
                return new AppendEntriesResponse(currentTerm, false);
            }
        }

        // Append (idempotent)
        if (req.entries != null && !req.entries.isEmpty()) {
            int insertAt = req.prevLogIndex + 1;
            for (LogEntry entry : req.entries) {
                if (insertAt < log.size()) {
                    if (log.get(insertAt).getTerm() != entry.getTerm()) {
                        log.subList(insertAt, log.size()).clear();
                        log.add(entry);
                    }
                } else {
                    log.add(entry);
                }
                insertAt++;
            }
            System.out.println("[Node " + nodeId + "] Appended "
                    + req.entries.size() + " entries. Log size=" + log.size());
        }

        if (req.leaderCommit > commitIndex) {
            commitIndex = Math.min(req.leaderCommit, log.size() - 1);
            applyCommitted();
        }
        return new AppendEntriesResponse(currentTerm, true);
    }

    // RMI — PUT
    @Override
    public String put(String key, String value) throws RemoteException {
        final int entryIndex, termSnapshot, prevIdx, prevTerm;
        final LogEntry entry;

        synchronized (this) {
            if (state != NodeState.LEADER)
                return "NOT LEADER: redirect to " + knownLeaderId;
            entry        = new LogEntry(currentTerm, "PUT", key, value);
            log.add(entry);
            entryIndex   = log.size() - 1;
            prevIdx      = entryIndex - 1;
            prevTerm     = prevIdx >= 0 ? log.get(prevIdx).getTerm() : 0;
            termSnapshot = currentTerm;
        }

        System.out.println("\n[Leader " + nodeId + "] Replicating PUT "
                + key + "=" + value + " at index " + entryIndex);

        int acks = 1;
        for (int peerId : peerIds) {
            if (replicateToPeer(peerId, entryIndex, termSnapshot)) {
                acks++;
                System.out.println("  > Node " + peerId + " ACK. Total: " + acks);
            } else {
                System.out.println("  > Node " + peerId + " NACK/offline.");
            }
        }

        synchronized (this) {
            if (state != NodeState.LEADER || currentTerm != termSnapshot) {
                if (entryIndex < log.size()) log.remove(entryIndex);
                return "NOT LEADER: term changed during replication";
            }
            int majority = ((peerIds.size() + 1) / 2) + 1;
            if (acks >= majority) {
                commitIndex = entryIndex;
                applyCommitted();
                System.out.println("[Leader " + nodeId + "] COMMITTED index=" + entryIndex
                        + " (acks=" + acks + "/" + (peerIds.size() + 1) + ")");
                return "PUT SUCCESS";
            }
            if (entryIndex < log.size()) log.remove(entryIndex);
        }
        return "PUT FAILED — could not reach majority (acks=" + acks + ")";
    }

    // RMI — GET
    @Override
    public synchronized String get(String key) throws RemoteException {
        if (state != NodeState.LEADER)
            return "NOT LEADER: redirect to " + knownLeaderId;
        return store.getOrDefault(key, "NULL");
    }

    @Override public boolean isLeader()   throws RemoteException { return state == NodeState.LEADER; }
    @Override public int    getLeaderId() throws RemoteException { return knownLeaderId; }

    // RMI — fetchLog
    @Override
    public String fetchLog() throws RemoteException {
        synchronized (this) {
            StringBuilder sb = new StringBuilder();
            sb.append("=== Node ").append(nodeId)
                    .append(" | ").append(state)
                    .append(" | term=").append(currentTerm)
                    .append(" | commit=").append(commitIndex)
                    .append(" | applied=").append(lastApplied).append(" ===\n");
            if (log.isEmpty()) {
                sb.append("  (log empty)\n");
            } else {
                for (int i = 0; i < log.size(); i++) {
                    LogEntry e = log.get(i);
                    sb.append("  [").append(i).append("] term=").append(e.getTerm())
                            .append(" ").append(e.getOperation())
                            .append(" ").append(e.getKey()).append("=").append(e.getValue())
                            .append(i <= commitIndex ? " [COMMITTED]" : " [PENDING]").append("\n");
                }
            }
            sb.append("  store=").append(store).append("\n");
            return sb.toString();
        }
    }

    // replicateToPeer — catch-up loop, called WITHOUT holding the lock
    private boolean replicateToPeer(int peerId, int targetIndex, int termSnapshot) {
        RaftNodeInterface peer = getPeer(peerId);
        if (peer == null) return false;

        for (int attempt = 0; attempt < 20; attempt++) {
            final int ni, prevIdx, prevTerm;
            final List<LogEntry> entries;
            synchronized (this) {
                if (state != NodeState.LEADER || currentTerm != termSnapshot) return false;
                ni       = Math.max(0, Math.min(nextIndex.getOrDefault(peerId, log.size()), log.size()));
                prevIdx  = ni - 1;
                prevTerm = (prevIdx >= 0 && prevIdx < log.size()) ? log.get(prevIdx).getTerm() : 0;
                entries  = (ni <= targetIndex && targetIndex < log.size())
                        ? new ArrayList<>(log.subList(ni, targetIndex + 1))
                        : new ArrayList<>();
            }

            try {
                AppendEntriesResponse resp = peer.appendEntries(
                        new AppendEntriesRequest(termSnapshot, nodeId,
                                prevIdx, prevTerm, entries, commitIndex));

                synchronized (this) {
                    if (resp.success) {
                        nextIndex.put(peerId, targetIndex + 1);
                        matchIndex.put(peerId, targetIndex);
                        return true;
                    }
                    if (resp.term > currentTerm) { stepDown(resp.term); return false; }
                    int cur = nextIndex.getOrDefault(peerId, log.size());
                    if (cur > 0) nextIndex.put(peerId, cur - 1);
                }
            } catch (Exception e) {
                return false;
            }
        }
        return false;
    }

    // applyCommitted — caller must hold synchronized(this)
    private void applyCommitted() {
        for (int i = lastApplied + 1; i <= commitIndex; i++) {
            LogEntry e = log.get(i);
            if ("PUT".equals(e.getOperation())) {
                store.put(e.getKey(), e.getValue());
                System.out.println("[Node " + nodeId + "] Applied [" + i + "]: "
                        + e.getKey() + "=" + e.getValue());
            }
            lastApplied = i;
        }
    }

    // stepDown — caller must hold synchronized(this)
    private void stepDown(int newTerm) {
        currentTerm = newTerm;
        state       = NodeState.FOLLOWER;
        votedFor    = null;
        System.out.println("[Node " + nodeId + "] Stepped down → FOLLOWER (term " + newTerm + ")");
    }

    // getPeer — connects to peer's own registry port
    private RaftNodeInterface getPeer(int peerId) {
        try {
            Registry reg = LocateRegistry.getRegistry("localhost", ServerMain.portFor(peerId));
            return (RaftNodeInterface) reg.lookup(ServerMain.BIND_NAME);
        } catch (Exception e) {
            return null;
        }
    }

    // Election thread — lock held ONLY for state check, released before RMI
    private void startElectionThread() {
        Thread t = new Thread(() -> {
            Random rng     = new Random();
            int    timeout = nextTimeout(rng);
            while (true) {
                try {
                    Thread.sleep(20);
                    boolean shouldElect = false;
                    synchronized (this) {
                        if (state != NodeState.LEADER &&
                                System.currentTimeMillis() - lastHeartbeat > timeout) {
                            timeout       = nextTimeout(rng);
                            lastHeartbeat = System.currentTimeMillis();
                            shouldElect   = true;
                        }
                    }
                    if (shouldElect) startElection();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt(); return;
                } catch (Exception e) {
                    System.err.println("[Node " + nodeId + "] Election thread: " + e.getMessage());
                }
            }
        }, "election-" + nodeId);
        t.setDaemon(true);
        t.start();
    }

    private static int nextTimeout(Random rng) { return 300 + rng.nextInt(300); }

    // startElection — entirely outside the lock
    private void startElection() {
        final int term, lastIdx, lastTrm;
        synchronized (this) {
            if (state == NodeState.LEADER) return;
            state       = NodeState.CANDIDATE;
            currentTerm++;
            votedFor    = nodeId;
            term        = currentTerm;
            lastIdx     = log.size() - 1;
            lastTrm     = lastIdx >= 0 ? log.get(lastIdx).getTerm() : 0;
        }

        System.out.println("\n[Node " + nodeId + "] Starting ELECTION — term " + term);
        int votes = 1;

        for (int peerId : peerIds) {
            try {
                RaftNodeInterface peer = getPeer(peerId);
                if (peer == null) { System.out.println("  > Node " + peerId + " unreachable"); continue; }
                RequestVoteResponse resp = peer.requestVote(
                        new RequestVoteRequest(term, nodeId, lastIdx, lastTrm));
                if (resp.voteGranted) {
                    votes++;
                    System.out.println("  > Node " + peerId + " voted YES. Total: " + votes);
                } else {
                    synchronized (this) {
                        if (resp.term > currentTerm) { stepDown(resp.term); return; }
                    }
                }
            } catch (Exception e) {
                System.out.println("  > Node " + peerId + " unreachable during election");
            }
        }

        synchronized (this) {
            int majority = ((peerIds.size() + 1) / 2) + 1;
            if (state == NodeState.CANDIDATE && currentTerm == term && votes >= majority) {
                becomeLeader();
            } else {
                if (state == NodeState.CANDIDATE) { state = NodeState.FOLLOWER; votedFor = null; }
                System.out.println("[Node " + nodeId + "] Election FAILED ("
                        + votes + "/" + (peerIds.size() + 1) + "). Back to FOLLOWER.");
            }
        }
    }

    // becomeLeader — caller must hold synchronized(this)
    private void becomeLeader() {
        state         = NodeState.LEADER;
        knownLeaderId = nodeId;
        // Reset per-peer tracking — assume they have nothing (index 0)
        // Heartbeat will immediately discover actual state and catch them up
        for (int peerId : peerIds) {
            nextIndex.put(peerId, 0);
            matchIndex.put(peerId, -1);
        }
        System.out.println("\n[Node " + nodeId + "] *** BECAME LEADER *** (term " + currentTerm + ")");
        startHeartbeatThread();
    }

    // Heartbeat thread — sends catch-up entries to lagging peers
    private void startHeartbeatThread() {
        Thread t = new Thread(() -> {
            while (state == NodeState.LEADER) {
                try {
                    final int term, ci;
                    synchronized (this) {
                        term = currentTerm;
                        ci   = commitIndex;
                    }

                    for (int peerId : peerIds) {
                        RaftNodeInterface peer = getPeer(peerId);
                        if (peer == null) continue;

                        final int ni, prevIdx, prevTerm;
                        final List<LogEntry> entries;
                        synchronized (this) {
                            if (state != NodeState.LEADER) break;
                            ni      = Math.max(0, nextIndex.getOrDefault(peerId, 0));
                            prevIdx = ni - 1;
                            prevTerm = (prevIdx >= 0 && prevIdx < log.size())
                                    ? log.get(prevIdx).getTerm() : 0;
                            // Send all missing entries, or null for a pure heartbeat
                            entries = (ni < log.size())
                                    ? new ArrayList<>(log.subList(ni, log.size()))
                                    : null;
                        }

                        try {
                            AppendEntriesResponse resp = peer.appendEntries(
                                    new AppendEntriesRequest(term, nodeId,
                                            prevIdx, prevTerm, entries, ci));

                            synchronized (this) {
                                if (resp.success) {
                                    if (entries != null && !entries.isEmpty()) {
                                        int newMatch = ni + entries.size() - 1;
                                        nextIndex.put(peerId, newMatch + 1);
                                        matchIndex.put(peerId, newMatch);
                                        System.out.println("[Leader " + nodeId
                                                + "] Node " + peerId
                                                + " caught up to index " + newMatch);
                                    } else {
                                        // Peer is up to date — set nextIndex to log end
                                        nextIndex.put(peerId, log.size());
                                    }
                                } else {
                                    if (resp.term > currentTerm) { stepDown(resp.term); return; }
                                    // Consistency failure — walk back and retry next beat
                                    int cur = nextIndex.getOrDefault(peerId, 0);
                                    if (cur > 0) nextIndex.put(peerId, cur - 1);
                                }
                            }
                        } catch (Exception ignored) { /* peer offline */ }
                    }

                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt(); return;
                } catch (Exception e) {
                    System.err.println("[Node " + nodeId + "] Heartbeat: " + e.getMessage());
                }
            }
        }, "heartbeat-" + nodeId);
        t.setDaemon(true);
        t.start();
    }
}