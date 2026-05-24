package common;

import java.io.Serializable;
import java.util.List;

public class AppendEntriesRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    public final int            term;
    public final int            leaderId;
    public final int            prevLogIndex;
    public final int            prevLogTerm;
    public final List<LogEntry> entries;
    public final int            leaderCommit;

    public AppendEntriesRequest(int term, int leaderId,
                                int prevLogIndex, int prevLogTerm,
                                List<LogEntry> entries, int leaderCommit) {
        this.term         = term;
        this.leaderId     = leaderId;
        this.prevLogIndex = prevLogIndex;
        this.prevLogTerm  = prevLogTerm;
        this.entries      = entries;
        this.leaderCommit = leaderCommit;
    }
}