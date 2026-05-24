package common;

import java.io.Serializable;

public class RequestVoteRequest implements Serializable {

    private static final long serialVersionUID = 1L;

    public final int term;
    public final int candidateId;
    public final int lastLogIndex;
    public final int lastLogTerm;

    public RequestVoteRequest(int term, int candidateId,
                              int lastLogIndex, int lastLogTerm) {
        this.term         = term;
        this.candidateId  = candidateId;
        this.lastLogIndex = lastLogIndex;
        this.lastLogTerm  = lastLogTerm;
    }
}