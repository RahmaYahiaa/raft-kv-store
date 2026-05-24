package common;

import java.io.Serializable;

public class RequestVoteResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    public final int     term;
    public final boolean voteGranted;

    public RequestVoteResponse(int term, boolean voteGranted) {
        this.term        = term;
        this.voteGranted = voteGranted;
    }
}