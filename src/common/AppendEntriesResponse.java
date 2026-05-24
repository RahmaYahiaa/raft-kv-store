package common;

import java.io.Serializable;

public class AppendEntriesResponse implements Serializable {

    private static final long serialVersionUID = 1L;

    public final int     term;
    public final boolean success;

    public AppendEntriesResponse(int term, boolean success) {
        this.term    = term;
        this.success = success;
    }
}