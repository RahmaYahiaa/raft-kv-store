package common;

import java.io.Serializable;

public class LogEntry implements Serializable {

    private static final long serialVersionUID = 1L;

    private final int    term;
    private final String operation;
    private final String key;
    private final String value;

    public LogEntry(int term, String operation, String key, String value) {
        this.term      = term;
        this.operation = operation;
        this.key       = key;
        this.value     = value;
    }

    public int    getTerm()      { return term;      }
    public String getOperation() { return operation; }
    public String getKey()       { return key;       }
    public String getValue()     { return value;     }

    @Override
    public String toString() {
        return "LogEntry{term=" + term + ", op=" + operation
                + ", key=" + key + ", value=" + value + "}";
    }
}