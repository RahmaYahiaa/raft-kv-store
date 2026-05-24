package common;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface RaftNodeInterface extends Remote {

    RequestVoteResponse requestVote(RequestVoteRequest request)
            throws RemoteException;

    AppendEntriesResponse appendEntries(AppendEntriesRequest request)
            throws RemoteException;

    String put(String key, String value) throws RemoteException;

    String get(String key) throws RemoteException;

    boolean isLeader() throws RemoteException;

    int getLeaderId() throws RemoteException;

    String fetchLog() throws RemoteException;
}