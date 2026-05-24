# raft-kv-java

A fault-tolerant distributed key-value store built on the **Raft consensus algorithm** using **Java RMI**.

---

## Overview

Three nodes form a cluster. Every write is replicated to a majority before being committed, so all nodes always hold identical data.

If the leader goes down, the remaining two nodes elect a new one within ~600 ms and continue serving requests without any data loss. A node that rejoins after downtime catches up automatically.

Supported operations: `PUT key value` and `GET key`.

---

## Architecture

```
                        ┌──────────────────┐
                        │      Client      │
                        │  PUT / GET / LOG │
                        └────────┬─────────┘
                                 │ Java RMI
                        ┌────────▼─────────┐
                        │  Leader (Node X) │
                        └──────┬─────┬─────┘
               replicate +     │     │     + replicate
                  heartbeat    │     │     heartbeat
              ┌────────────────┘     └──────────────┐
              ▼                                      ▼
    ┌──────────────────┐                  ┌──────────────────┐
    │  Follower Node Y │◄────────────────►│  Follower Node Z │
    └──────────────────┘  elect new       └──────────────────┘
                          leader if X fails
```

Each node owns its own RMI registry on a dedicated port.

| Node | Port |
|------|------|
| 1 | 1099 |
| 2 | 1100 |
| 3 | 1101 |

---

## How it works

**Leader election** — each node waits a random timeout (300–600 ms). If no heartbeat arrives, it starts an election: increments its term, votes for itself, and asks the other two for votes. First to reach 2 wins.

**Heartbeats** — the leader sends `appendEntries` to every follower every 50 ms to suppress new elections.

**Log replication** — on `PUT`, the leader appends the entry to its log, replicates it to both followers, and commits only after a majority acknowledges.

**Catch-up** — when a node rejoins, the leader detects it is behind and sends all missing entries in the next heartbeat cycle.

---

## Running the project

**Compile**

```
javac -d out (Get-ChildItem -Recurse -Filter *.java).FullName
```

**Start each node in a separate terminal**

```
java -cp out server.ServerMain 1
java -cp out server.ServerMain 2
java -cp out server.ServerMain 3
```

After about a second, one node prints:

```
[Node 2] *** BECAME LEADER *** (term 1)
```

**Start the client**

```
java -cp out client.ClientMain
```

---

## Client commands

| Command | Description |
|---|---|
| `PUT <key> <value>` | Write a value |
| `GET <key>` | Read a value |
| `LOG` | Print the replicated log of all three nodes |
| `EXIT` | Quit |

**Example session**

```
> PUT name rahma
[Client] PUT → PUT SUCCESS

> GET name
[Client] GET 'name' → rahma

> LOG
=== Node 2 | LEADER   | term=1 | commit=0 | applied=0 ===
  [0] term=1 PUT name=rahma [COMMITTED]
  store={name=rahma}

=== Node 1 | FOLLOWER | term=1 | commit=0 | applied=0 ===
  [0] term=1 PUT name=rahma [COMMITTED]
  store={name=rahma}

=== Node 3 | FOLLOWER | term=1 | commit=0 | applied=0 ===
  [0] term=1 PUT name=rahma [COMMITTED]
  store={name=rahma}
```

---

## Testing fault tolerance

```
1. Store some values and run LOG to identify the leader

2. Kill the leader (Ctrl+C on its terminal)

3. The remaining two nodes elect a new leader within ~600 ms

4. Run GET — data is intact

5. Restart the killed node — it catches up automatically
```