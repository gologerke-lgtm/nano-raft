# NanoRaft — Zero-Dependency Node.js Distributed Consensus & Leader Election Engine

A lightweight Raft consensus protocol simulator implementing multi-node leader election, quorum voting, log replication, and automatic leader failover in pure Node.js.

## Architecture & Modules
- **Raft Consensus Engine (`raft.js`)**: Models `FOLLOWER`, `CANDIDATE`, and `LEADER` state transitions, term-numbered `RequestVote` RPCs, majority quorum enforcement, `AppendEntries` log replication, and leader crash failover.
- **Automated Regression Suite (`raft.test.js`)**: `node:test` verification covering quorum elections, minority partition safety, and crash failover recovery.
