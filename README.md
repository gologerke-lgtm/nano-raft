# NanoRaft — Zero-Dependency Node.js Distributed Consensus Simulator

A lightweight Raft consensus engine in pure Node.js implementing term-based leader election, log-up-to-date voting rules, majority-quorum log replication, and leader failover across network partitions.

## Architecture & Modules
- **Consensus Engine (`raft.js`)**: `RaftNode` state machine (`FOLLOWER`, `CANDIDATE`, `LEADER`), `RequestVote` & `AppendEntries` RPC handlers, and `RaftCluster` quorum coordinator.
- **Automated Regression Suite (`raft.test.js`)**: `node:test` verification covering initial election, quorum commit advancement, and leader partition failover.
