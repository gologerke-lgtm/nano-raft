class RaftNode {
  constructor(id, peerIds, clusterBus) {
    this.id = id;
    this.peerIds = peerIds;
    this.bus = clusterBus;
    this.state = 'FOLLOWER';
    this.currentTerm = 0;
    this.votedFor = null;
    this.log = []; // [{ term, command }]
    this.commitIndex = -1;
    this.alive = true;
    this.lastHeartbeat = Date.now();
    this.electionTimeoutMs = 150 + Math.floor(Math.random() * 150);
  }

  receiveVoteRequest({ term, candidateId, lastLogIndex, lastLogTerm }) {
    if (!this.alive) return { term: this.currentTerm, voteGranted: false };

    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.state = 'FOLLOWER';
      this.votedFor = null;
    }

    const myLastIndex = this.log.length - 1;
    const myLastTerm = myLastIndex >= 0 ? this.log[myLastIndex].term : 0;
    const logUpToDate =
      lastLogTerm > myLastTerm || (lastLogTerm === myLastTerm && lastLogIndex >= myLastIndex);

    if (term === this.currentTerm && (this.votedFor === null || this.votedFor === candidateId) && logUpToDate) {
      this.votedFor = candidateId;
      this.lastHeartbeat = Date.now();
      return { term: this.currentTerm, voteGranted: true };
    }
    return { term: this.currentTerm, voteGranted: false };
  }

  receiveAppendEntries({ term, leaderId, entries, leaderCommit }) {
    if (!this.alive) return { term: this.currentTerm, success: false };
    if (term < this.currentTerm) return { term: this.currentTerm, success: false };

    this.currentTerm = term;
    this.state = 'FOLLOWER';
    this.lastHeartbeat = Date.now();

    if (entries && entries.length > 0) {
      this.log.push(...entries);
    }
    if (leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(leaderCommit, this.log.length - 1);
    }
    return { term: this.currentTerm, success: true };
  }

  startElection() {
    if (!this.alive) return false;
    this.state = 'CANDIDATE';
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.lastHeartbeat = Date.now();

    let votes = 1;
    const lastLogIndex = this.log.length - 1;
    const lastLogTerm = lastLogIndex >= 0 ? this.log[lastLogIndex].term : 0;

    for (const peerId of this.peerIds) {
      const res = this.bus.sendVoteRequest(peerId, {
        term: this.currentTerm,
        candidateId: this.id,
        lastLogIndex,
        lastLogTerm,
      });
      if (res.term > this.currentTerm) {
        this.currentTerm = res.term;
        this.state = 'FOLLOWER';
        this.votedFor = null;
        return false;
      }
      if (res.voteGranted) votes += 1;
    }

    const quorum = Math.floor((this.peerIds.length + 1) / 2) + 1;
    if (votes >= quorum && this.state === 'CANDIDATE') {
      this.state = 'LEADER';
      this.broadcastAppendEntries([]);
      return true;
    }
    return false;
  }

  proposeCommand(command) {
    if (!this.alive || this.state !== 'LEADER') {
      throw new Error(`Node ${this.id} is not the active LEADER`);
    }
    const entry = { term: this.currentTerm, command };
    this.log.push(entry);
    const acks = this.broadcastAppendEntries([entry]);
    const quorum = Math.floor((this.peerIds.length + 1) / 2) + 1;
    if (acks >= quorum) {
      this.commitIndex = this.log.length - 1;
      this.broadcastAppendEntries([]); // Propagate updated commitIndex
      return true;
    }
    return false;
  }

  broadcastAppendEntries(entries) {
    let acks = 1;
    for (const peerId of this.peerIds) {
      const res = this.bus.sendAppendEntries(peerId, {
        term: this.currentTerm,
        leaderId: this.id,
        entries,
        leaderCommit: this.commitIndex,
      });
      if (res.success) acks += 1;
    }
    return acks;
  }
}

class RaftCluster {
  constructor(nodeIds) {
    this.nodes = new Map();
    for (const id of nodeIds) {
      const peers = nodeIds.filter((p) => p !== id);
      this.nodes.set(id, new RaftNode(id, peers, this));
    }
  }

  sendVoteRequest(targetId, payload) {
    return this.nodes.get(targetId).receiveVoteRequest(payload);
  }

  sendAppendEntries(targetId, payload) {
    return this.nodes.get(targetId).receiveAppendEntries(payload);
  }

  getLeader() {
    for (const node of this.nodes.values()) {
      if (node.alive && node.state === 'LEADER') return node;
    }
    return null;
  }

  statusTable() {
    return Array.from(this.nodes.values()).map((n) => ({
      node: n.id,
      alive: n.alive,
      state: n.alive ? n.state : 'CRASHED',
      term: n.currentTerm,
      logLen: n.log.length,
      commitIdx: n.commitIndex,
    }));
  }
}

if (require.main === module) {
  const cluster = new RaftCluster(['node-1', 'node-2', 'node-3', 'node-4', 'node-5']);

  // 1. Elect node-1 as initial leader in Term 1
  cluster.nodes.get('node-1').startElection();
  cluster.getLeader().proposeCommand('SET balance=5000');
  cluster.getLeader().proposeCommand('SET tier=enterprise');

  console.log('1. Cluster after Term 1 election & 2 replicated log commits:');
  console.table(cluster.statusTable());

  // 2. Crash node-1 -> node-3 detects timeout and wins Term 2 quorum election
  cluster.nodes.get('node-1').alive = false;
  cluster.nodes.get('node-3').startElection();
  cluster.getLeader().proposeCommand('SET failover=verified');

  console.log('\n2. Cluster after node-1 crash & Term 2 failover election on node-3:');
  console.table(cluster.statusTable());
}

module.exports = { RaftNode, RaftCluster };
