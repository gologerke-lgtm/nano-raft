class RaftNode {
  constructor(id, peers = []) {
    this.id = id;
    this.peers = peers;
    this.state = "FOLLOWER";
    this.currentTerm = 0;
    this.votedFor = null;
    this.leaderId = null;
    this.log = []; // [{ term, command }]
    this.commitIndex = -1;
    this.online = true;
  }

  lastLogIndex() {
    return this.log.length - 1;
  }

  lastLogTerm() {
    return this.log.length > 0 ? this.log[this.log.length - 1].term : 0;
  }

  receiveVoteRequest({ term, candidateId, lastLogIndex, lastLogTerm }) {
    if (!this.online) return { term: this.currentTerm, voteGranted: false };
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.state = "FOLLOWER";
      this.votedFor = null;
    }
    const logUpToDate =
      lastLogTerm > this.lastLogTerm() ||
      (lastLogTerm === this.lastLogTerm() && lastLogIndex >= this.lastLogIndex());

    if (term === this.currentTerm && (this.votedFor === null || this.votedFor === candidateId) && logUpToDate) {
      this.votedFor = candidateId;
      return { term: this.currentTerm, voteGranted: true };
    }
    return { term: this.currentTerm, voteGranted: false };
  }

  receiveAppendEntries({ term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit }) {
    if (!this.online) return { term: this.currentTerm, success: false };
    if (term < this.currentTerm) return { term: this.currentTerm, success: false };

    this.currentTerm = term;
    this.state = "FOLLOWER";
    this.leaderId = leaderId;

    if (prevLogIndex >= 0) {
      if (!this.log[prevLogIndex] || this.log[prevLogIndex].term !== prevLogTerm) {
        return { term: this.currentTerm, success: false };
      }
    }

    if (entries.length > 0) {
      this.log = this.log.slice(0, prevLogIndex + 1).concat(entries);
    }

    if (leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(leaderCommit, this.lastLogIndex());
    }
    return { term: this.currentTerm, success: true };
  }
}

class RaftCluster {
  constructor(nodeIds) {
    this.nodes = new Map();
    for (const id of nodeIds) {
      const peers = nodeIds.filter((p) => p !== id);
      this.nodes.set(id, new RaftNode(id, peers));
    }
  }

  quorum() {
    return Math.floor(this.nodes.size / 2) + 1;
  }

  elect(candidateId) {
    const candidate = this.nodes.get(candidateId);
    if (!candidate || !candidate.online) return false;

    candidate.state = "CANDIDATE";
    candidate.currentTerm += 1;
    candidate.votedFor = candidate.id;
    let votes = 1;

    for (const peerId of candidate.peers) {
      const peer = this.nodes.get(peerId);
      const res = peer.receiveVoteRequest({
        term: candidate.currentTerm,
        candidateId: candidate.id,
        lastLogIndex: candidate.lastLogIndex(),
        lastLogTerm: candidate.lastLogTerm(),
      });
      if (res.term > candidate.currentTerm) {
        candidate.currentTerm = res.term;
        candidate.state = "FOLLOWER";
        candidate.votedFor = null;
        return false;
      }
      if (res.voteGranted) votes += 1;
    }

    if (votes >= this.quorum()) {
      candidate.state = "LEADER";
      candidate.leaderId = candidate.id;
      this.replicate(candidate.id, []);
      return true;
    }
    candidate.state = "FOLLOWER";
    return false;
  }

  replicate(leaderId, newEntries = []) {
    const leader = this.nodes.get(leaderId);
    if (!leader || !leader.online || leader.state !== "LEADER") {
      throw new Error(`Node ${leaderId} is not an active leader`);
    }

    const prevLogIndex = leader.lastLogIndex();
    const prevLogTerm = leader.lastLogTerm();
    const formatted = newEntries.map((command) => ({ term: leader.currentTerm, command }));
    leader.log.push(...formatted);

    let acks = 1;
    for (const peerId of leader.peers) {
      const peer = this.nodes.get(peerId);
      const res = peer.receiveAppendEntries({
        term: leader.currentTerm,
        leaderId: leader.id,
        prevLogIndex,
        prevLogTerm,
        entries: formatted,
        leaderCommit: leader.commitIndex,
      });
      if (res.success) acks += 1;
    }

    if (acks >= this.quorum() && formatted.length > 0) {
      leader.commitIndex = leader.lastLogIndex();
      for (const peerId of leader.peers) {
        const peer = this.nodes.get(peerId);
        peer.receiveAppendEntries({
          term: leader.currentTerm,
          leaderId: leader.id,
          prevLogIndex: leader.lastLogIndex(),
          prevLogTerm: leader.lastLogTerm(),
          entries: [],
          leaderCommit: leader.commitIndex,
        });
      }
    }
    return acks >= this.quorum();
  }
}

if (require.main === module) {
  const cluster = new RaftCluster(["node-1", "node-2", "node-3", "node-4", "node-5"]);
  cluster.elect("node-1");
  cluster.replicate("node-1", ["SET x=42", "SET y=99"]);

  // Partition node-1 and elect node-2 in term 2
  cluster.nodes.get("node-1").online = false;
  cluster.elect("node-2");
  cluster.replicate("node-2", ["SET z=7"]);

  console.table(
    Array.from(cluster.nodes.values()).map((n) => ({
      id: n.id,
      online: n.online,
      state: n.state,
      term: n.currentTerm,
      commitIndex: n.commitIndex,
      logLength: n.log.length,
    }))
  );
}

module.exports = { RaftNode, RaftCluster };
