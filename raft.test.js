const test = require('node:test');
const assert = require('node:assert/strict');
const { RaftCluster } = require('./raft');

test('RaftCluster elects a single leader via majority quorum and replicates logs', () => {
  const cluster = new RaftCluster(['n1', 'n2', 'n3', 'n4', 'n5']);
  assert.equal(cluster.nodes.get('n1').startElection(), true);
  assert.equal(cluster.getLeader().id, 'n1');

  assert.equal(cluster.getLeader().proposeCommand('TX_01'), true);
  for (const id of ['n1', 'n2', 'n3', 'n4', 'n5']) {
    assert.equal(cluster.nodes.get(id).commitIndex, 0);
    assert.equal(cluster.nodes.get(id).log[0].command, 'TX_01');
  }
});

test('RaftCluster prevents minority partition from electing a leader', () => {
  const cluster = new RaftCluster(['n1', 'n2', 'n3', 'n4', 'n5']);
  // Crash 3 of 5 nodes -> remaining 2 cannot reach quorum (3)
  cluster.nodes.get('n3').alive = false;
  cluster.nodes.get('n4').alive = false;
  cluster.nodes.get('n5').alive = false;

  assert.equal(cluster.nodes.get('n1').startElection(), false);
  assert.equal(cluster.getLeader(), null);
});

test('RaftCluster fails over cleanly when active leader crashes', () => {
  const cluster = new RaftCluster(['n1', 'n2', 'n3']);
  cluster.nodes.get('n1').startElection();
  cluster.getLeader().proposeCommand('CMD_A');

  // Crash n1 -> n2 wins Term 2 election and replicates CMD_B
  cluster.nodes.get('n1').alive = false;
  assert.equal(cluster.nodes.get('n2').startElection(), true);
  assert.equal(cluster.getLeader().id, 'n2');
  assert.equal(cluster.getLeader().currentTerm, 2);

  assert.equal(cluster.getLeader().proposeCommand('CMD_B'), true);
  assert.equal(cluster.nodes.get('n3').log.length, 2);
  assert.equal(cluster.nodes.get('n3').commitIndex, 1);
});
