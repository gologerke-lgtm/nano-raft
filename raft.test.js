const test = require("node:test");
const assert = require("node:assert/strict");
const { RaftCluster } = require("./raft");

test("RaftCluster elects a leader, commits via quorum, and fails over on leader partition", () => {
  const cluster = new RaftCluster(["n1", "n2", "n3"]);
  assert.equal(cluster.elect("n1"), true);
  assert.equal(cluster.replicate("n1", ["PUT a=1"]), true);
  assert.equal(cluster.nodes.get("n3").commitIndex, 0);

  // Partition n1 and fail over to n2
  cluster.nodes.get("n1").online = false;
  assert.equal(cluster.elect("n2"), true);
  assert.equal(cluster.replicate("n2", ["PUT b=2"]), true);
  assert.equal(cluster.nodes.get("n2").commitIndex, 1);
  assert.equal(cluster.nodes.get("n3").commitIndex, 1);
  assert.equal(cluster.nodes.get("n1").commitIndex, 0);
});
