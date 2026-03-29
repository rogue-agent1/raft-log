#!/usr/bin/env python3
"""raft_log - Simplified Raft consensus log replication."""
import sys

class LogEntry:
    def __init__(self, term, command, index=0):
        self.term = term
        self.command = command
        self.index = index

class RaftNode:
    FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"
    def __init__(self, node_id, peers):
        self.id = node_id
        self.peers = peers
        self.state = self.FOLLOWER
        self.current_term = 0
        self.voted_for = None
        self.log = []
        self.commit_index = -1
        self.applied = []
    def start_election(self):
        self.current_term += 1
        self.state = self.CANDIDATE
        self.voted_for = self.id
        return self.current_term
    def become_leader(self):
        self.state = self.LEADER
    def append_entry(self, command):
        entry = LogEntry(self.current_term, command, len(self.log))
        self.log.append(entry)
        return entry
    def replicate_to(self, follower, entries):
        for entry in entries:
            if entry.index < len(follower.log):
                if follower.log[entry.index].term != entry.term:
                    follower.log = follower.log[:entry.index]
                    follower.log.append(entry)
            else:
                follower.log.append(entry)
            follower.current_term = max(follower.current_term, entry.term)
        return True
    def commit(self, index):
        if index > self.commit_index:
            self.commit_index = index
            while len(self.applied) <= index:
                self.applied.append(self.log[len(self.applied)].command)

def test():
    leader = RaftNode("n1", ["n2", "n3"])
    f1 = RaftNode("n2", ["n1", "n3"])
    f2 = RaftNode("n3", ["n1", "n2"])
    leader.start_election()
    leader.become_leader()
    assert leader.state == "leader" and leader.current_term == 1
    e1 = leader.append_entry("SET x=1")
    e2 = leader.append_entry("SET y=2")
    assert len(leader.log) == 2
    leader.replicate_to(f1, leader.log)
    leader.replicate_to(f2, leader.log)
    assert len(f1.log) == 2 and len(f2.log) == 2
    leader.commit(1)
    assert leader.applied == ["SET x=1", "SET y=2"]
    # log consistency
    assert f1.log[0].command == "SET x=1"
    assert f2.log[1].command == "SET y=2"
    print("OK: raft_log")

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "test":
        test()
    else:
        print("Usage: raft_log.py test")
