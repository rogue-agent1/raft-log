#!/usr/bin/env python3
"""Simplified Raft consensus log replication."""
import sys, random

class LogEntry:
    def __init__(self, term, command): self.term, self.command = term, command

class RaftNode:
    FOLLOWER, CANDIDATE, LEADER = 0, 1, 2
    def __init__(self, node_id, peers):
        self.id, self.peers = node_id, peers
        self.state, self.term, self.voted_for = self.FOLLOWER, 0, None
        self.log, self.commit_idx, self.applied = [], -1, -1
    def start_election(self):
        self.term += 1; self.state = self.CANDIDATE; self.voted_for = self.id
        votes = 1
        for p in self.peers:
            if p.request_vote(self.term, self.id, len(self.log)-1, self._last_term()):
                votes += 1
        if votes > (len(self.peers) + 1) // 2: self.state = self.LEADER
        else: self.state = self.FOLLOWER
    def _last_term(self): return self.log[-1].term if self.log else 0
    def request_vote(self, term, candidate_id, last_idx, last_term):
        if term < self.term: return False
        if term > self.term: self.term = term; self.voted_for = None; self.state = self.FOLLOWER
        if self.voted_for in (None, candidate_id):
            if last_term > self._last_term() or (last_term == self._last_term() and last_idx >= len(self.log)-1):
                self.voted_for = candidate_id; return True
        return False
    def append_entries(self, term, entries, leader_commit):
        if term < self.term: return False
        self.term = term; self.state = self.FOLLOWER
        self.log.extend(entries)
        if leader_commit > self.commit_idx: self.commit_idx = min(leader_commit, len(self.log)-1)
        return True
    def client_request(self, command):
        if self.state != self.LEADER: return False
        self.log.append(LogEntry(self.term, command))
        acks = 1
        for p in self.peers:
            if p.append_entries(self.term, [self.log[-1]], self.commit_idx): acks += 1
        if acks > (len(self.peers) + 1) // 2:
            self.commit_idx = len(self.log) - 1; return True
        return False

def main():
    if len(sys.argv) < 2: print("Usage: raft_log.py <demo|test>"); return
    if sys.argv[1] == "test":
        nodes = [RaftNode(i, []) for i in range(3)]
        for n in nodes: n.peers = [x for x in nodes if x is not n]
        nodes[0].start_election()
        assert nodes[0].state == RaftNode.LEADER
        assert nodes[0].client_request("set x=1")
        assert len(nodes[1].log) == 1
        assert nodes[1].log[0].command == "set x=1"
        nodes[0].client_request("set y=2")
        assert nodes[0].commit_idx == 1
        # Term check
        assert nodes[0].term >= 1
        print("All tests passed!")
    else:
        nodes = [RaftNode(i, []) for i in range(5)]
        for n in nodes: n.peers = [x for x in nodes if x is not n]
        nodes[0].start_election()
        print(f"Leader: node {nodes[0].id}, term {nodes[0].term}")
        nodes[0].client_request("set x=42")
        print(f"Log replicated to {sum(1 for n in nodes if len(n.log)>0)} nodes")

if __name__ == "__main__": main()
