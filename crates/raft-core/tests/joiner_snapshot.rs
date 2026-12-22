//! A node that joins by receiving a snapshot must keep itself in the membership
//! it persists. The leader's snapshot predates the AddNode entry for the
//! joiner, so it does not list it; if the joiner stored it as sent, a restart
//! before the joiner's own first snapshot would judge it removed.

use raft_core::{MemLog, Message, RaftNode};

fn install(node: &mut RaftNode<MemLog>, peers: Vec<u64>) {
    node.step(
        1,
        Message::InstallSnapshot {
            term: 1,
            leader_id: 1,
            last_included_index: 10,
            last_included_term: 1,
            data: vec![1, 2, 3],
            peers,
        },
    );
}

#[test]
fn a_joining_node_keeps_itself_in_the_snapshot_it_persists() {
    let mut node = RaftNode::joining(3, vec![1, 2], MemLog::new());
    assert!(!node.is_active());
    install(&mut node, vec![1, 2]);
    assert!(
        !node.is_active(),
        "installing a snapshot that does not list the node must not confirm it"
    );
    let persisted = node.snapshot_peers();
    assert!(
        persisted.contains(&3),
        "the persisted membership must list the joining node: {persisted:?}"
    );
    assert!(persisted.contains(&1) && persisted.contains(&2));
}

#[test]
fn an_active_node_is_not_added_to_a_snapshot_that_omits_it() {
    let mut node = RaftNode::with_log(3, vec![1, 2], MemLog::new());
    install(&mut node, vec![1, 2]);
    assert!(
        !node.snapshot_peers().contains(&3),
        "only a joining node records itself; an active node keeps the snapshot as sent"
    );
}
