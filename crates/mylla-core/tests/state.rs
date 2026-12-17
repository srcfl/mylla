//! What a folder looks like after a set of ops, however they arrive.

mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::*;
use mylla_core::{
    id::{DeviceId, FolderId, Hash, OpId, VersionId},
    member::{MemberSet, Role},
    op::{Op, OpError, OpKind, SignedOp, Tip},
    state::{
        Admit, Changes, DraftError, DropReason, FolderState, HeldReason, MAX_HELD,
        MAX_HELD_PER_PEER, MAX_STRANGERS,
    },
};
use proptest::prelude::*;

/// Every order of a few things.
fn orders(count: usize) -> Vec<Vec<usize>> {
    if count == 0 {
        return vec![vec![]];
    }
    let shorter = orders(count - 1);
    let insert = |order: &Vec<usize>, at| {
        let mut order = order.clone();
        order.insert(at, count - 1);
        order
    };
    let all = shorter
        .iter()
        .flat_map(|order| (0..count).map(move |at| insert(order, at)));
    all.collect()
}

#[test]
fn a_write_becomes_the_head() {
    let mut a = Device::new(0, &writers(1));
    let op = a.write(put("a.md", "one"));
    let heads = a.state.heads(&path("a.md"));
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].content, Some(content("one")));
    assert_eq!(a.state.admit(op.clone()), Admit::Duplicate);

    a.write(put("a.md", "two"));
    assert_eq!(a.files(&["one", "two"]), [("a.md".into(), "two".into())]);
    a.write(delete("a.md"));
    assert_eq!(a.files(&[]), []);
    // The deletion is remembered, as a head without content.
    assert_eq!(a.state.heads(&path("a.md"))[0].content, None);
    assert_eq!(a.state.history(&path("a.md")).len(), 3);
}

mod refused {
    use super::*;

    /// Device 0 has written three times. Returns what happens to a changed copy of the last op.
    fn changed(change: impl Fn(&mut Op, &[SignedOp])) -> Admit {
        let mut a = Device::new(0, &writers(2));
        let mut b = Device::new(1, &writers(2));
        let ops = [
            a.write(put("a.md", "one")),
            a.write(put("other.md", "two")),
            b.write(put("b.md", "by b")),
        ];
        a.take(&ops);
        let mut op = a.draft(put("a.md", "three"), &[]).unwrap();
        change(&mut op, &ops);
        a.state.admit(a.key.sign(&op))
    }

    #[test]
    fn nothing_is_wrong_with_it_unchanged() {
        assert!(matches!(changed(|_, _| ()), Admit::Applied(_)));
    }

    #[test]
    fn a_gap_in_the_log() {
        // It skips number 2, and says so: the op before it is number 1.
        let gap = changed(|op, ops| op.prev = Some(ops[0].id()));
        assert_eq!(gap, Admit::Invalid(OpError::BrokenChain));
        let gap = changed(|op, _| op.seq += 1);
        assert_eq!(gap, Admit::Invalid(OpError::BrokenChain));
    }

    #[test]
    fn a_chain_to_another_writers_op() {
        let stolen = changed(|op, ops| {
            op.seq = 2;
            op.prev = Some(ops[2].id());
        });
        assert_eq!(stolen, Admit::Invalid(OpError::BrokenChain));
    }

    #[test]
    fn a_lamport_time_that_does_not_follow() {
        for lamport in [0, 1, 2, 4, u64::MAX] {
            let wrong = changed(|op, _| op.lamport = lamport);
            assert_eq!(wrong, Admit::Invalid(OpError::BadLamport), "{lamport}");
        }
    }

    #[test]
    fn a_parent_about_another_file() {
        let wrong = changed(|op, ops| op.parents = vec![ops[1].id()]);
        assert_eq!(wrong, Admit::Invalid(OpError::BadParents));
    }

    /// It would be the same version as another such write, and be replaced together with it.
    #[test]
    fn a_merge_of_less_than_two_versions() {
        for parents in 0..2 {
            let wrong = changed(|op, ops| {
                op.kind = merge("a.md", "three");
                op.parents = ops[..parents].iter().map(SignedOp::id).collect();
            });
            assert_eq!(wrong, Admit::Invalid(OpError::NothingToMerge));
        }
        // Two ops that did the same merge are one version.
        let members = writers(2);
        let mut devices = [0, 1].map(|n| Device::new(n, &members));
        let forks = devices
            .each_mut()
            .map(|d| d.write(put("a.md", &d.n.to_string())));
        devices.iter_mut().for_each(|d| d.take(&forks));
        let merges = devices.each_mut().map(|d| d.write(merge("a.md", "01")));
        let [a, _] = &mut devices;
        a.take(&merges);
        let mut op = a.draft(put("a.md", "x"), &[]).unwrap();
        op.parents = merges.iter().map(SignedOp::id).collect();
        op.parents.sort();
        applied(a.state.admit(a.key.sign(&op)));
        op.kind = merge("a.md", "x");
        assert_eq!(
            a.state.admit(a.key.sign(&op)),
            Admit::Invalid(OpError::NothingToMerge)
        );
    }

    #[test]
    fn another_folder() {
        let wrong = changed(|op, _| op.folder = FolderId(Hash::of(b"other")));
        assert_eq!(wrong, Admit::Invalid(OpError::OtherFolder));
    }

    #[test]
    fn a_bad_signature() {
        let mut a = Device::new(0, &writers(1));
        let mut op = a.key.sign(&a.draft(put("a.md", "one"), &[]).unwrap());
        op.sig[9] ^= 1;
        assert_eq!(a.state.admit(op), Admit::Invalid(OpError::BadSignature));
        assert_eq!(a.state.held(), 0);
        assert_eq!(a.state.digest(), state(&writers(1)).digest());
    }

    #[test]
    fn restoring_what_was_never_there() {
        let restore = |text: &'static str| {
            changed(move |op, ops| {
                op.kind = OpKind::Restore {
                    path: path("a.md"),
                    of: ops[0].id(),
                    content: content(text),
                }
            })
        };
        assert!(matches!(restore("one"), Admit::Applied(_)));
        assert_eq!(restore("evil"), Admit::Invalid(OpError::BadRestore));
    }
}

#[test]
fn an_op_waits_for_the_ones_before_it() {
    let mut a = Device::new(0, &writers(1));
    let ops: Vec<_> = (0..4)
        .map(|i| a.write(put("a.md", &i.to_string())))
        .collect();

    let mut b = state(&writers(1));
    let empty = b.digest();
    for i in [3, 1, 2] {
        let missing = HeldReason::Missing(ops[i - 1].id());
        assert_eq!(b.admit(ops[i].clone()), Admit::Held(missing));
        // Sending it again makes no difference.
        assert_eq!(b.admit(ops[i].clone()), Admit::Held(missing));
    }
    assert_eq!((b.held(), b.digest()), (3, empty));
    assert_eq!(b.heads(&path("a.md")), [] as [&_; 0]);

    // The first one brings the others, in an order that can be stored and read again.
    let changes = applied(b.admit(ops[0].clone()));
    assert_eq!(changes.ops, ops);
    assert_eq!(changes.paths, [path("a.md")].into());
    assert_eq!((b.held(), b.digest()), (0, a.state.digest()));
}

#[test]
fn writes_at_the_same_time_are_both_heads() {
    let members = writers(2);
    let (mut a, mut b) = (Device::new(0, &members), Device::new(1, &members));
    let first = a.write(put("a.md", "base"));
    b.take([&first]);
    let (by_a, by_b) = (a.write(put("a.md", "by a")), b.write(put("a.md", "by b")));
    a.take([&by_b]);
    b.take([&by_a]);

    assert_eq!(a.state.digest(), b.state.digest());
    let heads: Vec<_> = a.state.heads(&path("a.md")).into_iter().cloned().collect();
    assert_eq!(heads.len(), 2);
    let base = a.state.merge_base(&heads[0].id, &heads[1].id).unwrap();
    assert_eq!(
        a.state.version(&base).unwrap().content,
        Some(content("base"))
    );

    // Same lamport time, so the higher key wins.
    let winner = a.key.id().max(b.key.id());
    assert_eq!(a.state.maker(&heads[0]).1.writer, winner);

    // A write that saw both settles it.
    a.write(put("a.md", "both"));
    assert_eq!(a.state.heads(&path("a.md")).len(), 1);
}

/// Git export lays the ops out in this order: each after those that it names, the same on every
/// device, whatever order they came in.
#[test]
fn every_op_comes_after_the_ones_it_names() {
    let members = writers(2);
    let (mut a, mut b) = (Device::new(0, &members), Device::new(1, &members));
    let first = a.write(put("a.md", "base"));
    b.take([&first]);
    let by_b = [b.write(put("b.md", "1")), b.write(put("a.md", "by b"))];
    let by_a = a.write(put("a.md", "by a"));
    b.take([&by_a]);
    a.take(by_b.iter().rev());
    a.write(put("a.md", "both"));

    let order = |device: &Device| -> Vec<OpId> {
        let entries = device.state.in_order();
        entries.iter().map(|entry| entry.id).collect()
    };
    let in_order = order(&a);
    assert_eq!(in_order.len(), 5);
    for (at, id) in in_order.iter().enumerate() {
        let op = a.state.op(id).unwrap();
        for named in op.names() {
            let before = in_order.iter().position(|id| *id == named).unwrap();
            assert!(before < at, "{named} comes after {id}");
        }
    }
    let all: Vec<_> = in_order
        .iter()
        .filter_map(|id| a.state.signed(id))
        .collect();
    b.take(all.iter().rev());
    assert_eq!(order(&b), in_order);
}

/// More heads than one op can name.
#[test]
fn a_conflict_with_many_heads_is_settled_in_steps() {
    let mut a = Device::new(0, &writers(1));
    for i in 0..40 {
        a.write_on(put("a.md", &i.to_string()), &[]);
    }
    let heads = |a: &Device| -> Vec<_> {
        let heads = a.state.heads(&path("a.md")).into_iter();
        heads.map(|head| head.id).collect()
    };
    let seen = heads(&a);
    let refused = a.draft(put("a.md", "x"), &seen);
    assert_eq!(refused, Err(DraftError::TooManyVersions));

    // The same write again and again. Each one replaces the one before it and 15 more.
    let (first, rest) = seen.split_at(Op::MAX_PARENTS);
    a.write_on(put("a.md", "x"), first);
    for more in rest.chunks(Op::MAX_PARENTS - 1) {
        let before = heads(&a)[0];
        a.write_on(put("a.md", "x"), &[&[before], more].concat());
    }
    assert_eq!(heads(&a).len(), 1);
    assert_eq!(a.files(&["x"]), [("a.md".into(), "x".into())]);
}

/// Why `parents` are ops: the two ops that did this merge have different lamport times, and a peer
/// that knows only one of them must accept what was written after it.
#[test]
fn the_same_merge_by_two_devices_is_one_version() {
    let members = writers(3);
    let mut devices = [0, 1, 2].map(|n| Device::new(n, &members));
    let [a, b, c] = &mut devices;
    let forks = [a.write(put("a.md", "1")), b.write(put("a.md", "2"))];
    a.take(&forks);
    b.take(&forks);
    c.take(&forks);
    // `b` has been busy elsewhere, so its clock is ahead.
    let busy = [b.write(put("b.md", "x")), b.write(put("b.md", "y"))];
    let (by_a, by_b) = (a.write(merge("a.md", "12")), b.write(merge("a.md", "12")));
    assert_ne!(
        a.state.op(&by_a.id()).unwrap().lamport,
        b.state.op(&by_b.id()).unwrap().lamport
    );
    // `c` has seen only the merge by `a`, and goes on from there.
    c.take([&by_a]);
    let after = c.write(put("a.md", "123"));

    for device in &mut devices {
        for op in [&after, &by_b, &busy[1], &busy[0], &by_a] {
            device.state.admit(op.clone());
        }
        let heads = device.state.heads(&path("a.md"));
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0].content, Some(content("123")));
        let merge = device.state.version(&heads[0].parents[0]).unwrap();
        assert_eq!(merge.ops, [by_a.id(), by_b.id()].into());
        // Both are in the history.
        assert_eq!(device.state.history(&path("a.md")).len(), 5);
    }
    assert_eq!(devices[0].state.digest(), devices[2].state.digest());
}

mod members {
    use super::*;

    #[test]
    fn a_strangers_ops_wait_until_it_is_bound() {
        let mut b = Device::new(1, &writers(2));
        let ops = [b.write(put("a.md", "1")), b.write(put("a.md", "2"))];

        let mut a = state(&writers(1));
        let reason = HeldReason::Unbound(b.key.id());
        for op in &ops {
            assert_eq!(a.admit(op.clone()), Admit::Held(reason));
        }
        assert_eq!(a.tree(), [].into());
        let changes = a.add_members(writers(2));
        assert_eq!(changes.ops, ops);
        assert_eq!(a.digest(), b.state.digest());
    }

    /// A device can no longer write after `last`: it was removed, or the owner made it a reader.
    type Stop = fn(&mut MemberSet, DeviceId, Option<Tip>);
    const STOPS: [Stop; 2] = [MemberSet::remove, |members, device, last| {
        members.bind(device, member(1, Role::Reader(last)));
    }];

    /// Its ops are taken but do not count. The owner may have made it a reader after it had written
    /// and someone had built on that.
    #[test]
    fn readers_cannot_write() {
        let mut members = writers(1);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        let reader = Device::new(1, &members);
        let refused = reader.draft(put("a.md", "1"), &[]);
        assert_eq!(refused, Err(DraftError::NotAWriter));

        // It thinks that it may.
        let op = Device::new(1, &writers(2)).write(put("a.md", "1"));
        let mut a = Device::new(0, &members);
        applied(a.state.admit(op));
        assert_eq!(a.files(&["1"]), []);
        assert!(!a.state.history(&path("a.md"))[0].counts);
    }

    #[test]
    fn later_ops_do_not_count() {
        for stop in STOPS {
            let mut b = Device::new(1, &writers(2));
            let ops = ["1", "2", "3"].map(|text| b.write(put("a.md", text)));
            let mut members = writers(2);
            stop(&mut members, b.key.id(), Some(tip(&ops[1])));

            let mut after = Device::new(0, &writers(2));
            after.take(&ops);
            let changes = after.state.add_members(members.clone());
            assert_eq!(changes.paths, [path("a.md")].into());
            let mut before = Device::new(0, &members);
            before.take(&ops);

            for a in [&after, &before] {
                let files = a.files(&["1", "2", "3"]);
                assert_eq!(files, [("a.md".into(), "2".into())]);
                // Kept, but marked.
                let history = a.state.history(&path("a.md"));
                let counts: Vec<_> = history.iter().map(|entry| entry.counts).collect();
                assert_eq!(counts, [false, true, true]);
            }
            assert_eq!(after.state.digest(), before.state.digest());

            b.state.add_members(members);
            let refused = b.draft(put("a.md", "4"), &[]);
            assert_eq!(refused, Err(DraftError::NotAWriter));
        }
    }

    /// Bindings come from several places, so a set may not have all that the folder knows.
    #[test]
    fn an_old_set_does_not_bring_a_device_back() {
        for stop in STOPS {
            let mut b = Device::new(1, &writers(2));
            let op = b.write(put("a.md", "1"));
            let mut members = writers(2);
            stop(&mut members, b.key.id(), None);
            let mut a = state(&members);
            applied(a.admit(op));
            let before = a.digest();
            assert_eq!(a.add_members(writers(2)), Changes::default());
            assert_eq!((a.digest(), a.members()), (before, &members));
        }
    }

    /// `a` had seen the late op and built on it, so its content is part of what counts.
    #[test]
    fn building_on_a_late_op_keeps_it() {
        let (mut a, mut b) = (Device::new(0, &writers(2)), Device::new(1, &writers(2)));
        let early = b.write(put("a.md", "1"));
        let late = b.write(put("a.md", "2"));
        a.take([&early, &late]);
        let built = a.write(put("a.md", "3"));
        let mut members = writers(2);
        members.remove(b.key.id(), Some(tip(&early)));

        for order in orders(4) {
            let mut c = Device::new(0, &writers(2));
            for i in order {
                match [&early, &late, &built].get(i) {
                    Some(op) => c.take([*op]),
                    None => drop(c.state.add_members(members.clone())),
                }
            }
            // One head: the first version is not shown next to the one that replaced it.
            assert_eq!(c.files(&["1", "2", "3"]), [("a.md".into(), "3".into())]);
        }
    }

    /// A device known only from an invitation that does not count: its ops are taken, so that an
    /// op that builds on them comes too, and none of them count until the device is bound
    /// (OPEN-QUESTIONS Q47).
    #[test]
    fn a_void_devices_ops_are_taken_and_count_once_it_is_bound() {
        let (mut a, mut b) = (Device::new(0, &writers(2)), Device::new(1, &writers(2)));
        let by_b = [b.write(put("a.md", "1")), b.write(put("c.md", "3"))];
        a.take(&by_b);
        let built = a.write(put("a.md", "2"));
        let mut void = writers(1);
        void.void(b.key.id());
        let mut c = Device::new(2, &void);
        for op in by_b.iter().chain([&built]) {
            applied(c.state.admit(op.clone()));
        }
        let counts = |c: &Device| {
            let history = c.state.history(&path("a.md"));
            history.iter().map(|entry| entry.counts).collect::<Vec<_>>()
        };
        assert_eq!(counts(&c), [true, false]);
        assert_eq!(c.files(&["1", "2", "3"]), [("a.md".into(), "2".into())]);
        let changes = c.state.add_members(writers(2));
        assert_eq!(changes.paths, [path("a.md"), path("c.md")].into());
        assert_eq!(counts(&c), [true, true]);
        assert_eq!(c.files(&["1", "2", "3"]), a.files(&["1", "2", "3"]));
    }

    #[test]
    fn a_device_can_lose_all_its_ops() {
        let mut b = Device::new(1, &writers(2));
        let op = b.write(put("a.md", "1"));
        let mut members = writers(2);
        members.remove(b.key.id(), None);
        b.state.add_members(members);
        assert_eq!(b.state.tree(), [].into());
        assert!(b.state.op(&op.id()).is_some());
    }

    /// The log forked, and the removal says which branch counts. Until the op that it names is
    /// here, we cannot tell.
    #[test]
    fn a_removal_picks_a_branch_of_a_forked_log() {
        let mut b = Device::new(1, &writers(2));
        let first = b.write(put("a.md", "1"));
        let mut twin = Device::new(1, &writers(2));
        twin.take([&first]);
        let good = [b.write(put("b.md", "g")), b.write(put("b.md", "good"))];
        let bad = [twin.write(put("c.md", "b")), twin.write(put("c.md", "bad"))];
        let mut members = writers(2);
        members.remove(b.key.id(), Some(tip(&good[1])));

        let ops = [&first, &good[0], &good[1], &bad[0], &bad[1]];
        let mut digests = BTreeSet::new();
        for order in orders(6) {
            let mut c = Device::new(0, &writers(2));
            for i in order {
                match ops.get(i) {
                    Some(op) => c.take([*op]),
                    None => drop(c.state.add_members(members.clone())),
                }
            }
            let files = c.files(&["1", "good"]);
            let expected = [("a.md", "1"), ("b.md", "good")];
            assert_eq!(files, expected.map(|(a, b)| (a.to_owned(), b.to_owned())));
            digests.insert(c.state.digest());
        }
        assert_eq!(digests.len(), 1);
    }

    /// Both did the same merge, and the removed device did so at a later lamport time. That must not
    /// help the merge to win.
    #[test]
    fn an_op_that_does_not_count_wins_no_conflict() {
        let members = writers(3);
        let mut devices = [0, 1, 2].map(|n| Device::new(n, &members));
        let forks = devices
            .each_mut()
            .map(|d| d.write(put("a.md", &d.n.to_string())));
        let [a, removed, c] = &mut devices;
        a.take(&forks[..2]);
        removed.take(&forks[..2]);
        let mut ops = vec![a.write(merge("a.md", "same"))];
        ops.extend(["x", "y", "z"].map(|at| removed.write(put(at, "1"))));
        ops.push(removed.write(merge("a.md", "same")));
        ops.extend([c.write(put("a.md", "3")), c.write(put("a.md", "other"))]);

        a.take(&forks);
        a.take(&ops);
        let winner = |d: &Device| d.state.heads(&path("a.md"))[0].content.unwrap();
        assert_eq!(winner(a), content("same"));
        let mut members = members.clone();
        members.remove(key(1).id(), Some(tip(&forks[1])));
        a.state.add_members(members);
        assert_eq!(a.state.heads(&path("a.md")).len(), 2);
        assert_eq!(winner(a), content("other"));
    }

    /// A removal that names an op of someone else. It must not break the state.
    #[test]
    fn a_removal_that_makes_no_sense() {
        let (mut a, mut b) = (Device::new(0, &writers(2)), Device::new(1, &writers(2)));
        let ops = [b.write(put("b.md", "1")), a.write(put("a.md", "1"))];
        let mut members = writers(2);
        members.remove(b.key.id(), Some(tip(&ops[1])));
        let mut digests = orders(3).into_iter().map(|order| {
            let mut c = state(&writers(2));
            for i in order {
                match ops.get(i) {
                    Some(op) => drop(c.admit(op.clone())),
                    None => drop(c.add_members(members.clone())),
                }
            }
            c.digest()
        });
        let first = digests.next().unwrap();
        assert!(digests.all(|digest| digest == first));
    }

    /// The set of members can grow, so a wrong name is marked and not refused.
    #[test]
    fn a_claimed_name_is_marked() {
        let mut a = Device::new(0, &writers(1));
        a.write(put("a.md", "1"));
        a.n = 7;
        a.write(put("a.md", "2"));
        let history = a.state.history(&path("a.md"));
        let claims: Vec<_> = history
            .iter()
            .map(|entry| (entry.op.author.agent.as_str(), entry.verified))
            .collect();
        assert_eq!(claims, [("agent7", false), ("agent0", true)]);
    }
}

/// Decision D8 in docs/PLAN.md.
mod restored_backup {
    use super::*;

    #[test]
    fn a_device_gets_its_own_ops_back_and_goes_on() {
        let mut a = Device::new(0, &writers(1));
        let ops = ["1", "2", "3"].map(|text| a.write(put("a.md", text)));

        let mut restored = Device::new(0, &writers(1));
        restored.take(&ops[..1]);
        restored.take(&ops);
        let next = restored.write(put("a.md", "4"));
        assert_eq!(next.header().unwrap().seq, 4);
        a.take([&next]);
        assert_eq!(a.state.frontier()[&a.key.id()].len(), 1);
        assert_eq!(a.state.digest(), restored.state.digest());
    }

    /// It can see that its log is longer than what it has. To write now would fork it.
    #[test]
    fn a_device_waits_for_its_own_ops() {
        let mut a = Device::new(0, &writers(1));
        let ops = ["1", "2", "3"].map(|text| a.write(put("a.md", text)));
        let mut restored = Device::new(0, &writers(1));
        restored.take([&ops[0], &ops[2]]);
        let refused = restored.draft(put("a.md", "4"), &[]);
        assert_eq!(refused, Err(DraftError::Behind));
        restored.take([&ops[1]]);
        restored.write(put("a.md", "4"));
    }

    /// Its later op came, and there was no room to keep it or no program to read it.
    #[test]
    fn a_device_remembers_that_its_op_was_dropped() {
        let mut a = Device::new(1, &writers(2));
        let ops = ["1", "2", "3"].map(|text| a.write(put("a.md", text)));
        let mut newer = a.draft(put("a.md", "4"), &[]).unwrap();
        newer.v = 2;
        let newer = a.key.sign(&newer);

        let mut full = Device::new(1, &writers(2));
        let mut owner = Device::new(0, &writers(2));
        owner.write(put("b.md", "not sent"));
        for i in 0..MAX_HELD {
            let op = owner.write_on(put("b.md", &i.to_string()), &[]);
            assert!(matches!(full.state.admit(op), Admit::Held(_)));
        }
        full.take([&ops[0]]);
        let dropped = Admit::Dropped(DropReason::QueueFull);
        assert_eq!(full.state.admit(ops[2].clone()), dropped);
        let refused = full.draft(put("a.md", "x"), &[]);
        assert_eq!(refused, Err(DraftError::Behind));
        // Now it comes again, after the one that was missing.
        full.take(&ops[1..]);
        full.write(put("a.md", "4"));

        let mut old = Device::new(1, &writers(2));
        old.take(&ops);
        let dropped = Admit::Dropped(DropReason::Newer(2));
        assert_eq!(old.state.admit(newer), dropped);
        let refused = old.draft(put("a.md", "x"), &[]);
        assert_eq!(refused, Err(DraftError::Behind));
    }

    /// A device has one key for all its folders. What it wrote in another one is no news here.
    #[test]
    fn a_newer_op_for_another_folder_changes_nothing() {
        let mut a = Device::new(0, &writers(1));
        let mut op = a.draft(put("a.md", "1"), &[]).unwrap();
        op.v = 2;
        op.folder = FolderId(Hash::of(b"other"));
        let refused = a.state.admit(a.key.sign(&op));
        assert_eq!(refused, Admit::Invalid(OpError::OtherFolder));
        a.write(put("a.md", "1"));
    }

    #[test]
    fn if_the_log_forks_both_branches_stay() {
        let mut a = Device::new(0, &writers(1));
        let first = a.write(put("a.md", "1"));
        let before = a.write(put("a.md", "before"));
        let mut restored = Device::new(0, &writers(1));
        restored.take([&first]);
        let after = restored.write(put("a.md", "after"));

        let ops = [first, before, after];
        for order in orders(3) {
            let mut b = Device::new(0, &writers(1));
            order.iter().for_each(|&i| b.take([&ops[i]]));
            let mut tips = [tip(&ops[1]), tip(&ops[2])];
            tips.sort();
            assert_eq!(b.state.frontier()[&b.key.id()], tips);
            assert_eq!(b.state.heads(&path("a.md")).len(), 2);
            let refused = b.draft(put("a.md", "next"), &[]);
            assert_eq!(refused, Err(DraftError::Forked));
        }
    }
}

/// Ops by a device that is not bound.
fn strangers_ops(count: usize) -> Vec<SignedOp> {
    let mut stranger = Device::new(1, &writers(2));
    (0..count)
        .map(|i| stranger.write_on(put(&i.to_string(), "x"), &[]))
        .collect()
}

#[test]
fn the_queue_is_bounded() {
    let mut a = Device::new(0, &writers(1));
    let first = a.write(put("a.md", "0"));
    let ops: Vec<_> = (0..=MAX_HELD)
        .map(|i| a.write(put("a.md", &i.to_string())))
        .collect();
    let (one_too_many, ops) = ops.split_last().unwrap();

    let mut b = state(&writers(1));
    for op in ops {
        assert!(matches!(b.admit(op.clone()), Admit::Held(_)));
    }
    let full = Admit::Dropped(DropReason::QueueFull);
    assert_eq!(b.admit(one_too_many.clone()), full);
    // It still knows the ones that wait.
    assert!(matches!(b.admit(ops[7].clone()), Admit::Held(_)));
    assert_eq!(b.held(), MAX_HELD);

    // Ops that fit do not need the queue.
    assert_eq!(applied(b.admit(first)).ops.len(), 1 + MAX_HELD);
    applied(b.admit(one_too_many.clone()));
    assert_eq!(b.digest(), a.state.digest());
}

/// Anyone can make keys, and a member can pass on what they sign. That must not fill the queue for
/// the members.
#[test]
fn strangers_get_a_part_of_the_queue() {
    let mut a = state(&writers(1));
    let mut ops = strangers_ops(MAX_STRANGERS + 1);
    let one_too_many = ops.pop().unwrap();
    for op in &ops {
        assert!(matches!(a.admit(op.clone()), Admit::Held(_)));
    }
    let full = Admit::Dropped(DropReason::QueueFull);
    assert_eq!(a.admit(one_too_many.clone()), full);
    assert!(matches!(a.admit(ops[7].clone()), Admit::Held(_)));

    let mut owner = Device::new(0, &writers(1));
    let by_owner = [owner.write(put("a.md", "1")), owner.write(put("a.md", "2"))];
    assert!(matches!(a.admit(by_owner[1].clone()), Admit::Held(_)));
    assert_eq!(a.held(), MAX_STRANGERS + 1);

    assert_eq!(a.add_members(writers(2)).ops, ops);
    applied(a.admit(one_too_many));
}

/// One peer that sends ops which fit nowhere must not take the room of the others.
#[test]
fn each_peer_gets_a_part_of_the_queue() {
    let mut writer = Device::new(1, &writers(3));
    writer.write(put("a.md", "not sent"));
    let ops: Vec<_> = (0..=MAX_HELD_PER_PEER)
        .map(|i| writer.write(put("a.md", &i.to_string())))
        .collect();
    let (one_too_many, ops) = ops.split_last().unwrap();
    let [greedy, other] = [1, 2].map(|n| key(n).id());

    let mut a = state(&writers(3));
    for op in ops {
        assert!(matches!(a.admit_from(greedy, op.clone()), Admit::Held(_)));
    }
    let full = Admit::Dropped(DropReason::QueueFull);
    assert_eq!(a.admit_from(greedy, one_too_many.clone()), full);
    // It still knows the ones that wait.
    assert!(matches!(
        a.admit_from(greedy, ops[7].clone()),
        Admit::Held(_)
    ));
    assert!(matches!(
        a.admit_from(other, one_too_many.clone()),
        Admit::Held(_)
    ));
}

/// What a peer lacks, worked out from the last ops that it has.
mod lacking {
    use super::*;

    fn tips(ops: &[&SignedOp]) -> Vec<Tip> {
        ops.iter().map(|op| tip(op)).collect()
    }

    fn ids(ops: &[&SignedOp]) -> Option<Vec<OpId>> {
        let mut ids: Vec<_> = ops.iter().map(|op| op.id()).collect();
        ids.sort();
        Some(ids)
    }

    fn lacking(state: &FolderState, theirs: &[&SignedOp]) -> Option<Vec<OpId>> {
        let mut ids = state.lacking(key(0).id(), &tips(theirs))?;
        ids.sort();
        Some(ids)
    }

    #[test]
    fn a_log_that_goes_on_from_theirs() {
        let mut a = Device::new(0, &writers(1));
        let ops = ["1", "2", "3"].map(|text| a.write(put("a.md", text)));
        let [one, two, three] = &ops;
        assert_eq!(lacking(&a.state, &[]), ids(&[one, two, three]));
        assert_eq!(lacking(&a.state, &[one]), ids(&[two, three]));
        assert_eq!(lacking(&a.state, &[three]), ids(&[]));
        assert_eq!(a.state.lacking(key(1).id(), &[]), Some(vec![]));
    }

    /// Either their log goes on from ours, or it has forked. They can tell, and will send their ops.
    #[test]
    fn a_peer_that_is_ahead() {
        let mut a = Device::new(0, &writers(1));
        let ops = ["1", "2", "3"].map(|text| a.write(put("a.md", text)));
        let mut behind = Device::new(0, &writers(1));
        assert_eq!(lacking(&behind.state, &[&ops[0]]), None);
        behind.take(&ops[..2]);
        assert_eq!(lacking(&behind.state, &[&ops[2]]), None);
        behind.take(&ops[2..]);
        assert_eq!(lacking(&behind.state, &[&ops[2]]), ids(&[]));
    }

    #[test]
    fn a_fork() {
        let mut a = Device::new(0, &writers(1));
        let first = a.write(put("a.md", "1"));
        let mut b = Device::new(0, &writers(1));
        b.take([&first]);
        let by_a = ["2", "3"].map(|text| a.write(put("a.md", text)));
        let by_b = b.write(put("a.md", "x"));

        // B has op number 2, and A has another op with that number. So A knows, and sends its log.
        assert_eq!(
            lacking(&a.state, &[&by_b]),
            ids(&[&first, &by_a[0], &by_a[1]])
        );
        // B cannot know yet. When it has the ops of A, it can.
        assert_eq!(lacking(&b.state, &[&by_a[1]]), None);
        b.take(&by_a);
        assert_eq!(lacking(&b.state, &[&by_a[1]]), ids(&[&first, &by_b]));
        assert_eq!(lacking(&b.state, &[&by_b, &by_a[1]]), ids(&[]));
    }

    /// Both logs have forked, and the branches build on each other. Each side has sent all that it
    /// can, and waits for something that only the other one can name.
    #[test]
    fn a_fork_can_be_seen_from_ops_that_wait() {
        let mut a = Device::new(0, &writers(2));
        let first = a.write(put("a.md", "1"));
        let mut b = Device::new(0, &writers(2));
        b.take([&first]);
        let by_b = b.write(put("a.md", "x"));
        let mut other = Device::new(1, &writers(2));
        let unknown = other.write(put("a.md", "not sent"));
        a.take([&unknown]);
        let by_a = ["2", "3"].map(|text| a.write(put("a.md", text)));

        assert_eq!(lacking(&b.state, &[&by_a[1]]), None);
        b.take(&by_a);
        assert_eq!(b.state.held(), 2);
        assert_eq!(lacking(&b.state, &[&by_a[1]]), ids(&[&by_b]));
    }
}

/// A device that may not write any more could still fill our disk.
mod late_ops {
    use super::*;

    /// Device 1 has written `ops`, the last of which does not count, and device 2 has built on them.
    struct Late {
        a: FolderState,
        ops: [SignedOp; 2],
        by_other: SignedOp,
    }

    fn late() -> Late {
        let mut device = Device::new(1, &writers(3));
        let ops = ["1", "2"].map(|text| device.write(put("a.md", text)));
        let mut other = Device::new(2, &writers(3));
        other.take(&ops);
        let by_other = other.write(put("a.md", "3"));
        let mut members = writers(3);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        Late {
            a: state(&members),
            ops,
            by_other,
        }
    }

    #[test]
    fn from_the_device_itself_are_set_aside() {
        let Late { mut a, ops, .. } = late();
        let is_late = Admit::Held(HeldReason::Late(key(1).id()));
        assert_eq!(a.admit_from(key(1).id(), ops[0].clone()), is_late);
        // Someone else took it when it was in time, as far as they knew.
        assert_eq!(
            applied(a.admit_from(key(2).id(), ops[0].clone())).ops,
            ops[..1]
        );
        assert_eq!(a.held(), 0);
    }

    /// What it wrote in time counts, and nobody else may have it yet.
    #[test]
    fn are_those_after_the_last_one_that_counts() {
        let mut device = Device::new(1, &writers(2));
        let ops = ["1", "2", "3"].map(|text| device.write(put("a.md", text)));
        let mut members = writers(2);
        members.bind(key(1).id(), member(1, Role::Reader(Some(tip(&ops[1])))));
        let mut a = state(&members);
        for op in &ops[..2] {
            applied(a.admit_from(key(1).id(), op.clone()));
        }
        let is_late = Admit::Held(HeldReason::Late(key(1).id()));
        assert_eq!(a.admit_from(key(1).id(), ops[2].clone()), is_late);
    }

    /// Only one branch counts. A device could make any number of others.
    #[test]
    fn are_those_on_another_branch() {
        let mut device = Device::new(1, &writers(2));
        let first = device.write(put("a.md", "1"));
        let mut branches = ["x", "y"].map(|text| {
            let mut restored = Device::new(1, &writers(2));
            restored.take([&first]);
            [(); 3].map(|()| restored.write(put("a.md", text)))
        });
        branches.sort_by_key(|ops| tip(&ops[2]));
        let [counts, other] = branches;
        let reader = |last| {
            let mut members = writers(2);
            members.bind(key(1).id(), member(1, Role::Reader(Some(last))));
            members
        };

        let mut a = state(&reader(tip(&counts[2])));
        let ops = [&first].into_iter().chain(&other).chain(&counts);
        for op in ops.clone() {
            a.admit_from(key(1).id(), op.clone());
        }
        for op in &counts {
            assert!(a.op(&op.id()).is_some());
        }
        assert_eq!(a.heads(&path("a.md")).len(), 1);

        // It heard of another last op before.
        let mut b = state(&reader(tip(&other[2])));
        for op in ops {
            b.admit_from(key(1).id(), op.clone());
        }
        assert!(b.op(&counts[2].id()).is_none());
        let stored = b.add_members(reader(tip(&counts[2]))).ops;
        assert_eq!(stored, counts);
        assert_eq!(b.heads(&path("a.md")), a.heads(&path("a.md")));
    }

    /// The device can be the only one left that has the op of another one.
    #[test]
    fn are_taken_when_another_op_builds_on_them() {
        for order in orders(3) {
            let Late {
                mut a,
                ops,
                by_other,
            } = late();
            let all = [&ops[0], &ops[1], &by_other];
            let mut stored = Vec::new();
            for i in order {
                let admit = a.admit_from(key(1).id(), all[i].clone());
                if let Admit::Applied(changes) = admit {
                    stored.extend(changes.ops);
                }
            }
            assert_eq!(stored, all.map(Clone::clone));
            assert_eq!(a.held(), 0);
        }
    }

    /// When a later one is needed, so are those before it. But the device must not be able to make us
    /// store any number of branches that way.
    #[test]
    fn are_taken_once_for_each_place_in_the_log() {
        let mut device = Device::new(1, &writers(3));
        let ops = ["1", "2", "3"].map(|text| device.write(put("a.md", text)));
        let mut other = Device::new(2, &writers(3));
        other.take(&ops);
        let by_other = other.write(put("a.md", "4"));
        let mut members = writers(3);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        let mut a = state(&members);
        let late = Admit::Held(HeldReason::Late(key(1).id()));
        let forged = ["x", "y"].map(|text| Device::new(1, &writers(3)).write(put("a.md", text)));
        assert_eq!(a.admit_from(key(1).id(), forged[0].clone()), late);
        for op in [&by_other, &ops[2]] {
            let admit = a.admit_from(key(1).id(), op.clone());
            assert!(matches!(admit, Admit::Held(HeldReason::Missing(_))));
        }
        // We cannot tell yet that this is not the right one.
        applied(a.admit_from(key(1).id(), forged[0].clone()));
        assert_eq!(a.admit_from(key(1).id(), forged[1].clone()), late);
        // And the right ones still find their way, also if another one took the place.
        assert_eq!(a.admit_from(key(1).id(), ops[0].clone()), late);
        let stored = applied(a.admit_from(key(1).id(), ops[1].clone())).ops;
        assert_eq!(stored, [&ops[..], &[by_other]].concat());
        assert_eq!(a.held(), 1, "the other one that was forged");
    }

    /// They are only needed if another op builds on them, so they leave the queue first.
    #[test]
    fn give_way_when_the_queue_is_full() {
        let mut device = Device::new(1, &writers(3));
        let ops: Vec<_> = (0..MAX_HELD_PER_PEER)
            .map(|i| device.write(put("a.md", &i.to_string())))
            .collect();
        let mut other = Device::new(2, &writers(3));
        let first = other.write(put("b.md", "1"));
        let next = [2, 3].map(|i| other.write(put("b.md", &i.to_string())));
        let mut members = writers(3);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        let mut a = state(&members);
        for op in &ops {
            let admit = a.admit_from(key(1).id(), op.clone());
            assert!(matches!(admit, Admit::Held(HeldReason::Late(_))));
        }
        for op in next {
            let admit = a.admit_from(key(1).id(), op);
            assert!(matches!(admit, Admit::Held(HeldReason::Missing(_))));
        }
        assert_eq!(a.held(), MAX_HELD_PER_PEER);
        // Two had to go, so the peer should send again what we lack.
        assert_eq!(a.ask_again(), [key(1).id()].into());
        assert_eq!(a.ask_again(), [].into());
        for op in &ops[MAX_HELD_PER_PEER - 2..] {
            let full = Admit::Dropped(DropReason::QueueFull);
            assert_eq!(a.admit_from(key(1).id(), op.clone()), full);
        }
        // Nothing has changed, so it would be the same again.
        assert_eq!(a.ask_again(), [].into());
        assert_eq!(applied(a.admit_from(key(1).id(), first)).ops.len(), 3);
        assert_eq!(a.ask_again(), [key(1).id()].into());
    }

    /// One of the ops that it builds on is still missing. The other one is needed all the same.
    #[test]
    fn are_stored_even_if_the_other_op_still_waits() {
        let mut device = Device::new(1, &writers(4));
        let late = device.write(put("a.md", "1"));
        let mut third = Device::new(3, &writers(4));
        let missing = third.write(put("a.md", "2"));
        let mut other = Device::new(2, &writers(4));
        other.take([&late, &missing]);
        let op = other.write(merge("a.md", "3"));
        let mut members = writers(4);
        members.bind(key(1).id(), member(1, Role::Reader(None)));

        let mut a = state(&members);
        let mut stored = Vec::new();
        for op in [&late, &op, &missing] {
            if let Admit::Applied(changes) = a.admit_from(key(1).id(), op.clone()) {
                stored.extend(changes.ops);
            }
        }
        assert_eq!(a.held(), 0);
        assert_eq!(stored.len(), 3);
        let mut again = state(&members);
        stored
            .into_iter()
            .for_each(|op| drop(applied(again.admit(op))));
        assert_eq!(again.digest(), a.digest());
    }
}

/// Ops are kept in memory as they were read. What is sent has to be what was signed.
#[test]
fn an_op_comes_out_as_it_went_in() {
    let mut a = Device::new(0, &writers(1));
    let ops = [a.write(put("a.md", "1")), a.write(delete("a.md"))];
    for op in ops {
        assert_eq!(a.state.signed(&op.id()), Some(op));
    }
    assert_eq!(a.state.signed(&OpId(Hash::of(b"x"))), None);
}

#[test]
fn a_newer_format_is_not_kept() {
    let mut a = Device::new(0, &writers(1));
    let mut op = a.draft(put("a.md", "1"), &[]).unwrap();
    op.v = 2;
    let newer = a.state.admit(a.key.sign(&op));
    assert_eq!(newer, Admit::Dropped(DropReason::Newer(2)));
    assert_eq!(a.state.held(), 0);
}

#[test]
fn drafts_say_what_is_wrong() {
    let a = Device::new(0, &writers(1));
    let unknown = VersionId(Hash::of(b"?"));
    let refused = a.draft(put("a.md", "1"), &[unknown]);
    assert_eq!(refused, Err(DraftError::UnknownVersion(unknown)));
    let restore = OpKind::Restore {
        path: path("a.md"),
        of: OpId(Hash::of(b"?")),
        content: content("1"),
    };
    let refused = a.draft(restore, &[]);
    assert_eq!(refused, Err(DraftError::Op(OpError::BadRestore)));
}

#[test]
fn merge_bases() {
    let members = writers(2);
    let (mut a, mut b) = (Device::new(0, &members), Device::new(1, &members));
    let head = |d: &Device| d.state.heads(&path("a.md"))[0].id;

    let root = a.write(put("a.md", "root"));
    let root_id = head(&a);
    b.take([&root]);
    let (x, y) = (a.write(put("a.md", "x")), b.write(put("a.md", "y")));
    let (x_id, y_id) = (head(&a), head(&b));
    a.take([&y]);
    b.take([&x]);
    // Both saw both, and each settled it in its own way. Now `x` and `y` are equally near.
    let (p, q) = (a.write(put("a.md", "p")), b.write(put("a.md", "q")));
    let (p_id, q_id) = (head(&a), head(&b));
    a.take([&q]);
    b.take([&p]);
    let alone = a.write_on(put("a.md", "alone"), &[]);
    b.take([&alone]);
    let alone_id = *a
        .state
        .heads(&path("a.md"))
        .iter()
        .find(|v| v.depth == 1)
        .map(|v| &v.id)
        .unwrap();

    for state in [&a.state, &b.state] {
        assert_eq!(state.merge_base(&x_id, &y_id), Some(root_id));
        assert_eq!(state.merge_base(&p_id, &q_id), Some(x_id.max(y_id)));
        assert_eq!(state.merge_base(&q_id, &p_id), Some(x_id.max(y_id)));
        assert_eq!(state.merge_base(&root_id, &p_id), Some(root_id));
        assert_eq!(state.merge_base(&p_id, &p_id), Some(p_id));
        assert_eq!(state.merge_base(&p_id, &alone_id), None);
    }
}

#[test]
fn history_follows_a_file_through_moves() {
    let mut a = Device::new(0, &writers(1));
    let ops = [
        a.write(put("draft.md", "1")),
        a.write(rename("draft.md", "notes.md", "1")),
        a.write(put("notes.md", "2")),
    ];
    // A new file under the old name is another story.
    a.write(put("draft.md", "other"));

    let history = a.state.history(&path("notes.md"));
    let ids: Vec<_> = history.iter().map(|entry| entry.id).collect();
    assert_eq!(ids, [ops[2].id(), ops[1].id(), ops[0].id()]);
    assert_eq!(history[2].version.path, path("draft.md"));
    // One op's entry is the same without the walk, a move's at the path it went to.
    for entry in &history {
        let alone = a.state.entry(&entry.id).unwrap();
        assert_eq!(
            (alone.id, alone.version.id, alone.verified, alone.counts),
            (entry.id, entry.version.id, entry.verified, entry.counts)
        );
    }
    assert_eq!(
        a.state.entry(&ops[1].id()).unwrap().version.path,
        path("notes.md")
    );
    let texts = ["1", "2", "other"];
    let expected = [("draft.md", "other"), ("notes.md", "2")];
    assert_eq!(
        a.files(&texts),
        expected.map(|(a, b)| (a.to_owned(), b.to_owned()))
    );

    // Bring back the first version, from before the move.
    let restore = OpKind::Restore {
        path: path("notes.md"),
        of: ops[0].id(),
        content: content("1"),
    };
    a.write(restore);
    assert_eq!(a.files(&texts)[1], ("notes.md".into(), "1".into()));
}

#[test]
fn a_move_is_one_change_also_when_moved_back() {
    let members = writers(2);
    let (mut a, mut b) = (Device::new(0, &members), Device::new(1, &members));
    let ops = [
        a.write(put("a.md", "1")),
        a.write(rename("a.md", "b.md", "1")),
        a.write(rename("b.md", "a.md", "1")),
    ];
    for op in &ops {
        let changes = applied(b.state.admit(op.clone()));
        assert_eq!(b.state.tree().len(), 1, "after {:?}", changes.paths);
    }
    assert_eq!(b.files(&["1"]), [("a.md".into(), "1".into())]);
    assert_eq!(b.state.heads(&path("b.md"))[0].content, None);
}

const PATHS: [&str; 5] = ["a.md", "A.md", "dir", "dir/a", "Dir/A/b"];

/// One write, by numbers that the test picks.
#[derive(Clone, Debug)]
struct Step {
    device: usize,
    action: u8,
    at: usize,
    to: usize,
    text: u8,
    /// A bit for each head that the writer saw.
    saw: u8,
    /// A bit for each device that hears of the write at once.
    heard: u8,
}

fn step() -> impl Strategy<Value = Step> {
    let places = (0..3usize, 0..5usize, 0..5usize);
    let rest = (0..8u8, 0..4u8, any::<u8>(), any::<u8>(), any::<u8>());
    (places, rest).prop_map(
        |((device, at, to), (action, text, saw, more, heard))| Step {
            device,
            action,
            at,
            to,
            text,
            // Most heads, most of the time.
            saw: saw | more,
            heard,
        },
    )
}

/// Runs the steps on three devices that hear of only some of each other's ops. Returns the ops.
fn run(steps: &[Step]) -> Vec<SignedOp> {
    let mut devices = [0, 1, 2].map(|n| Device::new(n, &writers(3)));
    let mut ops = Vec::new();
    for step in steps {
        let (at, to, text) = (PATHS[step.at], PATHS[step.to], step.text.to_string());
        let device = &mut devices[step.device];
        let history = device.state.history(&path(at));
        let oldest = history
            .last()
            .map(|entry| (entry.id, entry.op.kind.content()));
        let kind = match (step.action, oldest) {
            (0, _) => delete(at),
            (1, _) if at != to => rename(at, to, &text),
            (2, Some((of, Some(content)))) => OpKind::Restore {
                path: path(at),
                of,
                content: *content,
            },
            (3 | 4, _) if device.state.heads(&path(at)).len() > 1 => merge(at, &text),
            _ => put(at, &text),
        };
        let is_merge = matches!(kind, OpKind::Merge { .. });
        let heads = kind
            .results()
            .flat_map(|(path, _)| device.state.heads(path));
        let seen = heads
            .enumerate()
            .filter(|(i, _)| is_merge || step.saw >> (i % 8) & 1 == 1);
        let base: Vec<_> = seen
            .map(|(_, head)| head.id)
            .take(Op::MAX_PARENTS)
            .collect();
        let op = device.write_on(kind, &base);
        for (i, device) in devices.iter_mut().enumerate() {
            if step.heard >> i & 1 == 1 {
                device.take([&op]);
            }
        }
        ops.push(op);
    }
    ops
}

/// Works out the heads the slow way, from the definition: the versions that count, without those
/// that another one builds on.
fn check_heads(state: &FolderState) {
    for path in PATHS.map(path) {
        let history = state.history(&path);
        let mut versions = BTreeMap::new();
        let mut counting = BTreeSet::new();
        for entry in history.iter().filter(|entry| entry.version.path == path) {
            versions.insert(entry.version.id, entry.version);
            if entry.counts {
                counting.insert(entry.version.id);
            }
        }
        let mut expected = counting.clone();
        for id in &counting {
            let mut below = versions[id].parents.clone();
            while let Some(id) = below.pop() {
                expected.remove(&id);
                below.extend(&versions[&id].parents);
            }
        }
        let heads: BTreeSet<_> = state.heads(&path).iter().map(|head| head.id).collect();
        assert_eq!(heads, expected, "{path:?}");
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    /// Decision D1: the order does not matter, neither of ops nor of what we learn about members.
    #[test]
    fn any_order_gives_the_same_state(
        steps in prop::collection::vec(step(), 1..20),
        order in any::<u64>(),
        twice in any::<prop::sample::Index>(),
        last in 0..5u64,
        is_removed in any::<bool>(),
    ) {
        let ops = run(&steps);
        let device = key(2).id();
        let is_last = |tip: &Tip| tip.seq == last;
        let by_device = ops.iter().filter(|op| op.header().unwrap().writer == device);
        let last = by_device.map(tip).find(is_last);
        let mut members = writers(3);
        match is_removed {
            true => members.remove(device, last),
            false => members.bind(device, member(2, Role::Reader(last))),
        }

        let mut first = state(&members);
        for op in &ops {
            applied(first.admit(op.clone()));
        }
        check_heads(&first);

        // Shuffled, with one op twice, and with the members on the way.
        let mut shuffled = ops.clone();
        shuffled.push(twice.get(&ops).clone());
        shuffled.sort_by_cached_key(|op| Hash::of(&[&order.to_le_bytes(), &op.sig[..]].concat()));
        let at = order as usize % (shuffled.len() + 1);
        let mut second = FolderState::new(genesis());
        let mut stored = Vec::new();
        for (i, op) in shuffled.iter().enumerate() {
            if i == at / 2 {
                stored.extend(second.add_members(writers(3)).ops);
            }
            if i == at {
                stored.extend(second.add_members(members.clone()).ops);
            }
            if let Admit::Applied(changes) = second.admit(op.clone()) {
                stored.extend(changes.ops);
            }
        }
        stored.extend(second.add_members(members.clone()).ops);
        prop_assert_eq!(second.held(), 0);
        prop_assert_eq!(second.digest(), first.digest());

        // What it said to store can be read back, and nothing has to wait.
        let mut third = state(&members);
        for op in stored {
            applied(third.admit(op));
        }
        prop_assert_eq!(third.digest(), first.digest());
    }

    /// Decision D4: all that nothing has replaced can be seen, and the files fit on any disk.
    #[test]
    fn the_tree_shows_every_head_and_fits_on_disk(
        steps in prop::collection::vec(step(), 1..40),
    ) {
        let mut a = state(&writers(3));
        for op in run(&steps) {
            applied(a.admit(op));
        }
        let tree = a.tree();
        // Each head with content belongs to one file, which has that content.
        let mut shown = Vec::new();
        for versions in tree.values() {
            let versions: Vec<_> = versions.iter().map(|id| a.version(id).unwrap()).collect();
            let first = (&versions[0].path, versions[0].content);
            prop_assert!(versions.iter().all(|v| (&v.path, v.content) == first));
            shown.extend(versions.iter().map(|v| v.id));
        }
        shown.sort();
        let heads = PATHS.map(path);
        let heads = heads.iter().flat_map(|path| a.heads(path));
        let mut heads: Vec<_> = heads.filter(|v| v.content.is_some()).map(|v| v.id).collect();
        heads.sort();
        prop_assert_eq!(shown, heads);
        let names: Vec<_> = tree.keys().map(|name| name.as_str().to_lowercase()).collect();
        for (i, a) in names.iter().enumerate() {
            for b in &names[..i] {
                let clash = a == b || a.starts_with(&format!("{b}/")) || b.starts_with(&format!("{a}/"));
                prop_assert!(!clash, "{} and {}", a, b);
            }
        }
        for name in tree.keys() {
            prop_assert_eq!(&path(name.as_str()), name);
        }
    }
}

/// Purges and retention (spec §4.8).
mod purge {
    use super::*;

    const DAY: i64 = 24 * 3600 * 1000;

    fn purge(at: &str, of: &SignedOp, text: &str) -> OpKind {
        OpKind::Purge {
            path: path(at),
            of: of.id(),
            content: content(text),
        }
    }

    /// Device 0 owns the folder. Both wrote a secret, and then replaced it.
    fn secrets() -> ([Device; 2], [SignedOp; 4]) {
        let members = writers(2);
        let mut devices = [0, 1].map(|n| Device::new(n, &members));
        let [a, b] = &mut devices;
        let ops = [
            a.write(put("a.md", "secret")),
            a.write(put("a.md", "clean")),
            b.write(put("b.md", "secret too")),
            b.write(put("b.md", "clean too")),
        ];
        a.take(&ops);
        b.take(&ops);
        (devices, ops)
    }

    #[test]
    fn only_the_owner_can_purge() {
        let ([a, b], ops) = secrets();
        assert!(a.draft(purge("a.md", &ops[0], "secret"), &[]).is_ok());
        let refused = b.draft(purge("b.md", &ops[2], "secret too"), &[]);
        assert_eq!(refused, Err(DraftError::Op(OpError::NotOwner)));
        // Signed anyway, it is refused by every device.
        let mut op = a.draft(purge("b.md", &ops[2], "secret too"), &[]).unwrap();
        op.writer = b.key.id();
        op.seq = 3;
        op.prev = Some(ops[3].id());
        let mut a = a;
        assert_eq!(
            a.state.admit(b.key.sign(&op)),
            Admit::Invalid(OpError::NotOwner)
        );
    }

    #[test]
    fn a_purge_names_what_the_op_put_and_where() {
        let ([a, _], ops) = secrets();
        for wrong in [
            purge("a.md", &ops[0], "clean"),
            purge("b.md", &ops[0], "secret"),
            purge("a.md", &ops[2], "secret"),
        ] {
            assert_eq!(a.draft(wrong, &[]), Err(DraftError::Op(OpError::BadPurge)));
        }
        // It replaces no version, so it builds on none.
        let heads = heads(&a.state, &put("a.md", ""));
        let refused = a.draft(purge("a.md", &ops[0], "secret"), &heads);
        assert_eq!(refused, Err(DraftError::Op(OpError::BadParents)));
    }

    #[test]
    fn a_purge_changes_no_file_and_its_content_is_not_kept() {
        let ([mut a, mut b], ops) = secrets();
        let before = a.state.tree();
        let purged = a.write(purge("a.md", &ops[0], "secret"));
        assert_eq!(a.state.tree(), before);
        assert!(a.state.is_purged(&content("secret")));
        assert!(!a.state.kept(None).contains(&content("secret")));
        assert!(a.state.kept(None).contains(&content("secret too")));
        // The history keeps both versions, and the tombstone, which points at the first.
        let history = a.state.history(&path("a.md"));
        let ids: Vec<_> = history.iter().map(|entry| entry.id).collect();
        assert_eq!(ids, [purged.id(), ops[1].id(), ops[0].id()]);
        let first = a.state.made(&ops[0].id());
        assert_eq!(a.state.made(&purged.id()), first);
        assert_eq!(a.state.entry(&purged.id()).unwrap().version.id, first);

        // Nobody can write it again, also with the executable bit.
        let again = OpKind::Put {
            path: path("c.md"),
            content: mylla_core::chunk::Content {
                exec: true,
                ..content("secret")
            },
        };
        assert!(b.draft(again.clone(), &[]).is_ok());
        b.take([&purged]);
        assert_eq!(b.draft(again, &[]), Err(DraftError::Purged));
        assert_eq!(a.state.digest(), b.state.digest());
    }

    /// A purge is in the history by its lamport time, as every op: above the version that it purged
    /// and the owner's ops before it, but below other devices' changes that no op of the owner
    /// built on.
    #[test]
    fn a_purge_is_in_the_history_by_its_lamport_time() {
        let ([mut a, mut b], ops) = secrets();
        let theirs = [
            b.write(put("a.md", "theirs")),
            b.write(put("a.md", "theirs again")),
        ];
        a.take(&theirs);
        let purged = a.write(purge("a.md", &ops[0], "secret"));
        let history = a.state.history(&path("a.md"));
        let at = |op: &SignedOp| history.iter().position(|e| e.id == op.id()).unwrap();
        assert_eq!(at(&theirs[1]), 0);
        assert!(at(&theirs[1]) < at(&purged));
        assert!(at(&purged) < at(&ops[1]) && at(&ops[1]) < at(&ops[0]));
    }

    /// The purge may come before the op that it names, as any op that builds on another.
    #[test]
    fn a_purge_waits_for_the_op_that_it_names() {
        let ([mut a, _], ops) = secrets();
        let purged = a.write(purge("a.md", &ops[0], "secret"));
        let mut b = state(&writers(2));
        assert_eq!(
            b.admit(purged.clone()),
            Admit::Held(HeldReason::Missing(ops[1].id()))
        );
        for op in &ops[..2] {
            b.admit(op.clone());
        }
        assert!(b.is_purged(&content("secret")));
    }

    #[test]
    fn content_is_kept_for_heads_and_for_versions_replaced_after_the_cutoff() {
        let mut a = Device::new(0, &writers(1));
        let mut write = |day: i64, kind: OpKind| {
            a.now = NOON + day * DAY;
            a.write(kind)
        };
        write(0, put("a.md", "1"));
        write(10, put("a.md", "2"));
        write(100, put("a.md", "3"));
        write(0, put("old.md", "never replaced"));
        write(20, put("gone.md", "deleted"));
        write(30, delete("gone.md"));
        let kept = |day: Option<i64>| -> BTreeSet<_> {
            let texts = ["1", "2", "3", "never replaced", "deleted"];
            let cutoff = day.map(|day| NOON + day * DAY);
            let kept = a.state.kept(cutoff);
            texts
                .into_iter()
                .filter(|text| kept.contains(&content(text)))
                .collect()
        };
        assert_eq!(
            kept(None),
            ["1", "2", "3", "never replaced", "deleted"].into()
        );
        // Replaced at the cutoff is still kept.
        assert_eq!(
            kept(Some(10)),
            ["1", "2", "3", "never replaced", "deleted"].into()
        );
        assert_eq!(
            kept(Some(11)),
            ["2", "3", "never replaced", "deleted"].into()
        );
        assert_eq!(kept(Some(50)), ["2", "3", "never replaced"].into());
        assert_eq!(kept(Some(1000)), ["3", "never replaced"].into());
    }

    /// A writer whose clock is behind does not make what it replaces go sooner, on any device.
    #[test]
    fn a_clock_that_is_behind_does_not_shorten_retention() {
        let [mut a, mut b] = [0, 1].map(|n| Device::new(n, &writers(2)));
        let first = a.write(put("a.md", "1"));
        b.take([&first]);
        b.now = NOON - 365 * DAY;
        let second = b.write(put("a.md", "2"));
        a.take([&second]);
        for state in [&a.state, &b.state] {
            assert!(state.kept(Some(NOON - 90 * DAY)).contains(&content("1")));
            // It was replaced when it was written, as far as anyone can tell.
            assert!(state.kept(Some(NOON)).contains(&content("1")));
            assert!(!state.kept(Some(NOON + 1)).contains(&content("1")));
        }
    }

    /// The ops of a reader or of a removed device do not count, so they neither say when content
    /// was replaced nor add content to keep.
    #[test]
    fn ops_that_do_not_count_change_nothing_that_is_kept() {
        let mut members = writers(1);
        members.bind(key(1).id(), member(1, Role::Reader(None)));
        let mut a = Device::new(0, &members);
        let first = a.write(put("a.md", "1"));
        // It thinks that it may write, and that it is 1970.
        let mut reader = Device::new(1, &writers(2));
        reader.take([&first]);
        reader.now = 0;
        let real = content("real");
        let wrong = mylla_core::chunk::Content { size: 1, ..real };
        let void = [
            reader.write(put("a.md", "void")),
            reader.write(OpKind::Put {
                path: path("b.md"),
                content: wrong,
            }),
        ];
        a.take(&void);
        a.now = NOON + 60_000;
        a.write(put("a.md", "2"));
        assert!(a.state.kept(Some(a.now - 90 * DAY)).contains(&content("1")));
        let kept = a.state.kept(None);
        assert!(!kept.contains(&content("void")) && !kept.contains(&wrong));
    }

    /// A device that was away for long and changed a file builds on a version that the others
    /// replaced long ago. That version stays, so that the two can be merged against it, while the
    /// op counts.
    #[test]
    fn a_version_that_a_recent_op_builds_on_is_kept() {
        let [mut a, mut b] = [0, 1].map(|n| Device::new(n, &writers(2)));
        let base = a.write(put("a.md", "base"));
        b.take([&base]);
        a.now = NOON + DAY;
        let ours = a.write(put("a.md", "ours"));
        b.now = NOON + 200 * DAY;
        let theirs = b.write(put("a.md", "theirs"));
        a.take([&theirs]);
        b.take([&ours]);
        let cutoff = Some(NOON + 110 * DAY);
        for state in [&a.state, &b.state] {
            assert_eq!(state.heads(&path("a.md")).len(), 2);
            assert!(state.kept(cutoff).contains(&content("base")));
        }
        let mut members = writers(2);
        members.remove(b.key.id(), None);
        a.state.add_members(members);
        assert!(!a.state.kept(cutoff).contains(&content("base")));
    }

    /// The version before a removed device's changes is the one to go back to. An op that does not
    /// count replaced nothing, so the version counts as replaced when an op that counts built on
    /// those changes.
    #[test]
    fn a_version_that_only_void_ops_replaced_goes_with_the_op_on_top() {
        let [mut a, mut b, mut c] = [0, 1, 2].map(|n| Device::new(n, &writers(3)));
        let base = a.write(put("a.md", "base"));
        b.take([&base]);
        b.now = NOON + 200 * DAY;
        let bad = [b.write(put("a.md", "bad")), b.write(put("a.md", "worse"))];
        c.take([&base]);
        c.take(&bad);
        c.now = NOON + 200 * DAY;
        let fixed = c.write(put("a.md", "fixed"));
        a.take(&bad);
        a.take([&fixed]);
        let cutoff = Some(NOON + 110 * DAY);
        assert!(a.state.kept(cutoff).contains(&content("base")));
        let mut members = writers(3);
        members.remove(b.key.id(), None);
        a.state.add_members(members);
        assert_eq!(
            a.state.heads(&path("a.md"))[0].content,
            Some(content("fixed"))
        );
        let kept = a.state.kept(cutoff);
        assert!(kept.contains(&content("base")));
        assert!(!kept.contains(&content("bad")) && !kept.contains(&content("worse")));
        // Once that op is old as well, so is the version.
        let later = a.state.kept(Some(NOON + 201 * DAY));
        assert!(!later.contains(&content("base")));
        assert!(later.contains(&content("fixed")));
    }

    /// The empty file has no bytes to remove, and a purge of it would refuse every empty file from
    /// then on, for good.
    #[test]
    fn the_empty_file_cannot_be_purged() {
        let mut a = Device::new(0, &writers(1));
        let empty = a.write(put("a.md", ""));
        a.write(put("a.md", "text"));
        let refused = a.draft(purge("a.md", &empty, ""), &[]);
        assert_eq!(refused, Err(DraftError::Op(OpError::EmptyPurge)));
        // Signed anyway, it is refused by every device.
        let mut op = a.draft(put("b.md", "b"), &[]).unwrap();
        op.kind = purge("a.md", &empty, "");
        let signed = a.key.sign(&op);
        assert_eq!(a.state.admit(signed), Admit::Invalid(OpError::EmptyPurge));
        assert!(a.draft(put("__init__.py", ""), &[]).is_ok());
    }
}
