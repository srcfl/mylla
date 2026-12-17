//! Which files a folder has on disk when people write at the same time (decision D4).

mod common;

use common::*;
use mylla_core::{
    chunk::Content,
    op::{OpKind, SignedOp},
};

type Writes<'a> = &'a dyn Fn(&mut Device) -> Vec<SignedOp>;

/// Devices write at the same time, and then hear of each other.
fn meet<const N: usize>(writes: [Writes; N]) -> Device {
    let members = writers(N as u32);
    let mut devices = std::array::from_fn::<_, N, _>(|n| Device::new(n as u32, &members));
    let ops: Vec<_> = devices
        .iter_mut()
        .zip(writes)
        .flat_map(|(d, write)| write(d))
        .collect();
    for device in &mut devices {
        device.take(&ops);
        assert_eq!(device.state.held(), 0);
    }
    let [first, others @ ..] = &devices[..] else {
        unreachable!()
    };
    for other in others {
        assert_eq!(other.state.tree(), first.state.tree());
    }
    devices.into_iter().next().unwrap()
}

fn files(device: &Device) -> Vec<(String, String)> {
    device.files(&["one", "two", "three", "base"])
}

fn names(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut names: Vec<_> = expected
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect();
    names.sort();
    names
}

#[test]
fn the_loser_is_a_conflict_copy() {
    // Device 1 wrote twice, so it has the higher lamport time.
    let a = meet([&|d| vec![d.write(put("docs/notes.md", "one"))], &|d| {
        vec![
            d.write(put("docs/notes.md", "base")),
            d.write(put("docs/notes.md", "two")),
        ]
    }]);
    let expected = [
        ("docs/notes.md", "two"),
        ("docs/notes.conflict-agent0-20261214T1200.md", "one"),
    ];
    assert_eq!(files(&a), names(&expected));
}

#[test]
fn a_copy_is_not_in_the_log_and_goes_when_the_conflict_is_settled() {
    let mut a = meet([&|d| vec![d.write(put("a.md", "one"))], &|d| {
        vec![d.write(put("a.md", "two"))]
    }]);
    assert_eq!(a.state.tree().len(), 2);
    for file in a.state.tree().values() {
        assert_eq!(a.state.version(&file[0]).unwrap().path, path("a.md"));
    }
    a.write(put("a.md", "three"));
    assert_eq!(files(&a), names(&[("a.md", "three")]));
}

#[test]
fn an_edit_survives_a_deletion_at_the_same_time() {
    let base = Device::new(0, &writers(2)).write(put("a.md", "base"));
    // The deletion loses.
    let a = meet([
        &|d| vec![d.write(put("a.md", "base")), d.write(delete("a.md"))],
        &|d| {
            d.take([&base]);
            vec![d.write(put("a.md", "base")), d.write(put("a.md", "two"))]
        },
    ]);
    assert_eq!(files(&a), names(&[("a.md", "two")]));
    // The deletion wins.
    let a = meet([
        &|d| {
            let mut ops = vec![d.write(put("a.md", "base"))];
            ops.extend([d.write(put("a.md", "one")), d.write(delete("a.md"))]);
            ops
        },
        &|d| {
            d.take([&base]);
            vec![d.write(put("a.md", "two"))]
        },
    ]);
    assert_eq!(
        files(&a),
        names(&[("a.conflict-agent1-20261214T1200.md", "two")])
    );
}

#[test]
fn the_same_content_is_shown_once() {
    let a = meet([
        &|d| vec![d.write(put("a.md", "base")), d.write(put("a.md", "one"))],
        &|d| vec![d.write(put("a.md", "one"))],
    ]);
    assert_eq!(a.state.heads(&path("a.md")).len(), 2);
    assert_eq!(files(&a), names(&[("a.md", "one")]));

    // The executable bit is a difference.
    let a = meet([&|d| vec![d.write(put("a.sh", "one"))], &|d| {
        let content = Content {
            exec: true,
            ..content("one")
        };
        let path = path("a.sh");
        vec![d.write(OpKind::Put { path, content })]
    }]);
    assert_eq!(a.state.tree().len(), 2);
}

/// Whoever deletes or saves a file has seen all the versions that it shows. If the write left one of
/// them out, that one would come back as a conflict copy.
#[test]
fn a_file_names_all_versions_that_it_shows() {
    let same = || {
        meet([
            &|d| vec![d.write(put("a.md", "one"))],
            &|d| vec![d.write(put("a.md", "one"))],
            &|d| vec![d.write(put("a.md", "base")), d.write(delete("a.md"))],
        ])
    };
    for (kind, left) in [(delete("a.md"), vec![]), (put("a.md", "two"), vec!["two"])] {
        let mut a = same();
        // The deletion won, so the file has the name of a copy.
        let tree = a.state.tree();
        let (name, shown) = tree.first_key_value().unwrap();
        assert!(name.as_str().starts_with("a.conflict-agent"), "{name:?}");
        assert_eq!((tree.len(), shown.len()), (1, 2));
        let heads: Vec<_> = a.state.heads(&path("a.md")).iter().map(|v| v.id).collect();
        assert_eq!(shown[..], heads[1..], "the highest first");
        a.write_on(kind, shown);
        let files = files(&a).into_iter().map(|(_, text)| text);
        assert_eq!(files.collect::<Vec<_>>(), left);
    }
}

/// On a Mac, these are the same file.
#[test]
fn names_that_differ_in_letter_case() {
    let mut a = meet([&|d| vec![d.write(put("Notes.md", "one"))], &|d| {
        vec![
            d.write(put("other.md", "base")),
            d.write(put("notes.md", "two")),
        ]
    }]);
    let expected = [
        ("notes.md", "two"),
        ("Notes.conflict-agent0-20261214T1200.md", "one"),
        ("other.md", "base"),
    ];
    assert_eq!(files(&a), names(&expected));

    // Changing only the case of a name is an ordinary move.
    a.write(delete("Notes.md"));
    a.write(rename("notes.md", "NOTES.md", "two"));
    assert_eq!(
        files(&a),
        names(&[("NOTES.md", "two"), ("other.md", "base")])
    );
}

#[test]
fn a_file_with_the_name_of_a_directory() {
    let mut a = meet([
        &|d| vec![d.write(put("x.md", "base")), d.write(put("Plan", "one"))],
        &|d| vec![d.write(put("plan/a.md", "two"))],
    ]);
    let expected = [
        ("Plan.conflict-agent0-20261214T1200", "one"),
        ("plan/a.md", "two"),
        ("x.md", "base"),
    ];
    assert_eq!(files(&a), names(&expected));
    // When the directory goes, the file gets its name back.
    a.write(delete("plan/a.md"));
    assert_eq!(files(&a), names(&[("Plan", "one"), ("x.md", "base")]));
}

#[test]
fn copies_never_take_the_name_of_another_file() {
    const COPY: &str = "a.conflict-agent0-20261214T1200.md";
    let a = meet([
        // Two versions by the same agent in the same minute, next to a file with that name.
        &|d| {
            vec![
                d.write(put("a.md", "one")),
                d.write_on(put("a.md", "two"), &[]),
            ]
        },
        &|d| {
            let mut ops = vec![d.write(put(COPY, "base"))];
            ops.extend([d.write(put("a.md", "x")), d.write(put("a.md", "three"))]);
            ops
        },
    ]);
    let files = files(&a);
    assert_eq!(files.len(), 4);
    assert!(files.contains(&(COPY.into(), "base".into())));
    assert!(files.contains(&("a.md".into(), "three".into())));
    for text in ["one", "two"] {
        let (name, _) = files.iter().find(|(_, t)| t == text).unwrap();
        assert!(
            name.starts_with("a.conflict-agent0-20261214T1200-"),
            "{name}"
        );
        assert_eq!(name.len(), COPY.len() + 5);
    }
}

/// Two devices do the same, and then one of them goes on. It never saw the other one's write, so it
/// has not replaced it.
mod the_same_write_twice {
    use super::*;

    #[test]
    fn a_new_file() {
        // Device 0 changed its file again.
        let a = meet([
            &|d| vec![d.write(put("a.md", "one")), d.write(put("a.md", "two"))],
            &|d| vec![d.write(put("a.md", "one"))],
        ]);
        let expected = [
            ("a.md", "two"),
            ("a.conflict-agent1-20261214T1200.md", "one"),
        ];
        assert_eq!(files(&a), names(&expected));

        // Device 0 deleted its file, and device 1 has the higher lamport time.
        let a = meet([
            &|d| vec![d.write(put("a.md", "one")), d.write(delete("a.md"))],
            &|d| {
                let mut ops = ["base", "two"].map(|text| d.write(put("x", text))).to_vec();
                ops.push(d.write(put("a.md", "one")));
                ops
            },
        ]);
        assert_eq!(files(&a), names(&[("a.md", "one"), ("x", "two")]));
    }

    #[test]
    fn an_edit() {
        let base = Device::new(0, &writers(2)).write(put("status", "base"));
        let a = meet([
            // There and back again.
            &|d| {
                ["base", "one", "base"]
                    .map(|text| d.write(put("status", text)))
                    .to_vec()
            },
            &|d| {
                d.take([&base]);
                vec![d.write(put("status", "one"))]
            },
        ]);
        let expected = [
            ("status", "base"),
            ("status.conflict-agent1-20261214T1200", "one"),
        ];
        assert_eq!(files(&a), names(&expected));
    }

    /// The file is not at `a.md` any more, so it has to be at `b.md` (decision D7).
    #[test]
    fn a_move() {
        let base = Device::new(0, &writers(2)).write(put("a.md", "one"));
        let a = meet([
            &|d| {
                let ops = [put("a.md", "one"), rename("a.md", "b.md", "one")];
                ops.map(|kind| d.write(kind)).to_vec()
            },
            &|d| {
                d.take([&base]);
                let ops = [put("b.md", "one"), put("b.md", "two"), delete("b.md")];
                ops.map(|kind| d.write(kind)).to_vec()
            },
        ]);
        let expected = [("b.conflict-agent0-20261214T1200.md", "one")];
        assert_eq!(files(&a), names(&expected));
    }

    /// Settling a conflict by hand is a write like any other.
    #[test]
    fn settling_a_conflict() {
        let forks = [0, 1].map(|n| Device::new(n, &writers(2)).write(put("a.md", &n.to_string())));
        let a = meet([
            &|d| {
                d.take(&forks);
                let ops = [put("a.md", "one"), put("a.md", "two")];
                [&forks[..], &ops.map(|kind| d.write(kind))].concat()
            },
            &|d| {
                d.take(&forks);
                vec![d.write(put("a.md", "one"))]
            },
        ]);
        let expected = [
            ("a.md", "two"),
            ("a.conflict-agent1-20261214T1200.md", "one"),
        ];
        assert_eq!(files(&a), names(&expected));
    }
}

#[test]
fn a_file_can_come_back_after_a_deletion() {
    let mut a = Device::new(0, &writers(1));
    for _ in 0..3 {
        a.write(put("a.md", "one"));
        assert_eq!(files(&a), names(&[("a.md", "one")]));
        a.write(delete("a.md"));
        assert_eq!(files(&a), []);
    }
}

/// The name of the agent is only a claim by the writer.
#[test]
fn an_agents_name_cannot_lead_out_of_the_folder() {
    let mut d = Device::new(0, &writers(1));
    for (agent, expected) in [
        ("../../x", "------x"),
        ("\u{1b}[2J\n@all", "--2J--all"),
        ("", ""),
        (&"å/".repeat(40), &"-".repeat(32)),
    ] {
        let mut op = d.draft(put("a.md", agent), &[]).unwrap();
        op.author.agent = agent.into();
        op.wall_ms = i64::MAX;
        applied(d.state.admit(d.key.sign(&op)));
        let next = d
            .draft(put("a.md", &format!("after {agent}")), &[])
            .unwrap();
        applied(d.state.admit(d.key.sign(&next)));
        let tree = d.state.tree();
        let name = path(&format!("a.conflict-{expected}-99991231T2359.md"));
        assert!(tree.contains_key(&name), "{tree:?}");
        let heads = d
            .state
            .heads(&path("a.md"))
            .iter()
            .map(|head| head.id)
            .collect::<Vec<_>>();
        d.write_on(delete("a.md"), &heads);
    }
}
