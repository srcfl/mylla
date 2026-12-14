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
        assert_eq!(a.state.version(file).unwrap().path, path("a.md"));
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

/// Device 1 never saw the file, and creates one with the same content. That is the version which
/// device 0 has since replaced, so there is no conflict.
#[test]
fn the_same_file_made_twice_is_one_version() {
    let a = meet([
        &|d| vec![d.write(put("a.md", "one")), d.write(put("a.md", "two"))],
        &|d| vec![d.write(put("a.md", "one"))],
    ]);
    assert_eq!(files(&a), names(&[("a.md", "two")]));
    assert_eq!(a.state.history(&path("a.md")).len(), 3);
}

/// Why a writer that saw a deletion has to say so, also when it knows of no file.
#[test]
fn a_file_can_come_back_after_a_deletion() {
    let mut a = Device::new(0, &writers(1));
    a.write(put("a.md", "one"));
    a.write(delete("a.md"));
    let deletion = a.state.heads(&path("a.md"))[0].id;
    a.write_on(put("a.md", "one"), &[]);
    assert_eq!(files(&a), []);
    a.write_on(put("a.md", "one"), &[deletion]);
    assert_eq!(files(&a), names(&[("a.md", "one")]));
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
