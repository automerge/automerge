//! A signed document that frees hashes behaves as its audit-mode twin under
//! random authoring, signing, delivery and collection.

use std::collections::BTreeMap;

use ed25519_dalek::SigningKey;
use proptest::prelude::*;

use super::retained::{signed_next, SignedNext};
use super::{append_at_level, author, key, sig, sign_doc, signed_wire, signing_doc};
use crate::signing::Signing as _;
use crate::{Automerge, ChangeHash, ROOT};

#[derive(Clone, Debug)]
enum Step {
    /// A remote author commits `n` changes, the last at `level`.
    Remote {
        who: usize,
        n: usize,
        level: usize,
    },
    /// A remote author signs its first `n` requests.
    RemoteSign {
        who: usize,
        n: usize,
    },
    /// One remote author receives the other's published history.
    RemoteMerge {
        who: usize,
    },
    /// The twins receive a remote author's published history.
    Deliver {
        who: usize,
        how: Delivery,
    },
    /// The twins commit the same `n` changes locally, the last at `level`.
    Local {
        n: usize,
        level: usize,
    },
    /// The twins sign their first `n` requests.
    LocalSign {
        n: usize,
    },
    Gc,
}

#[derive(Clone, Debug)]
enum Delivery {
    Wire,
    Save,
    /// One fragment, by index modulo the fragment count, so groups arrive
    /// out of order.
    Fragment(usize),
}

fn step() -> impl Strategy<Value = Step> {
    let who = 0..2usize;
    // level 2 is a 1 in 65536 hash without small fragments
    let deepest: usize = if cfg!(feature = "small_fragments") {
        2
    } else {
        1
    };
    let level = prop_oneof![2 => Just(0usize), 1 => 1..=deepest];
    // a prefix of the requests, or all of them
    let signed = prop_oneof![1 => 0..3usize, 2 => Just(usize::MAX)];
    prop_oneof![
        4 => (who.clone(), 1..5usize, level.clone())
            .prop_map(|(who, n, level)| Step::Remote { who, n, level }),
        3 => (who.clone(), signed.clone()).prop_map(|(who, n)| Step::RemoteSign { who, n }),
        1 => who.clone().prop_map(|who| Step::RemoteMerge { who }),
        4 => (
            who,
            prop_oneof![
                Just(Delivery::Wire),
                Just(Delivery::Save),
                any::<usize>().prop_map(Delivery::Fragment)
            ]
        )
            .prop_map(|(who, how)| Step::Deliver { who, how }),
        3 => (1..4usize, level).prop_map(|(n, level)| Step::Local { n, level }),
        2 => signed.prop_map(|n| Step::LocalSign { n }),
        2 => Just(Step::Gc),
    ]
}

struct Remote {
    doc: Automerge,
    key: SigningKey,
}

struct Twins {
    audit: Automerge,
    retained: SignedNext,
    key: SigningKey,
    value: i64,
}

impl Twins {
    fn new() -> Self {
        let key = key(2);
        Self {
            audit: signing_doc(&key, 2),
            retained: signed_next(2, 2),
            key,
            value: 0,
        }
    }

    fn deliver(&mut self, wire: &[u8]) {
        let audit = self.audit.load_incremental(wire).map(|_| ());
        let retained = self.retained.load_incremental(wire).map(|_| ());
        assert_eq!(
            audit.map_err(|e| e.to_string()),
            retained.map_err(|e| e.to_string()),
            "delivery outcome differs"
        );
    }

    /// The same commit on both twins, at the first time whose hash lands on
    /// `level`.
    fn commit(&mut self, level: usize) {
        self.value += 1;
        let hash = append_at_level(&mut self.audit, None, self.value, level);
        let time = self
            .audit
            .get_change_meta_by_hash(&hash)
            .expect("just committed")
            .timestamp;
        let mut tx = self.retained.transaction();
        crate::next::transaction::Transactable::put(&mut tx, ROOT, "value", self.value).unwrap();
        tx.commit_with(crate::next::transaction::CommitOptions::default().with_time(time));
        assert!(
            self.retained.get_head_hashes().contains(&hash),
            "the twins committed different changes"
        );
    }

    fn requests(&mut self) -> Vec<ChangeHash> {
        let audit: Vec<_> = self
            .audit
            .signing_requests()
            .unwrap()
            .iter()
            .map(|r| r.hash())
            .collect();
        let retained: Vec<_> = self
            .retained
            .signing_requests()
            .unwrap()
            .iter()
            .map(|r| r.hash())
            .collect();
        assert_eq!(audit, retained, "signing requests differ");
        audit
    }

    fn sign(&mut self, n: usize) {
        let signatures: Vec<_> = self
            .requests()
            .into_iter()
            .take(n)
            .map(|hash| (hash, sig(&self.key, &hash)))
            .collect();
        let audit = self.audit.insert_signatures(signatures.clone());
        let retained = self.retained.insert_signatures(signatures);
        assert_eq!(
            format!("{audit:?}"),
            format!("{retained:?}"),
            "signature outcome differs"
        );
    }

    fn assert_same(&mut self) {
        assert_eq!(self.retained.get_head_hashes(), self.audit.get_heads());
        assert_eq!(
            self.retained.attestation.pending_group_count(),
            self.audit.0.attestation.pending_group_count(),
            "pending groups differ"
        );
        assert_eq!(
            self.retained.has_unpublished_changes(),
            self.audit.has_unpublished_changes()
        );
        self.requests();
        assert_eq!(
            self.retained.hydrate(None).unwrap(),
            self.audit.hydrate(None),
            "content differs"
        );
        // apply order may order concurrent fragments either way
        let audit: BTreeMap<_, _> = self
            .audit
            .fragments(..)
            .into_iter()
            .map(|f| (f.meta.head, f.bytes))
            .collect();
        let retained: BTreeMap<_, _> = self
            .retained
            .fragments(..)
            .into_iter()
            .map(|f| (f.meta.head, f.bytes))
            .collect();
        assert_eq!(audit, retained, "fragments differ");
    }

    /// Each twin's save loads in the other mode, and both answer a fresh
    /// peer's sync with the same bytes.
    fn assert_exports_agree(&mut self) {
        let reader = author(&key(9));
        let from_retained = Automerge::load_with_options(
            &self.retained.save(),
            crate::LoadOptions::new().attested(reader.clone()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            from_retained.get_heads(),
            self.audit.0.published_head_hashes()
        );
        let from_audit = SignedNext::load_signed(
            &self.audit.save(),
            crate::automerge::LoadOptions::new()
                .attested(reader)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            from_audit.get_head_hashes(),
            self.audit.0.published_head_hashes()
        );

        let audit = self.audit.sync_fragments(&[], &[]).unwrap();
        let retained = self.retained.sync_fragments(&[], &[]).unwrap();
        assert_eq!(
            audit
                .iter()
                .map(|f| (f.meta.head, &f.bytes))
                .collect::<BTreeMap<_, _>>(),
            retained
                .iter()
                .map(|f| (f.meta.head, &f.bytes))
                .collect::<BTreeMap<_, _>>(),
            "sync answers differ"
        );
    }
}

fn run(steps: Vec<Step>) {
    let mut remotes = [
        Remote {
            doc: signing_doc(&key(1), 1),
            key: key(1),
        },
        Remote {
            doc: signing_doc(&key(3), 3),
            key: key(3),
        },
    ];
    let mut twins = Twins::new();
    let mut value = 1000;
    for step in steps {
        match step {
            Step::Remote { who, n, level } => {
                for i in 0..n {
                    value += 1;
                    let level = if i + 1 == n { level } else { 0 };
                    append_at_level(&mut remotes[who].doc, None, value, level);
                }
            }
            Step::RemoteSign { who, n } => {
                let remote = &mut remotes[who];
                let requests: Vec<_> = remote
                    .doc
                    .signing_requests()
                    .unwrap()
                    .iter()
                    .map(|r| r.hash())
                    .take(n)
                    .collect();
                for hash in requests {
                    sign_doc(&mut remote.doc, hash, &remote.key);
                }
            }
            Step::RemoteMerge { who } => {
                let wire = signed_wire(&remotes[1 - who].doc);
                remotes[who].doc.load_incremental(&wire).unwrap();
            }
            Step::Deliver { who, how } => {
                let remote = &remotes[who].doc;
                let wire = match how {
                    Delivery::Wire => signed_wire(remote),
                    Delivery::Save => remote.save(),
                    Delivery::Fragment(i) => {
                        let fragments = remote.fragments(..);
                        if fragments.is_empty() {
                            continue;
                        }
                        fragments[i % fragments.len()].bytes.clone()
                    }
                };
                twins.deliver(&wire);
            }
            Step::Local { n, level } => {
                for i in 0..n {
                    twins.commit(if i + 1 == n { level } else { 0 });
                }
            }
            Step::LocalSign { n } => twins.sign(n),
            Step::Gc => twins.retained.gc(),
        }
        twins.assert_same();
    }
    twins.retained.gc();
    twins.assert_same();
    twins.assert_exports_agree();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn a_signed_next_document_behaves_as_its_audit_twin(
        steps in prop::collection::vec(step(), 4..48)
    ) {
        run(steps);
    }
}

/// The new fragment's boundary is a fragment head whose parents' hashes the
/// signed twin freed.
#[cfg(not(feature = "small_fragments"))]
#[test]
fn a_fragment_over_a_freed_boundary_admits_as_in_audit_mode() {
    run(vec![
        Step::Remote {
            who: 0,
            n: 2,
            level: 1,
        },
        Step::Remote {
            who: 1,
            n: 1,
            level: 0,
        },
        Step::RemoteSign {
            who: 0,
            n: usize::MAX,
        },
        Step::Remote {
            who: 0,
            n: 1,
            level: 0,
        },
        Step::Deliver {
            who: 0,
            how: Delivery::Wire,
        },
        Step::Remote {
            who: 0,
            n: 1,
            level: 1,
        },
        Step::RemoteSign {
            who: 0,
            n: usize::MAX,
        },
        Step::Deliver {
            who: 0,
            how: Delivery::Fragment(1),
        },
    ]);
}
