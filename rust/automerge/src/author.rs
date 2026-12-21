use core::fmt;
use std::borrow::Cow;
use std::str::FromStr;

use crate::actor::{ActorIndexed, ActorRemoval, ActorShift, ActorTable};
use crate::error;

/// [`Authors`] records change authorship in an Automerge document.
///
/// # Authors and Actors
///
/// An [`Author`] consists of free-form bytes, to identify a single author.
/// For each author, there will be one or more actors associated with the
/// author, giving a 1-to-N relationship. [`Authors`] maintains an index of
/// these relationships.
/// An actor's first association is immutable, including an anonymous one.
/// The document's configured local author is owned separately.
#[derive(Clone, Debug)]
pub(crate) struct Authors {
    /// Previously recorded [`Author`]s.
    ///
    /// Sorted unique authors, referenced by the actor association table.
    /// Multiple actors can share one author without sharing sequence numbers.
    authors: Vec<Author<'static>>,

    /// A mapping from an actor to an author.
    ///
    /// Each index of the `Vec` is the same as the index into an actors set, and
    /// the entry at the index corresponds to an entry in [`Authors::authors`].
    actor_to_author: ActorIndexed<ActorAuthor>,
}

/// An unused actor has no identity yet; anonymous history has a fixed one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ActorAuthor {
    #[default]
    Unbound,
    Anonymous,
    Named(AuthorIdx),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("actor {actor} already has a different author association")]
pub(crate) struct AuthorConflict {
    pub(crate) actor: usize,
}

impl Authors {
    /// Initialize the [`Authors`] set for the actors in `actors`, with no
    /// author assigned to any of them.
    pub(crate) fn new(actors: &ActorTable) -> Self {
        Self {
            authors: Vec::default(),
            actor_to_author: ActorIndexed::new(actors),
        }
    }

    /// An [`Authors`] for `actors` unnamed actors, for tests which model the
    /// actor table implicitly.
    #[cfg(test)]
    pub(crate) fn with_actors(actors: usize) -> Self {
        Self {
            authors: Vec::default(),
            actor_to_author: ActorIndexed::from_slots_for_test(vec![ActorAuthor::Unbound; actors]),
        }
    }

    /// Return the set of previously recorded [`Author`]s.
    pub(crate) fn get_authors(&self) -> &[Author<'static>] {
        &self.authors
    }

    /// Return the [`Author`] that is associated with the given `actor`.
    pub(crate) fn get_author_for_actor(&self, actor: usize) -> Option<Author<'_>> {
        let ActorAuthor::Named(author) = self.actor_to_author.get(actor)? else {
            return None;
        };
        self.authors
            .get(author.as_usize())
            .map(|author| author.as_borrowed())
    }

    /// Return the actor indices for the given `author`.
    ///
    /// If the `author` exists, this will return at least one element in the
    /// iterator. Otherwise, the iterator will be empty.
    pub(crate) fn get_actors_for_author(
        &self,
        author: &Author<'_>,
    ) -> impl Iterator<Item = usize> + '_ {
        self.authors
            .binary_search(author)
            .ok()
            .map(|idx| {
                let idx = AuthorIdx::from(idx);
                self.actor_to_author
                    .iter()
                    .enumerate()
                    .filter_map(move |(i, a)| (*a == ActorAuthor::Named(idx)).then_some(i))
            })
            .into_iter()
            .flatten()
    }

    /// Associate an actor with a named author, without replacing an identity.
    pub(crate) fn assign_author(
        &mut self,
        author: Author<'static>,
        actor: usize,
    ) -> Result<(), AuthorConflict> {
        self.assign_identity(Some(author), actor)
    }

    /// Establish named or anonymous identity. Repeated matching associations
    /// are idempotent; a conflict leaves both indexes and author data unchanged.
    pub(crate) fn assign_identity(
        &mut self,
        author: Option<Author<'static>>,
        actor: usize,
    ) -> Result<(), AuthorConflict> {
        if self.is_bound(actor) {
            return if self
                .get_author_for_actor(actor)
                .as_ref()
                .map(Author::as_bytes)
                == author.as_ref().map(Author::as_bytes)
            {
                Ok(())
            } else {
                Err(AuthorConflict { actor })
            };
        }
        let binding = match author {
            Some(author) => ActorAuthor::Named(self.put_author(author)),
            None => ActorAuthor::Anonymous,
        };
        self.actor_to_author.as_mut_slice()[actor] = binding;
        Ok(())
    }

    pub(crate) fn is_bound(&self, actor: usize) -> bool {
        !matches!(self.actor_to_author[actor], ActorAuthor::Unbound)
    }

    /// Make room for an actor just inserted into the document's actor table,
    /// with no author assigned.
    pub(crate) fn insert_actor(&mut self, shift: &ActorShift) {
        self.actor_to_author.insert(shift, ActorAuthor::Unbound);
    }

    /// Forget an actor just removed from the document's actor table, and its
    /// author if no other actor has it, so a rolled-back association leaves
    /// nothing behind.
    pub(crate) fn remove_actor(&mut self, removal: &ActorRemoval) {
        let ActorAuthor::Named(removed) = self.actor_to_author.remove(removal) else {
            return;
        };
        let bindings = self.actor_to_author.as_mut_slice();
        if bindings.contains(&ActorAuthor::Named(removed)) {
            return;
        }
        self.authors.remove(removed.as_usize());
        for binding in bindings {
            if let ActorAuthor::Named(author) = binding {
                if author.0 > removed.0 {
                    author.0 -= 1;
                }
            }
        }
    }

    /// [`Author`] is inserted into the set of authors, and the [`Author`] is
    /// ensured to be unique and in-order.
    ///
    /// When a new [`Author`] is being inserted, this function re-indexes.
    #[must_use]
    fn put_author(&mut self, author: Author<'static>) -> AuthorIdx {
        match self.authors.binary_search(&author) {
            Err(index) => {
                self.authors.insert(index, author);
                for binding in self.actor_to_author.as_mut_slice() {
                    if let ActorAuthor::Named(author) = binding {
                        author.with_new_author(index);
                    }
                }
                index.into()
            }
            Ok(index) => index.into(),
        }
    }
}

/// An [`Author`] is identified by a free form set of bytes.
///
/// # Construction
///
/// An [`Author`] can be constructed from a raw set of bytes, either `Vec<u8>`
/// or `&[u8]`, or else by parsing string values (see [`hex::decode`]).
///
/// # Formatting
///
/// The author is formatted as a hexadecimal string (see [`hex::encode`]).
#[derive(PartialEq, Hash, Clone, Ord, Eq, PartialOrd)]
pub struct Author<'a>(Cow<'a, [u8]>);

impl<'a> Author<'a> {
    /// Clone the [`Author`] into an owned [`Author`] with a `static` lifetime.
    pub fn into_owned(self) -> Author<'static> {
        Author::from(self.0.clone().into_owned())
    }

    /// Return an [`Author`] with `b` lifetime without cloning the underlying bytes
    pub fn as_borrowed<'b>(&'b self) -> Author<'b>
    where
        'b: 'a,
    {
        Self(Cow::Borrowed(self.as_bytes()))
    }

    /// Return the raw bytes of the [`Author`].
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_ref()
    }

    /// Encode the [`Author`] to a hexadecimal string (see [`hex::encode`]).
    pub fn to_hex_string(&self) -> String {
        hex::encode(&self.0)
    }
}

impl<'a> fmt::Display for Author<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_hex_string())
    }
}

impl<'a> From<Vec<u8>> for Author<'a> {
    fn from(v: Vec<u8>) -> Self {
        Author(Cow::Owned(v))
    }
}

impl<'a> From<&'a [u8]> for Author<'a> {
    fn from(s: &'a [u8]) -> Self {
        Author(Cow::Borrowed(s))
    }
}

impl<'a> fmt::Debug for Author<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Author")
            .field(&hex::encode(&self.0))
            .finish()
    }
}

impl<'a> TryFrom<&str> for Author<'a> {
    type Error = error::InvalidAuthor;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        hex::decode(s)
            .map(Author::from)
            .map_err(|_| error::InvalidAuthor(s.into()))
    }
}

impl<'a> TryFrom<String> for Author<'a> {
    type Error = error::InvalidAuthor;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        hex::decode(&s)
            .map(Author::from)
            .map_err(|_| error::InvalidAuthor(s))
    }
}

impl<'a> FromStr for Author<'a> {
    type Err = error::InvalidAuthor;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Author::try_from(s)
    }
}

/// An index into the [`Authors::authors`] field.
#[derive(PartialEq, Eq, Debug, Clone, Copy)]
struct AuthorIdx(usize);

impl AuthorIdx {
    fn as_usize(&self) -> usize {
        self.0
    }

    fn with_new_author(&mut self, idx: usize) {
        if self.0 >= idx {
            self.0 += 1;
        }
    }
}

impl From<usize> for AuthorIdx {
    fn from(n: usize) -> Self {
        AuthorIdx(n)
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod bindings_tests;

#[cfg(test)]
mod tests {
    use super::{ActorRemoval, ActorShift, Author, Authors};
    use proptest::prelude::*;

    // === Generators ===

    fn gen_bytes() -> impl Strategy<Value = Vec<u8>> {
        proptest::collection::vec(any::<u8>(), 0..64)
    }

    fn gen_author() -> impl Strategy<Value = Author<'static>> {
        gen_bytes().prop_map(Author::from)
    }

    /// Authors drawn from a deliberately tiny space, so that operation
    /// sequences frequently re-use the same author and frequently insert
    /// authors that sort before existing ones. This exercises both branches
    /// of `Authors::put_author` and the `AuthorIdx` re-indexing.
    fn gen_small_author() -> impl Strategy<Value = Author<'static>> {
        proptest::collection::vec(0u8..4, 0..3).prop_map(Author::from)
    }

    #[test]
    fn established_binding_rejects_reassignment_without_inserting_an_author() {
        let mut authors = Authors::with_actors(1);
        let alice = Author::from(vec![9]);
        let bob = Author::from(vec![1]); // would shift every author index
        authors.assign_author(alice.clone(), 0).unwrap();
        let before = observe(&authors, 1);
        assert!(authors.assign_author(bob, 0).is_err());
        assert_eq!(observe(&authors, 1), before);
        authors.assign_author(alice, 0).unwrap();
        assert_eq!(observe(&authors, 1), before);
    }

    #[test]
    fn anonymous_history_is_distinct_from_an_unbound_slot() {
        let mut authors = Authors::with_actors(2);
        assert!(!authors.is_bound(0));
        authors.assign_identity(None, 0).unwrap();
        assert!(authors.is_bound(0));
        let before = observe(&authors, 2);
        assert!(authors.assign_author(Author::from(vec![1]), 0).is_err());
        assert_eq!(observe(&authors, 2), before);
        authors.assign_identity(None, 0).unwrap();
        authors.assign_author(Author::from(vec![1]), 1).unwrap();
        assert!(authors.assign_identity(None, 1).is_err());
        assert_eq!(authors.get_author_for_actor(1), Some(Author::from(vec![1])));
    }

    /// A valid, possibly mixed-case hex string together with the bytes it
    /// encodes.
    fn gen_hex_string() -> impl Strategy<Value = (String, Vec<u8>)> {
        proptest::collection::vec((any::<u8>(), any::<bool>()), 0..64).prop_map(|pairs| {
            let mut s = String::new();
            let mut bytes = Vec::with_capacity(pairs.len());
            for (byte, upper) in pairs {
                let h = hex::encode([byte]);
                if upper {
                    s.push_str(&h.to_uppercase());
                } else {
                    s.push_str(&h);
                }
                bytes.push(byte);
            }
            (s, bytes)
        })
    }

    proptest! {
        /// For all authors `a`: `try_from(to_hex_string(a)) == Ok(a)`.
        #[test]
        fn hex_roundtrip(author in gen_author()) {
            prop_assert_eq!(Author::try_from(author.to_hex_string()).unwrap(), author.clone());
            prop_assert_eq!(Author::try_from(author.to_hex_string().as_str()).unwrap(), author);
        }

        /// For all authors `a`: `Display` output equals `to_hex_string(a)`,
        /// and parsing it back yields `a`.
        #[test]
        fn display_is_hex_and_fromstr_roundtrips(author in gen_author()) {
            let displayed = format!("{}", author);
            prop_assert_eq!(&displayed, &author.to_hex_string());
            prop_assert_eq!(displayed.parse::<Author<'static>>().unwrap(), author);
        }

        /// Every even-length hex string parses; the bytes are its decoding
        /// and re-encoding yields its lowercase form.
        #[test]
        fn valid_hex_parses_and_normalizes((s, bytes) in gen_hex_string()) {
            let author = Author::try_from(s.as_str()).unwrap();
            prop_assert_eq!(author.as_bytes(), &bytes[..]);
            prop_assert_eq!(author.to_hex_string(), s.to_lowercase());
        }

        /// Every odd-length hex string fails to parse.
        #[test]
        fn odd_length_hex_is_rejected((s, _) in gen_hex_string(), extra in 0u8..16) {
            let mut s = s;
            s.push(char::from_digit(u32::from(extra), 16).unwrap());
            prop_assert!(Author::try_from(s.as_str()).is_err());
        }

        /// Every string containing at least one non-hex character fails to
        /// parse.
        #[test]
        fn non_hex_char_is_rejected(
            (s, _) in gen_hex_string(),
            c in any::<char>().prop_filter("non-hex", |c| !c.is_ascii_hexdigit()),
            at in any::<proptest::sample::Index>(),
        ) {
            let mut s = s;
            // `s` is pure ASCII, so any byte index is a char boundary.
            let at = at.index(s.len() + 1);
            s.insert(at, c);
            prop_assert!(Author::try_from(s.as_str()).is_err());
        }

        /// For all byte vectors `b`: `Author::from(b).as_bytes() == b`.
        ///
        /// Construction from bytes is lossless: no normalization is applied.
        #[test]
        fn bytes_preserved(bytes in gen_bytes()) {
            let from_vec = Author::from(bytes.clone());
            let from_slice = Author::from(&bytes[..]);
            prop_assert_eq!(from_vec.as_bytes(), &bytes[..]);
            prop_assert_eq!(from_slice.as_bytes(), &bytes[..]);
        }

        /// For all authors `a`: `a` serializes to exactly the JSON string
        /// `to_hex_string(a)`, and deserializing that yields `a` back.
        #[test]
        fn serde_roundtrip_via_hex_string(author in gen_author()) {
            let value = serde_json::to_value(&author).unwrap();
            prop_assert_eq!(&value, &serde_json::Value::String(author.to_hex_string()));
            prop_assert_eq!(serde_json::from_value::<Author<'static>>(value).unwrap(), author);
        }

        /// For all byte vectors `x` and `y`: `Author(x) <= Author(y)` if
        /// and only if `x <= y`.
        ///
        /// `Ord` on `Author` must coincide with `Ord` on the underlying
        /// bytes, because `Authors::put_author` relies on it for
        /// `binary_search`.
        #[test]
        fn ord_agrees_with_bytes(a in gen_bytes(), b in gen_bytes()) {
            prop_assert_eq!(Author::from(a.clone()).cmp(&Author::from(b.clone())), a.cmp(&b));
        }
    }

    /// One step of an op sequence, applied by `apply` to the `Authors`
    /// under test and the model in lock-step.
    ///
    /// Indices are unconstrained at generation time; `apply` reduces them
    /// to valid slots.
    #[derive(Debug, Clone)]
    enum Op {
        Assign {
            author: Author<'static>,
            actor: usize,
        },
        InsertActor {
            at: usize,
        },
        RemoveActor {
            at: usize,
        },
    }

    fn gen_ops() -> impl Strategy<Value = Vec<Op>> {
        proptest::collection::vec(
            prop_oneof![
                4 => (gen_small_author(), any::<usize>())
                    .prop_map(|(author, actor)| Op::Assign { author, actor }),
                1 => any::<usize>().prop_map(|at| Op::InsertActor { at }),
                1 => any::<usize>().prop_map(|at| Op::RemoveActor { at }),
            ],
            0..40,
        )
    }

    /// Apply `ops` to a fresh `Authors::with_actors(init_actors)` and to the
    /// model in lock-step. Raw indices are reduced modulo the current number
    /// of actor slots so the documented preconditions hold.
    ///
    /// The model for `Authors` is a plain `Vec<Option<Author>>` mapping each
    /// actor slot to its author. The real implementation maintains a sorted,
    /// deduplicated author list with re-indexed pointers into it; the model
    /// does none of that, so any re-indexing bug shows up as a divergence.
    fn apply(init_actors: usize, ops: &[Op]) -> (Authors, Vec<Option<Author<'static>>>) {
        let mut authors = Authors::with_actors(init_actors);
        let mut model: Vec<Option<Author<'static>>> = vec![None; init_actors];
        for op in ops {
            match op {
                Op::Assign { author, actor } => {
                    if model.is_empty() {
                        continue;
                    }
                    let actor = actor % model.len();
                    let before = observe(&authors, model.len());
                    let expected = model[actor]
                        .as_ref()
                        .is_none_or(|current| current == author);
                    assert_eq!(
                        authors.assign_author(author.clone(), actor).is_ok(),
                        expected
                    );
                    if expected {
                        model[actor] = Some(author.clone());
                    } else {
                        assert_eq!(observe(&authors, model.len()), before);
                    }
                }
                Op::InsertActor { at } => {
                    let at = at % (model.len() + 1);
                    authors.insert_actor(&ActorShift::for_test(at));
                    model.insert(at, None);
                }
                Op::RemoveActor { at } => {
                    if model.is_empty() {
                        continue;
                    }
                    let at = at % model.len();
                    authors.remove_actor(&ActorRemoval::for_test(at));
                    model.remove(at);
                }
            }
        }
        (authors, model)
    }

    /// The observable state of an `Authors`, given `slots` actor slots.
    fn observe(
        authors: &Authors,
        slots: usize,
    ) -> (Vec<Author<'static>>, Vec<Option<Author<'static>>>) {
        (
            authors.get_authors().to_vec(),
            (0..slots)
                .map(|i| authors.get_author_for_actor(i).map(Author::into_owned))
                .collect(),
        )
    }

    proptest! {
        /// After any op sequence, `get_author_for_actor` agrees with the
        /// model at every actor slot, and returns `None` (rather than
        /// panicking) out of range.
        #[test]
        fn lookup_agrees_with_model(init in 0usize..8, ops in gen_ops()) {
            let (authors, model) = apply(init, &ops);
            for (actor, expected) in model.iter().enumerate() {
                prop_assert_eq!(
                    authors.get_author_for_actor(actor),
                    expected.as_ref().map(Author::as_borrowed)
                );
            }
            // Out-of-range lookups are `None`, not a panic.
            prop_assert_eq!(authors.get_author_for_actor(model.len()), None);
        }

        /// After any op sequence, `get_actors_for_author` returns exactly
        /// the model's slots for that author, in ascending order; an author
        /// absent from `get_authors` yields no actors.
        #[test]
        fn reverse_lookup_agrees_with_model(
            init in 0usize..8,
            ops in gen_ops(),
            probe in gen_author(),
        ) {
            let (authors, model) = apply(init, &ops);
            for author in authors.get_authors() {
                let actual: Vec<usize> = authors.get_actors_for_author(author).collect();
                let expected: Vec<usize> = model
                    .iter()
                    .enumerate()
                    .filter_map(|(i, a)| (a.as_ref() == Some(author)).then_some(i))
                    .collect();
                prop_assert_eq!(actual, expected);
            }
            if !authors.get_authors().contains(&probe) {
                prop_assert_eq!(authors.get_actors_for_author(&probe).count(), 0);
            }
        }

        /// Forward and reverse lookups are mutually consistent, without
        /// reference to the model: if an actor maps to an author, that
        /// author's actors include it; and every actor listed for an author
        /// maps back to that author.
        #[test]
        fn forward_and_reverse_lookups_are_consistent(init in 0usize..8, ops in gen_ops()) {
            let (authors, model) = apply(init, &ops);
            for actor in 0..model.len() {
                if let Some(author) = authors.get_author_for_actor(actor) {
                    prop_assert!(authors.get_actors_for_author(&author).any(|i| i == actor));
                }
            }
            for author in authors.get_authors() {
                for actor in authors.get_actors_for_author(author).collect::<Vec<_>>() {
                    prop_assert_eq!(
                        authors.get_author_for_actor(actor),
                        Some(author.as_borrowed())
                    );
                }
            }
        }

        /// After any op sequence, `get_authors` is strictly sorted: sorted,
        /// with no duplicates.
        ///
        /// This is the invariant `Authors::put_author` relies on for
        /// `binary_search`.
        #[test]
        fn authors_are_sorted_and_unique(init in 0usize..8, ops in gen_ops()) {
            let (authors, _) = apply(init, &ops);
            prop_assert!(authors.get_authors().is_sorted_by(|a, b| a < b));
        }

        /// `assign_author(a, i)` makes actor `i` map to `a`, and assigning
        /// the same pair again leaves all observable state unchanged.
        #[test]
        fn assign_is_effective_and_idempotent(
            init in 1usize..8,
            ops in gen_ops(),
            author in gen_small_author(),
            actor in any::<usize>(),
        ) {
            let (mut authors, mut model) = apply(init, &ops);
            if model.is_empty() {
                // The ops may have removed every actor slot; restore one so
                // `assign_author`'s precondition holds.
                authors.insert_actor(&ActorShift::for_test(0));
                model.push(None);
            }
            let actor = actor % model.len();

            let before = observe(&authors, model.len());
            let expected = model[actor].as_ref().is_none_or(|current| current == &author);
            prop_assert_eq!(authors.assign_author(author.clone(), actor).is_ok(), expected);
            if expected {
                prop_assert_eq!(authors.get_author_for_actor(actor), Some(author.as_borrowed()));
            } else {
                prop_assert_eq!(observe(&authors, model.len()), before);
            }
            let first = observe(&authors, model.len());
            prop_assert_eq!(authors.assign_author(author.clone(), actor).is_ok(), expected);
            prop_assert_eq!(observe(&authors, model.len()), first);
        }

        /// `with_actors(n)` starts with no authors, every actor slot
        /// unmapped, and no actors for any author.
        #[test]
        fn with_actors_is_empty(n in 0usize..16, probe in gen_author()) {
            let authors = Authors::with_actors(n);
            prop_assert!(authors.get_authors().is_empty());
            // Go out of range, to ensure `None` is still returned
            for i in 0..n + 3 {
                prop_assert_eq!(authors.get_author_for_actor(i), None);
            }
            prop_assert_eq!(authors.get_actors_for_author(&probe).count(), 0);
        }

        /// Every author the model maps some actor to appears in
        /// `get_authors`.
        ///
        /// Subset, not equality: `remove_actor` may leave
        /// dangling authors, as documented on `Authors::remove_actor`.
        #[test]
        fn get_authors_covers_all_live_authors(init in 0usize..8, ops in gen_ops()) {
            let (authors, model) = apply(init, &ops);
            let author_set = authors.get_authors();
            for author in model.iter().flatten() {
                prop_assert!(author_set.contains(author));
            }
        }
    }
}
