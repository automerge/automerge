//! Bounded verified Ed25519 evidence, indexed by change hash.
//!
//! Insert a verification witness or merge another store's evidence. A resident
//! hash has one fixed author and at least one signature; conflicting authors are
//! rejected without mutation. Each hash retains at most 16 distinct signatures.
//! Raw, unresolved and unsupported signatures belong
//! to incoming groups, not this store. Publication decides which hashes to retain.

use std::collections::btree_map::Entry;
use std::collections::BTreeMap;

use crate::{Author, ChangeHash};

use super::ed25519;

/// Resident per-hash budget, independent of the per-chunk wire bound.
const MAX_SIGNATURES_PER_HASH: usize = 16;

/// Verified evidence only. Every resident record is nonempty and author-bound.
/// Verified signatures by change, keyed by hash or, once applied, by node.
#[derive(Clone, Debug)]
pub(crate) struct SignatureStore<K = ChangeHash> {
    by_key: BTreeMap<K, VerifiedChangeSignatures>,
}

impl<K> Default for SignatureStore<K> {
    fn default() -> Self {
        Self {
            by_key: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug)]
struct VerifiedChangeSignatures {
    hash: ChangeHash,
    author: Author<'static>,
    signatures: Ed25519Evidence,
}

/// Nonempty, bounded collection of distinct verified signatures.
#[derive(Clone, Debug)]
struct Ed25519Evidence {
    first: ed25519::Signature,
    rest: Vec<ed25519::Signature>,
}

impl Ed25519Evidence {
    fn new(first: ed25519::Signature) -> Self {
        Self {
            first,
            rest: Vec::new(),
        }
    }

    fn iter(&self) -> impl Iterator<Item = &ed25519::Signature> {
        std::iter::once(&self.first).chain(self.rest.iter())
    }

    fn insert(&mut self, signature: ed25519::Signature) -> Insert {
        if self.iter().any(|existing| *existing == signature) {
            Insert::Duplicate
        } else if 1 + self.rest.len() >= MAX_SIGNATURES_PER_HASH {
            Insert::DroppedOverflow
        } else {
            self.rest.push(signature);
            Insert::Stored
        }
    }
}

/// The effect of inserting a verified signature.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Insert {
    /// A new verified signature was retained.
    Stored,
    /// The signature is already retained for this author and hash.
    Duplicate,
    /// The per-hash budget was full; existing evidence is unchanged.
    DroppedOverflow,
}

/// The witness's author conflicts with the resident record's fixed author.
/// The store is left unchanged.
#[derive(Debug, thiserror::Error)]
pub enum InsertError {
    #[error("Ed25519 evidence for change {change} has a conflicting author")]
    AuthorConflict { change: ChangeHash },
}

impl<K: Ord + Copy> SignatureStore<K> {
    pub(crate) fn insert_ed25519_at(
        &mut self,
        key: K,
        witness: ed25519::VerifiedSignature<'_, '_>,
    ) -> Result<Insert, InsertError> {
        let hash = *witness.hash();
        match self.by_key.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(VerifiedChangeSignatures {
                    hash,
                    author: witness.author().clone().into_owned(),
                    signatures: Ed25519Evidence::new(*witness.signature()),
                });
                Ok(Insert::Stored)
            }
            Entry::Occupied(mut entry) => {
                if entry.get().hash != hash || &entry.get().author != witness.author() {
                    return Err(InsertError::AuthorConflict { change: hash });
                }
                Ok(entry.get_mut().signatures.insert(*witness.signature()))
            }
        }
    }

    /// The signed change's hash and every signature on it, with its author.
    pub(crate) fn entries(
        &self,
        key: &K,
    ) -> Option<(
        ChangeHash,
        impl Iterator<Item = (&Author<'static>, &ed25519::Signature)>,
    )> {
        let record = self.by_key.get(key)?;
        Some((
            record.hash,
            record
                .signatures
                .iter()
                .map(|signature| (&record.author, signature)),
        ))
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &K> {
        self.by_key.keys()
    }

    /// Merge verified evidence without repeating cryptographic verification,
    /// keying each of `other`'s records by `key_of` its hash.
    ///
    /// All author conflicts are checked before mutation. Duplicate evidence is
    /// ignored; full records keep their existing signatures. `other` is unchanged.
    pub(crate) fn merge_verified_with(
        &mut self,
        other: &SignatureStore,
        mut key_of: impl FnMut(&ChangeHash) -> K,
    ) -> Result<(), InsertError> {
        let keyed: Vec<(K, &VerifiedChangeSignatures)> = other
            .by_key
            .iter()
            .map(|(hash, incoming)| (key_of(hash), incoming))
            .collect();
        for (key, incoming) in &keyed {
            if self
                .by_key
                .get(key)
                .is_some_and(|existing| existing.author != incoming.author)
            {
                return Err(InsertError::AuthorConflict {
                    change: incoming.hash,
                });
            }
        }
        for (key, incoming) in keyed {
            match self.by_key.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(incoming.clone());
                }
                Entry::Occupied(mut entry) => {
                    for signature in incoming.signatures.iter() {
                        entry.get_mut().signatures.insert(*signature);
                    }
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_key.len()
    }

    #[cfg(test)]
    pub(crate) fn entries_for_hash(
        &self,
        hash: &ChangeHash,
    ) -> impl Iterator<Item = (&Author<'static>, &ed25519::Signature)> {
        let hash = *hash;
        self.by_key
            .values()
            .filter(move |record| record.hash == hash)
            .flat_map(|record| {
                record
                    .signatures
                    .iter()
                    .map(move |signature| (&record.author, signature))
            })
    }

    pub(crate) fn retain(&mut self, mut keep: impl FnMut(K, &ChangeHash) -> bool) {
        self.by_key.retain(|key, record| keep(*key, &record.hash));
    }
}

impl SignatureStore {
    pub(crate) fn insert_ed25519(
        &mut self,
        witness: ed25519::VerifiedSignature<'_, '_>,
    ) -> Result<Insert, InsertError> {
        self.insert_ed25519_at(*witness.hash(), witness)
    }

    pub(crate) fn ed25519_entries(
        &self,
        hash: &ChangeHash,
    ) -> impl Iterator<Item = (&Author<'static>, &ed25519::Signature)> {
        self.entries(hash)
            .into_iter()
            .flat_map(|(_, entries)| entries)
    }

    pub(crate) fn verified_hashes(&self) -> impl Iterator<Item = &ChangeHash> {
        self.keys()
    }

    #[cfg(test)]
    /// Merge verified evidence without repeating cryptographic verification.
    ///
    /// All author conflicts are checked before mutation. Duplicate evidence is
    /// ignored; full records keep their existing signatures. `other` is unchanged.
    pub(crate) fn merge_verified(&mut self, other: &Self) -> Result<(), InsertError> {
        self.merge_verified_with(other, |hash| *hash)
    }

    #[cfg(test)]
    /// Retain only records whose change hashes pass `keep`.
    pub(crate) fn retain_hashes(&mut self, mut keep: impl FnMut(&ChangeHash) -> bool) {
        self.retain(|_, hash| keep(hash));
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests;
