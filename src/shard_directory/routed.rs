//! The two doors to a shard for code outside the directory (the lead's ruling L6, option A by its
//! no-growth route). `resolve` maps a key's route hash to its prefix under the installed topology
//! and opens or joins that prefix's engine; when a merge or a split retires the prefix while the
//! open runs, it answers the retryable `503 shard_retired` (`shard_directory::retired`).
//!
//! - A request names a key, not a prefix: [`ShardDirectory::resolve_routed`] resolves a
//!   `shard_retired` answer once more, against the topology that retired the prefix, so it
//!   reaches the leaf that now holds the key (or its owner's `409 not_ring_owner`, which the
//!   forward layer takes) instead of answering a 503.
//! - An operation names a leaf (a split's parent and children, a merge's halves and its product):
//!   [`ShardDirectory::resolve_leaf`] never resolves another, so a leaf retired while it opened
//!   answers `503 shard_retired` and the operation refuses.
//!
//! No production code outside the directory calls `resolve` itself (pinned below).

use std::sync::Arc;

use super::retired::SHARD_RETIRED;
use super::{Adoption, ResolveError, ShardDirectory};
use crate::shard::ShardEngine;

impl ShardDirectory {
    /// The engine serving the key whose route hash is `hash`. A prefix retired while its open
    /// ran is resolved once more under the topology that retired it; a second `shard_retired`
    /// (another operation installed meanwhile) is answered as it is.
    pub(crate) async fn resolve_routed(
        &self,
        hash: &[u8; 16],
        adoption: Adoption,
    ) -> Result<Arc<ShardEngine>, ResolveError> {
        match self.resolve(hash, adoption).await {
            Err(ResolveError::Opening {
                code: SHARD_RETIRED,
                ..
            }) => self.resolve(hash, adoption).await,
            resolved => resolved,
        }
    }

    /// Verify that this instance owns the shard serving `hash` without opening
    /// or retaining its `ShardEngine` (so rate admission refuses non-owners
    /// before debiting any bucket, while `submit` resolves the live engine
    /// after any pre-enqueue pause or peer RPC).
    pub(crate) async fn ensure_owner(&self, hash: &[u8; 16]) -> Result<(), ResolveError> {
        let prefix = self.prefix_for(hash);
        if let Some(owner) = self.owner_after_handoff(&prefix).await {
            return Err(ResolveError::NotOwner { prefix, owner });
        }
        Ok(())
    }

    /// The engine of the leaf `prefix`, for an operation that names it (a split's parent and
    /// children, a merge's halves). Its contract, which `resolve_routed` does not keep:
    /// - It resolves `prefix` and no other leaf: never a second resolution, so an operation is
    ///   never handed the engine of a leaf it did not name (a split of `001` never splits `00`).
    /// - A leaf a merge or a split retired while it opened answers `503 shard_retired`
    ///   (`ResolveError::Opening`), and the operation refuses as it refuses any open that did
    ///   not serve.
    pub(crate) async fn resolve_leaf(
        &self,
        prefix: &str,
        adoption: Adoption,
    ) -> Result<Arc<ShardEngine>, ResolveError> {
        self.resolve(&crate::topology::ops::route_of(prefix), adoption)
            .await
    }

    /// Bind the instance's descriptor registry once at router construction so
    /// shard open, fence/death, and retirement expire per-prefix descriptor
    /// cache slots without changing `ShardDirectory::new_at` callers (edge #331).
    pub(crate) fn bind_registry(&self, registry: &Arc<crate::registry::Registry>) {
        self.inner.registry.get_or_init(|| Arc::downgrade(registry));
    }

    /// Non-opening local shard-availability probe for descriptor-only and
    /// lifecycle routes (edge change #331): returns `Some((code, retry_after))`
    /// when `prefix` is held by a planned move or unavailable in the open gate
    /// (anti-flap holdoff, closing, reaping, stopping, or closed resident).
    pub(crate) fn unavailable_here(&self, prefix: &str) -> Option<(&'static str, u64)> {
        if self.inner.handoffs.holds(prefix) {
            return Some(("shard_moving", 1));
        }
        self.inner.gate.unavailable_verdict(prefix)
    }
}

/// Expire cached descriptors for `prefix` if a registry has been bound.
pub(super) fn expire_shard(dir: &super::DirInner, prefix: &str) {
    if let Some(reg) = dir.registry.get().and_then(std::sync::Weak::upgrade) {
        reg.expire_shard_prefix(prefix);
    }
}

/// Wrap the fenced shard opener so every successful shard open expires cached
/// descriptors for `prefix` strictly after SlateDB's manifest CAS fence and
/// before `ServingMap` publication (edge change #331).
pub(super) fn expiring_opener(
    inner: crate::sharddir::OpenFn,
    dir: std::sync::Weak<super::DirInner>,
) -> crate::sharddir::OpenFn {
    let inner = Arc::new(inner);
    Box::new(
        move |prefix: String, inc: crate::sharddir::EngineIncarnation| {
            let inner = inner.clone();
            let dir = dir.clone();
            Box::pin(async move {
                let engine = inner(prefix.clone(), inc).await?;
                if let Some(dir) = dir.upgrade() {
                    expire_shard(&dir, &prefix);
                }
                Ok(engine)
            })
        },
    )
}

#[cfg(test)]
mod tests {
    /// Every production `resolve` call with two arguments, as `(file, fn)`: the crate's sources
    /// outside `src/dst`, `src/bin`, the directory itself, test-only files and `cfg(test)` items.
    /// Calls inside a macro's tokens are not seen (none is today).
    fn resolve_calls() -> Vec<(String, String)> {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let (mut dirs, mut calls) = (vec![root.clone()], Calls::default());
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                visit_entry(&root, entry.unwrap().path(), &mut dirs, &mut calls);
            }
        }
        calls.found.sort();
        calls.found
    }

    /// One entry of the source walk: a directory to walk, or a production `.rs` file to visit;
    /// `dst`, `bin`, the directory's own files and `*tests` files are skipped.
    fn visit_entry(
        root: &std::path::Path,
        path: std::path::PathBuf,
        dirs: &mut Vec<std::path::PathBuf>,
        calls: &mut Calls,
    ) {
        let relative = path.strip_prefix(root).unwrap().to_string_lossy();
        let relative = relative.replace('\\', "/");
        let skipped = ["dst", "bin", "shard_directory", "shard_directory.rs"];
        let stem = path.file_stem().unwrap_or_default().to_string_lossy();
        if skipped.contains(&relative.as_str()) || stem.ends_with("tests") {
            return;
        }
        if path.is_dir() {
            dirs.push(path);
            return;
        }
        if path.extension().is_some_and(|x| x == "rs") {
            let ast = syn::parse_file(&std::fs::read_to_string(&path).unwrap()).unwrap();
            if !test_gated(&ast.attrs) {
                calls.file = relative;
                syn::visit::Visit::visit_file(calls, &ast);
            }
        }
    }

    /// `cfg(test)`, `#[test]` or `#[tokio::test]`-like: a doc comment never gates.
    fn test_gated(attrs: &[syn::Attribute]) -> bool {
        use quote::ToTokens as _;
        let gates = |attr: &syn::Attribute| {
            !attr.path().is_ident("doc") && attr.to_token_stream().to_string().contains("test")
        };
        attrs.iter().any(gates)
    }

    #[derive(Default)]
    struct Calls {
        file: String,
        within: Vec<String>,
        found: Vec<(String, String)>,
    }

    impl<'ast> syn::visit::Visit<'ast> for Calls {
        fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
            if !test_gated(&item.attrs) {
                syn::visit::visit_item_mod(self, item);
            }
        }
        fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
            if !test_gated(&item.attrs) {
                syn::visit::visit_item_impl(self, item);
            }
        }
        fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
            if !test_gated(&item.attrs) {
                self.within.push(item.sig.ident.to_string());
                syn::visit::visit_item_fn(self, item);
                self.within.pop();
            }
        }
        fn visit_impl_item_fn(&mut self, item: &'ast syn::ImplItemFn) {
            if !test_gated(&item.attrs) {
                self.within.push(item.sig.ident.to_string());
                syn::visit::visit_impl_item_fn(self, item);
                self.within.pop();
            }
        }
        fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
            if call.method == "resolve" && call.args.len() == 2 {
                let within = self.within.last().cloned().unwrap_or_default();
                self.found.push((self.file.clone(), within));
            }
            syn::visit::visit_expr_method_call(self, call);
        }
    }

    /// **No production code outside the directory resolves a shard by `resolve` itself** (the
    /// lead's ruling L6): a request takes `resolve_routed`, an operation on a named leaf
    /// `resolve_leaf`. The two-argument `resolve` calls left are not the directory's: the
    /// registry's segment resolution and the wake-up client's pinned DNS answer (reqwest's
    /// `ClientBuilder::resolve`). A new call fails here first.
    #[test]
    fn only_the_directory_calls_resolve_itself() {
        let expected = [
            ("native_queue/wakeup.rs", "deliver"),
            ("registry/identity.rs", "resolve_segment"),
        ];
        let expected: Vec<(String, String)> = expected
            .iter()
            .map(|(f, w)| ((*f).to_string(), (*w).to_string()))
            .collect();
        assert_eq!(resolve_calls(), expected);
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn ensure_owner_checks_ownership_without_opening() {
        use std::sync::atomic::Ordering;
        let (dir, ownership, calls) =
            super::super::directory_tests::directory("inst-a", || anyhow::bail!("unused"));
        let hash = super::super::directory_tests::hash_in(&dir, "00");
        ownership.set_ring_active(vec!["inst-a".into(), "inst-b".into()]);
        ownership.set_override("00", "inst-a");
        assert_eq!(dir.ensure_owner(&hash).await, Ok(()));
        assert_eq!(calls.load(Ordering::Relaxed), 0, "must not open the shard");

        ownership.set_override("00", "inst-b");
        assert_eq!(
            dir.ensure_owner(&hash).await,
            Err(super::ResolveError::NotOwner {
                prefix: "00".into(),
                owner: "inst-b".into(),
            })
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(crate = "crate::test_rt")]
    async fn unavailable_here_and_expire_shard_track_gate_and_bound_registry() {
        let (dir, _ownership, _calls) =
            super::super::directory_tests::directory("inst-a", || anyhow::bail!("unused"));
        assert_eq!(dir.unavailable_here("00"), None);
        let raw_store = std::sync::Arc::new(object_store::memory::InMemory::new());
        let cell = crate::tenant::CellId::new("cell-test").unwrap();
        let reg = std::sync::Arc::new(crate::registry::Registry::new(raw_store, &cell));
        dir.bind_registry(&reg);
        let proj = crate::tenant::ProjectId::new("proj-test").unwrap();
        let s00 = (0..128)
            .map(|i| proj.stream_ref(&format!("r00-{i}")))
            .find(|s| dir.prefix_for(&crate::crypto::RouteHash::for_stream(s).0) == "00")
            .unwrap();
        assert!(reg.get(&s00).await.unwrap().is_none());
        assert_eq!(reg.held_descriptor(&s00).map(|(_, f)| f), Some(true));
        super::expire_shard(&dir.inner, "00");
        assert_eq!(reg.held_descriptor(&s00).map(|(_, f)| f), Some(false));
        dir.shutdown(std::time::Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(dir.unavailable_here("00"), Some(("shard_closing", 1)));
    }
}
