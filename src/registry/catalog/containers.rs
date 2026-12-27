//! The projects behind container keys. A shard's queue rows name their
//! container by a digest (`native_queue::keys::container_key`); its name is the
//! catalog's: every project with a descriptor in the cell has a directory.
use std::collections::BTreeMap;

use super::{CONTAINERS_ROOT, LIST_STEP_DEADLINE, ObjPath, Registry, catalog_error};
use crate::tenant::ProjectId;

/// The project a directory under `CONTAINERS_ROOT` is of, as `desc_path`
/// mints it.
fn project_of(directory: &ObjPath) -> Option<ProjectId> {
    let id = crate::crypto::unhex(directory.filename()?)?;
    ProjectId::new(&String::from_utf8(id).ok()?).ok()
}

impl Registry {
    /// The projects whose container keys are among `wanted`, by key: one
    /// listing of the containers' directories, whatever it asks for, that reads
    /// no descriptor. A key no directory has is left out.
    pub(crate) async fn projects_of(
        &self,
        wanted: &std::collections::BTreeSet<[u8; 16]>,
    ) -> Result<BTreeMap<[u8; 16], ProjectId>, object_store::Error> {
        #[cfg(test)]
        if self.take_fail_next_container_list() {
            return Err(catalog_error("armed list failpoint"));
        }
        let root = ObjPath::from(CONTAINERS_ROOT.trim_end_matches('/'));
        let listing = self.store.list_with_delimiter(Some(&root));
        let listed = tokio::time::timeout(LIST_STEP_DEADLINE, listing)
            .await
            .map_err(|_| catalog_error("container listing deadline exceeded"))??;
        let projects = listed.common_prefixes.iter().filter_map(project_of);
        let keyed = projects.map(|p| (crate::native_queue::keys::container_key(p.as_str()), p));
        Ok(keyed.filter(|(key, _)| wanted.contains(key)).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{filed, registry};
    use crate::native_queue::keys::container_key;
    use crate::registry::{CONTAINERS_ROOT, desc_path};
    use object_store::{ObjectStoreExt, path::Path as ObjPath};

    /// A container key is answered by the project whose digest it is, one with
    /// nothing but a deleted stream included, and by no other; a key without a
    /// directory and a directory that names no project are left out.
    #[tokio::test(crate = "crate::test_rt")]
    async fn a_container_key_is_answered_by_its_project() {
        let (store, registry) = registry();
        for (project, name, deleted) in [
            ("proj-a", "orders", false),
            ("proj-a", "events", false),
            ("proj-b", "gone", true),
            ("proj-c", "other", false),
        ] {
            let desc = filed(project, name, deleted);
            let raw = serde_json::to_vec(&desc).unwrap();
            let path = desc_path("test-cell", &desc.sref());
            store.put(&path, raw.into()).await.unwrap();
        }
        let stray = ObjPath::from(format!("{CONTAINERS_ROOT}zz/streams/00.json"));
        store.put(&stray, vec![0].into()).await.unwrap();
        let wanted = ["proj-a", "proj-b", "proj-none"].map(container_key).into();
        let found = registry.projects_of(&wanted).await.unwrap();
        let found: Vec<_> = found.iter().map(|(key, p)| (*key, p.as_str())).collect();
        let mut want = ["proj-a", "proj-b"].map(|p| (container_key(p), p));
        want.sort_unstable();
        assert_eq!(found, want);
    }
}
