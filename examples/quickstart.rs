use strata::{BlobKey, StrataStore, StrataStoreConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let open = || {
        StrataStore::open(
            StrataStoreConfig::new(root.path(), "demo"),
            Default::default(),
        )
    };
    let key = BlobKey::new(b"photo".to_vec())?;
    let shard = 7;

    let store = open()?;
    store.add_shard(shard)?;
    let expiry = store.current_epoch()? + 1;
    let mut batch = store.batch();
    batch.set_blob_lifetime(key.clone(), expiry);
    batch.put(shard, key.clone(), &b"hello"[..]);
    batch.write()?;
    store.sync()?;
    drop(store);

    let store = open()?;
    let value = store.get_from_shard(shard, &key)?;
    assert_eq!(value.as_deref(), Some(&b"hello"[..]));
    println!("Epoch {}: photo survived a restart", store.current_epoch()?);

    let (epoch, _) = store.increment_epoch()?;
    assert_eq!(epoch, expiry);
    assert!(store.get_from_shard(shard, &key)?.is_none());
    println!("Epoch {epoch}: photo has expired");
    Ok(())
}
