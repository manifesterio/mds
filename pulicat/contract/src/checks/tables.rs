//! Isolation between virtual tables, and what the store reports when storage is missing or an
//! answer is lost.
use crate::kit::{Ctx, Outcome, created, expect_item, fetch, show, slot, stored_at, token, value};
use crate::page::{Want, expect_page};
use pulicat_core::{CasStore, ReadError, WriteError, chain_key};

pub(crate) async fn virtual_tables_isolated<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let neighbour = cx.open("other")?;
    let (main, neighbour) = (&cx.main, &neighbour);
    let key = slot(1200, 1);
    let (mine, theirs) = (value(b"main table")?, value(b"neighbour table")?);
    let main_version = created(main, &key, &mine).await?;
    let neighbour_version = created(neighbour, &key, &theirs)
        .await
        .map_err(|e| format!("neighbour table: {e}"))?;
    expect_item(main, &key, &mine, Some(&main_version)).await?;
    expect_item(neighbour, &key, &theirs, Some(&neighbour_version)).await?;
    let from = slot(1200, 1);
    for (store, item) in [(main, &mine), (neighbour, &theirs)] {
        let only = [Want {
            key: key.clone(),
            value: item.clone(),
        }];
        expect_page(cx, store, &from, 10, &only).await?;
    }

    let chain = chain_key();
    let (main_chain, neighbour_chain) = (value(b"main chain")?, value(b"neighbour chain")?);
    let _ = main
        .put_if_absent(chain.clone(), main_chain)
        .await
        .map_err(|e| format!("put_if_absent chain on main returned {e:?}"))?;
    let (before, before_version) = stored_at(main, &chain).await?;
    let version = created(neighbour, &chain, &neighbour_chain)
        .await
        .map_err(|e| format!("neighbour table chain: {e}"))?;
    expect_item(neighbour, &chain, &neighbour_chain, Some(&version)).await?;
    expect_item(main, &chain, &before, Some(&before_version))
        .await
        .map_err(|e| format!("after the neighbour wrote its chain: {e}"))
}

pub(crate) async fn missing_storage_unavailable<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.stores.missing;
    let key = slot(1300, 1);
    let item = value(b"nowhere")?;
    let wrote = store.put_if_absent(key.clone(), item.clone()).await;
    if wrote != Err(WriteError::Unavailable) {
        return Err(format!(
            "put_if_absent on missing storage: expected Unavailable, got {wrote:?}"
        ));
    }
    let replaced = store
        .put_if_version(chain_key(), item, token(&[0; 8])?)
        .await;
    if replaced != Err(WriteError::Unavailable) {
        return Err(format!(
            "put_if_version on missing storage: expected Unavailable, got {replaced:?}"
        ));
    }
    let read = store.get(key.clone()).await;
    if read != Err(ReadError::Unavailable) {
        return Err(format!(
            "get on missing storage: expected Unavailable, got {read:?}"
        ));
    }
    let listed = store.list_from(key, one_to_five()).await;
    if listed != Err(ReadError::Unavailable) {
        return Err(format!(
            "list_from on missing storage: expected Unavailable, got {listed:?}"
        ));
    }
    Ok(())
}

fn one_to_five() -> pulicat_core::ListLimit {
    pulicat_core::ListLimit::new(std::num::NonZeroU32::MIN.saturating_add(4))
}

pub(crate) async fn lost_answer_indeterminate<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let main = &cx.main;
    let impatient = cx.impatient("main")?;
    let k1 = slot(1400, 1);
    let lost = value(b"lost")?;
    let wrote = impatient.put_if_absent(k1.clone(), lost.clone()).await;
    if wrote != Err(WriteError::Indeterminate) {
        return Err(format!(
            "put_if_absent {} when no answer arrives: expected Indeterminate, got {wrote:?}",
            show(&k1)
        ));
    }
    if let Some(found) = fetch(main, &k1).await?
        && found.value() != &lost
    {
        return Err(format!(
            "get {} after a lost create: expected nothing or {lost:?}, got {:?}",
            show(&k1),
            found.value()
        ));
    }

    let (patient, impatient_chain) = (cx.open("c-lost")?, cx.impatient("c-lost")?);
    let k2 = chain_key();
    let (original, lost2) = (value(b"original")?, value(b"lost2")?);
    let version = created(&patient, &k2, &original).await?;
    let replaced = impatient_chain
        .put_if_version(k2.clone(), lost2.clone(), version.clone())
        .await;
    if replaced != Err(WriteError::Indeterminate) {
        return Err(format!(
            "put_if_version {} when no answer arrives: expected Indeterminate, got {replaced:?}",
            show(&k2)
        ));
    }
    let (now, now_version) = stored_at(&patient, &k2).await?;
    let unchanged = now == original && now_version == version;
    let applied = now == lost2 && now_version != version;
    if !unchanged && !applied {
        return Err(format!(
            "get {} after a lost replace: expected the original value with its version or the new value with a new version, got {now:?} with {now_version:?}",
            show(&k2)
        ));
    }

    if let Ok(found) = impatient.get(k1.clone()).await {
        return Err(format!(
            "get {} when no answer arrives: expected an error, got {found:?}",
            show(&k1)
        ));
    }
    if let Ok(page) = impatient.list_from(k1.clone(), one_to_five()).await {
        return Err(format!(
            "list_from {} when no answer arrives: expected an error, got {} items",
            show(&k1),
            page.items().len()
        ));
    }
    Ok(())
}
