//! Conditional creates on slots, and creates and replaces on the chain key, with races and sizes.
use crate::join::join_all;
use crate::kit::{
    Ctx, Outcome, blob, create, created, expect_absent, expect_item, refused_create,
    refused_replace, replace, replaced, show, slot, token, value,
};
use crate::page::{Want, expect_page};
use pulicat_core::{
    CasStore, PutIfAbsentOutcome, PutIfVersionOutcome, StoreKey, StoreValue, WriteError, chain_key,
};

/// Concurrent callers per race.
const RACERS: u8 = 16;

fn racer_values() -> Result<Vec<StoreValue>, String> {
    (0..RACERS).map(|i| value(&[i])).collect()
}

pub(crate) async fn create_once<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    let key = slot(101, 1);
    let (first, second) = (value(b"first")?, value(b"second")?);
    expect_absent(store, &key).await?;
    let version = created(store, &key, &first).await?;
    expect_item(store, &key, &first, Some(&version)).await?;
    refused_create(store, &key, &second).await?;
    expect_item(store, &key, &first, Some(&version)).await
}

pub(crate) async fn create_race_one_winner<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    let key = slot(102, 1);
    let values = racer_values()?;
    let results = join_all(
        values
            .iter()
            .map(|v| async { create(store, &key, v).await })
            .collect(),
    )
    .await;
    let mut winners = Vec::new();
    for (i, result) in results.into_iter().enumerate() {
        if let PutIfAbsentOutcome::Written(version) = result? {
            winners.push((i, version));
        }
    }
    let [(index, version)] = winners.as_slice() else {
        return Err(format!(
            "{RACERS} concurrent put_if_absent on {}: expected exactly one Written, got {}",
            show(&key),
            winners.len()
        ));
    };
    expect_item(store, &key, &values[*index], Some(version)).await
}

pub(crate) async fn slot_replace_refused<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    let key = slot(103, 1);
    let (first, second) = (value(b"first")?, value(b"second")?);
    let version = created(store, &key, &first).await?;
    match store
        .put_if_version(key.clone(), second, version.clone())
        .await
    {
        Err(WriteError::Unavailable) => {}
        other => {
            return Err(format!(
                "put_if_version {} on a slot with its current version: expected Err(Unavailable), got {other:?}",
                show(&key)
            ));
        }
    }
    expect_item(store, &key, &first, Some(&version)).await
}

pub(crate) async fn replace_on_matching_version<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.open("c-replace")?;
    let key = chain_key();
    let first = value(b"first")?;
    let mut versions = vec![created(store, &key, &first).await?];
    let mut latest = first;
    for round in 0..11 {
        latest = value(format!("replacement {round}").as_bytes())?;
        let current = &versions[versions.len() - 1];
        let next = replaced(store, &key, &latest, current).await?;
        if let Some(clash) = versions.iter().position(|v| *v == next) {
            return Err(format!(
                "put_if_version {} (replace {}) returned version {next:?}, which version {clash} of the key already had",
                show(&key),
                round + 1
            ));
        }
        if round == 0 {
            expect_item(store, &key, &latest, Some(&next)).await?;
        }
        versions.push(next);
    }
    expect_item(store, &key, &latest, versions.last()).await
}

pub(crate) async fn replace_refuses_wrong_version<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.open("c-stale")?;
    let key = chain_key();
    let (first, second, other) = (value(b"first")?, value(b"second")?, value(b"other")?);
    let v1 = created(store, &key, &first).await?;
    let v2 = replaced(store, &key, &second, &v1).await?;
    refused_replace(store, &key, &other, &v1, "a stale version").await?;
    let unissued = token(b"not a version")?;
    refused_replace(
        store,
        &key,
        &other,
        &unissued,
        "a token the store never issued",
    )
    .await?;
    expect_item(store, &key, &second, Some(&v2)).await?;

    let empty = &cx.open("c-absent")?;
    refused_replace(
        empty,
        &key,
        &other,
        &v2,
        "a version, on a key never written",
    )
    .await?;
    expect_absent(empty, &key).await
}

pub(crate) async fn replace_race_one_winner<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.open("c-replace-race")?;
    let key = chain_key();
    let version = created(store, &key, &value(b"first")?).await?;
    let values = racer_values()?;
    let results = join_all(
        values
            .iter()
            .map(|v| async { replace(store, &key, v, &version).await })
            .collect(),
    )
    .await;
    let mut winners = Vec::new();
    for (i, result) in results.into_iter().enumerate() {
        if let PutIfVersionOutcome::Written(next) = result? {
            winners.push((i, next));
        }
    }
    let [(index, next)] = winners.as_slice() else {
        return Err(format!(
            "{RACERS} concurrent put_if_version on {} with one version: expected exactly one Written, got {}",
            show(&key),
            winners.len()
        ));
    };
    expect_item(store, &key, &values[*index], Some(next)).await
}

/// A listing from `key` must show exactly the one item there.
async fn expect_listed<S: CasStore>(
    cx: &Ctx<'_, S>,
    store: &S,
    key: &StoreKey,
    value: &StoreValue,
) -> Outcome {
    let want = Want {
        key: key.clone(),
        value: value.clone(),
    };
    expect_page(cx, store, key, 5, &[want]).await
}

pub(crate) async fn value_sizes_round_trip<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    let empty_key = slot(106, 1);
    let empty = value(b"")?;
    let version = created(store, &empty_key, &empty).await?;
    expect_item(store, &empty_key, &empty, Some(&version)).await?;
    expect_listed(cx, store, &empty_key, &empty).await?;

    let big_key = slot(107, 1);
    let big = value(&blob(StoreValue::MAX_LEN, 0))?;
    let version = created(store, &big_key, &big).await?;
    expect_item(store, &big_key, &big, Some(&version)).await?;
    expect_listed(cx, store, &big_key, &big).await?;

    let chains = &cx.open("c-sizes")?;
    let chain = chain_key();
    let version = created(chains, &chain, &big).await?;
    expect_item(chains, &chain, &big, Some(&version)).await?;
    let bigger = value(&blob(StoreValue::MAX_LEN, 1))?;
    let version = replaced(chains, &chain, &bigger, &version).await?;
    expect_item(chains, &chain, &bigger, Some(&version)).await?;
    expect_listed(cx, chains, &chain, &bigger).await
}

pub(crate) async fn chain_key_works<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.open("c-chain")?;
    let key = chain_key();
    let (first, second) = (value(b"first chain")?, value(b"second chain")?);
    let c1 = created(store, &key, &first).await?;
    refused_create(store, &key, &first).await?;
    let c2 = replaced(store, &key, &second, &c1).await?;
    expect_item(store, &key, &second, Some(&c2)).await?;
    expect_listed(cx, store, &key, &second).await
}
