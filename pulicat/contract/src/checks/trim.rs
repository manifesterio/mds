//! Deleting the keys of a trimmed loglet: exactly the named run goes, nothing else does.
use crate::kit::{Ctx, Outcome, blob, created, expect_absent, expect_item, show, slot, value};
use pulicat_core::{CasStore, ListLimit, StoreKey, TrimError, TrimStore, chain_key};

/// The first key of a loglet the checks never fill, to tell a refusal from a missing key.
const FAR: u64 = 1_000_000;

/// Creates the usual payload at each of `positions` of `loglet`.
async fn fill<S: CasStore>(
    store: &S,
    loglet: u64,
    positions: impl IntoIterator<Item = u64>,
) -> Outcome {
    for pos in positions {
        let item = value(&crate::kit::payload(loglet, pos))?;
        created(store, &slot(loglet, pos), &item).await?;
    }
    Ok(())
}

/// Every position of `positions` of `loglet` holds its usual payload.
async fn present<S: CasStore>(
    store: &S,
    loglet: u64,
    positions: impl IntoIterator<Item = u64>,
) -> Outcome {
    for pos in positions {
        let item = value(&crate::kit::payload(loglet, pos))?;
        expect_item(store, &slot(loglet, pos), &item, None).await?;
    }
    Ok(())
}

/// No position of `positions` of `loglet` holds anything.
async fn absent<S: CasStore>(
    store: &S,
    loglet: u64,
    positions: impl IntoIterator<Item = u64>,
) -> Outcome {
    for pos in positions {
        expect_absent(store, &slot(loglet, pos)).await?;
    }
    Ok(())
}

async fn trim<S: TrimStore>(store: &S, from: &StoreKey, to: &StoreKey) -> Outcome {
    store
        .delete_run(from.clone(), to.clone())
        .await
        .map_err(|e| format!("delete_run {}..={} returned {e:?}", show(from), show(to)))
}

async fn trim_run<S: TrimStore>(store: &S, loglet: u64, from: u64, to: u64) -> Outcome {
    trim(store, &slot(loglet, from), &slot(loglet, to)).await
}

/// `delete_run` must refuse the range and change nothing.
async fn refused<S: TrimStore>(store: &S, from: &StoreKey, to: &StoreKey) -> Outcome {
    match store.delete_run(from.clone(), to.clone()).await {
        Err(TrimError::Refused) => Ok(()),
        other => Err(format!(
            "delete_run {}..={}: expected Refused, got {other:?}",
            show(from),
            show(to)
        )),
    }
}

/// The listing from `from` is empty.
async fn nothing_listed<S: CasStore>(store: &S, from: &StoreKey) -> Outcome {
    let limit = ListLimit::new(std::num::NonZeroU32::MIN.saturating_add(9));
    let page = store
        .list_from(from.clone(), limit)
        .await
        .map_err(|e| format!("list_from {} returned {e:?}", show(from)))?;
    if page.items().is_empty() {
        Ok(())
    } else {
        Err(format!(
            "list_from {}: expected nothing, found {} items",
            show(from),
            page.items().len()
        ))
    }
}

pub(crate) async fn trim_deletes_exactly_the_range<S: CasStore + TrimStore>(
    cx: &Ctx<'_, S>,
) -> Outcome {
    let store = &cx.open("trim-exact")?;
    let (mine, other) = (5001, 5002);
    fill(store, mine, 0..=20).await?;
    fill(store, other, 5..=15).await?;
    created(store, &chain_key(), &value(&blob(40, 3))?).await?;
    trim_run(store, mine, 5, 15).await?;
    absent(store, mine, 5..=15).await?;
    present(store, mine, 0..=4)
        .await
        .map_err(|e| format!("below the range: {e}"))?;
    present(store, mine, 16..=20)
        .await
        .map_err(|e| format!("above the range: {e}"))?;
    present(store, other, 5..=15)
        .await
        .map_err(|e| format!("another loglet: {e}"))?;
    expect_item(store, &chain_key(), &value(&blob(40, 3))?, None)
        .await
        .map_err(|e| format!("the chain key: {e}"))
}

pub(crate) async fn trim_is_idempotent<S: CasStore + TrimStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.open("trim-twice")?;
    let loglet = 5010;
    fill(store, loglet, 0..=9).await?;
    fill(store, loglet, 20..=21).await?;
    trim_run(store, loglet, 0, 9).await?;
    trim_run(store, loglet, 0, 9)
        .await
        .map_err(|e| format!("the second delete: {e}"))?;
    absent(store, loglet, 0..=9).await?;
    present(store, loglet, 20..=21).await?;
    trim_run(store, 5011, 0, 30)
        .await
        .map_err(|e| format!("a loglet that never existed: {e}"))
}

pub(crate) async fn trim_range_with_missing_keys_succeeds<S: CasStore + TrimStore>(
    cx: &Ctx<'_, S>,
) -> Outcome {
    let store = &cx.open("trim-gaps")?;
    let loglet = 5020;
    for pos in [2, 3, 7, 11, 12] {
        fill(store, loglet, [pos]).await?;
    }
    fill(store, loglet, [30]).await?;
    trim_run(store, loglet, 0, 15).await?;
    absent(store, loglet, 0..=15).await?;
    present(store, loglet, [30]).await
}

pub(crate) async fn trim_removes_keys_from_reads<S: CasStore + TrimStore>(
    cx: &Ctx<'_, S>,
) -> Outcome {
    let store = &cx.open("trim-reads")?;
    let loglet = 5030;
    fill(store, loglet, 0..=12).await?;
    trim_run(store, loglet, 0, 12).await?;
    for pos in 0..=12 {
        expect_absent(store, &slot(loglet, pos)).await?;
    }
    nothing_listed(store, &slot(loglet, 0)).await
}

pub(crate) async fn trim_crosses_batches<S: CasStore + TrimStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.open("trim-long")?;
    let (loglet, sealed) = (5040, 120);
    fill(store, loglet, 0..sealed).await?;
    created(store, &slot(loglet, sealed), &value(b"sealed")?).await?;
    fill(store, 5041, 0..=2).await?;
    trim_run(store, loglet, 0, sealed).await?;
    absent(store, loglet, 0..=sealed).await?;
    nothing_listed(store, &slot(loglet, 0)).await?;
    present(store, 5041, 0..=2).await
}

pub(crate) async fn trim_refuses_bad_ranges<S: CasStore + TrimStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.open("trim-refused")?;
    let (a, b) = (5050, 5051);
    fill(store, a, 0..=10).await?;
    fill(store, b, 0..=10).await?;
    let chain_item = value(&blob(24, 9))?;
    created(store, &chain_key(), &chain_item).await?;
    let not_a_slot = StoreKey::try_from(b"not-a-slot".to_vec())
        .map_err(|e| format!("test key rejected: {e:?}"))?;
    let chain = chain_key();
    let cases = [
        ("the chain key alone", chain.clone(), chain.clone()),
        ("a slot up to the chain key", slot(a, 0), chain.clone()),
        ("the chain key up to a slot", chain, slot(a, 10)),
        ("two loglets", slot(a, 0), slot(b, 10)),
        ("an upside-down range", slot(a, 8), slot(a, 2)),
        (
            "a key that is no slot",
            not_a_slot.clone(),
            not_a_slot.clone(),
        ),
        ("a slot up to a key that is no slot", slot(a, 0), not_a_slot),
    ];
    for (what, from, to) in &cases {
        refused(store, from, to)
            .await
            .map_err(|e| format!("{what}: {e}"))?;
    }
    present(store, a, 0..=10)
        .await
        .map_err(|e| format!("after the refusals: {e}"))?;
    present(store, b, 0..=10)
        .await
        .map_err(|e| format!("after the refusals: {e}"))?;
    expect_item(store, &cases[0].1, &chain_item, None)
        .await
        .map_err(|e| format!("after the refusals, the chain key: {e}"))?;
    expect_absent(store, &slot(a, FAR)).await
}

pub(crate) async fn trim_leaves_other_virtual_tables<S: CasStore + TrimStore>(
    cx: &Ctx<'_, S>,
) -> Outcome {
    let (mine, theirs) = (cx.open("trim-vt-a")?, cx.open("trim-vt-b")?);
    let loglet = 5060;
    fill(&mine, loglet, 0..=10).await?;
    fill(&theirs, loglet, 0..=10).await?;
    trim_run(&mine, loglet, 0, 10).await?;
    absent(&mine, loglet, 0..=10).await?;
    present(&theirs, loglet, 0..=10)
        .await
        .map_err(|e| format!("another virtual table: {e}"))
}
