//! Reads that follow writes, and ordered, bounded, group-scoped listings.
use super::{payload_value, wants};
use crate::kit::{Ctx, Outcome, blob, created, expect_item, show, slot, value};
use crate::page::{Want, expect_page, list, page_through};
use pulicat_core::{CasStore, MAX_ENTRY_BYTES, StoreValue, chain_key};

pub(crate) async fn reads_see_acknowledged_writes<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    for pos in 1..=20 {
        let key = slot(801, pos);
        let first = payload_value(801, pos)?;
        let version = created(store, &key, &first).await?;
        expect_item(store, &key, &first, Some(&version)).await?;
        let only = [Want {
            key: key.clone(),
            value: first,
        }];
        expect_page(cx, store, &key, 5, &only).await?;
    }
    Ok(())
}

pub(crate) async fn listing_ordered_and_bounded<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    for pos in [5, 1, 3, 2, 4] {
        created(store, &slot(901, pos), &payload_value(901, pos)?).await?;
    }
    // Position 0 is missing, so the run from it is empty.
    expect_page(cx, store, &slot(901, 0), 10, &[]).await?;
    expect_page(cx, store, &slot(901, 1), 10, &wants(901, 1..=5)?).await?;
    expect_page(cx, store, &slot(901, 3), 10, &wants(901, 3..=5)?).await?;
    expect_page(cx, store, &slot(901, 1), 2, &wants(901, 1..=5)?).await?;
    expect_page(cx, store, &slot(901, 6), 3, &[]).await?;
    page_through(cx, store, &slot(901, 1), 2, &wants(901, 1..=5)?).await
}

pub(crate) async fn listing_stops_at_a_gap<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    for pos in [1, 2, 4] {
        created(store, &slot(1600, pos), &payload_value(1600, pos)?).await?;
    }
    // The run from 1 ends at the gap at 3: position 4 is never returned. The page may be exhausted
    // or a short page that is not; either way, the listing from the gap itself is empty.
    list(cx, store, &slot(1600, 1), 10, &wants(1600, 1..=2)?).await?;
    let (gap, _) = list(cx, store, &slot(1600, 3), 10, &[]).await?;
    if !gap.exhausted() {
        return Err("list_from(3) over a gap was not exhausted".into());
    }
    let (page, _) = list(cx, store, &slot(1600, 4), 10, &wants(1600, 4..=4)?).await?;
    if !page.exhausted() {
        return Err("list_from(4) over the last item was not exhausted".into());
    }
    Ok(())
}

pub(crate) async fn listing_pages_cover_everything_once<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    let mut expected = Vec::new();
    for pos in 1..=7_u8 {
        let item = Want {
            key: slot(1001, u64::from(pos)),
            value: value(&blob(MAX_ENTRY_BYTES, pos.wrapping_mul(31)))?,
        };
        created(store, &item.key, &item.value).await?;
        expected.push(item);
    }
    // Items of about 350 KiB: a backend that caps a page by size near 1 MB returns 3 of the 4
    // asked for, so this check exercises a short page.
    page_through(cx, store, &slot(1001, 1), 4, &expected).await
}

pub(crate) async fn listing_keeps_to_its_loglet<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    // The chain item lives in the same table as the slots; no listing of a loglet may return it.
    // It may already exist, which is fine.
    store
        .put_if_absent(chain_key(), value(b"a chain next to the slots")?)
        .await
        .map_err(|e| format!("put_if_absent chain returned {e:?}"))?;
    let loglets = [1100, 1101, 1102];
    for loglet in loglets {
        for pos in 1..=3 {
            created(store, &slot(loglet, pos), &payload_value(loglet, pos)?).await?;
        }
    }
    for loglet in loglets {
        expect_page(cx, store, &slot(loglet, 1), 10, &wants(loglet, 1..=3)?).await?;
        expect_page(cx, store, &slot(loglet, 2), 10, &wants(loglet, 2..=3)?).await?;
        let key = slot(loglet, 1);
        expect_item(store, &key, &payload_value(loglet, 1)?, None)
            .await
            .map_err(|e| format!("loglet {}: {e}", show(&key)))?;
    }
    Ok(())
}

pub(crate) async fn large_entries_page_through<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.main;
    let mut expected = Vec::new();
    for pos in 1..=4_u8 {
        let item = Want {
            key: slot(1500, u64::from(pos)),
            value: value(&blob(StoreValue::MAX_LEN, pos))?,
        };
        created(store, &item.key, &item.value).await?;
        expected.push(item);
    }
    // Four items of the largest size are over 1 MB together: a backend that cuts a page at about
    // that size returns fewer than the 10 asked for.
    page_through(cx, store, &slot(1500, 1), 10, &expected).await
}
