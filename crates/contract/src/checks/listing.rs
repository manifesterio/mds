//! Reads that follow writes, and ordered, bounded, group-scoped listings.
use super::{payload_value, wants};
use crate::kit::{Ctx, Outcome, blob, created, expect_item, replaced, show, slot, value};
use crate::page::{Want, expect_page, page_through};
use pulicat_core::{CasStore, MAX_ENTRY_BYTES};

pub(crate) async fn reads_see_acknowledged_writes<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.stores.main;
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
        if pos % 5 == 0 {
            let second = value(format!("replaced {pos}").as_bytes())?;
            let next = replaced(store, &key, &second, &version).await?;
            expect_item(store, &key, &second, Some(&next)).await?;
        }
    }
    Ok(())
}

pub(crate) async fn listing_ordered_and_bounded<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.stores.main;
    for pos in [5, 1, 3, 2, 4] {
        created(store, &slot(901, pos), &payload_value(901, pos)?).await?;
    }
    expect_page(cx, store, &slot(901, 0), 10, &wants(901, 1..=5)?).await?;
    expect_page(cx, store, &slot(901, 3), 10, &wants(901, 3..=5)?).await?;
    expect_page(cx, store, &slot(901, 0), 2, &wants(901, 1..=5)?).await?;
    expect_page(cx, store, &slot(901, 6), 3, &[]).await?;
    page_through(cx, store, &slot(901, 0), 2, &wants(901, 1..=5)?).await
}

pub(crate) async fn listing_pages_cover_everything_once<S: CasStore>(cx: &Ctx<'_, S>) -> Outcome {
    let store = &cx.stores.main;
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
    let store = &cx.stores.main;
    let loglets = [1100, 1101, 1102];
    for loglet in loglets {
        for pos in 1..=3 {
            created(store, &slot(loglet, pos), &payload_value(loglet, pos)?).await?;
        }
    }
    for loglet in loglets {
        expect_page(cx, store, &slot(loglet, 0), 10, &wants(loglet, 1..=3)?).await?;
        expect_page(cx, store, &slot(loglet, 2), 10, &wants(loglet, 2..=3)?).await?;
        let key = slot(loglet, 1);
        expect_item(store, &key, &payload_value(loglet, 1)?, None)
            .await
            .map_err(|e| format!("loglet {}: {e}", show(&key)))?;
    }
    Ok(())
}
