//! Listings: the rules a page must follow, and a loop that reads a whole group page by page.
use crate::kit::{Ctx, show};
use pulicat_core::{
    CasStore, ListLimit, LogPos, LogletId, LogletLayout, Page, StoreKey, StoreValue,
};
use std::num::NonZeroU32;

/// An item a listing is expected to return.
#[derive(Clone, Debug)]
pub(crate) struct Want {
    pub(crate) key: StoreKey,
    pub(crate) value: StoreValue,
}

/// Checks `page` against the rules for a listing from `from` with `limit`, where `expected` is
/// the run of the group's items at consecutive positions starting exactly at `from`, in ascending
/// order. Returns how many items the page holds.
fn validate(page: &Page, from: &StoreKey, limit: u32, expected: &[Want]) -> Result<usize, String> {
    let items = page.items();
    let cap = usize::try_from(limit).unwrap_or(usize::MAX);
    if items.len() > cap {
        return Err(format!("{} items, more than the limit", items.len()));
    }
    if let Some(first) = items.first().filter(|i| i.key() < from) {
        return Err(format!(
            "item {} is before the start key",
            show(first.key())
        ));
    }
    if let Some(pair) = items.windows(2).find(|w| w[0].key() >= w[1].key()) {
        return Err(format!(
            "items out of order: {} then {}",
            show(pair[0].key()),
            show(pair[1].key())
        ));
    }
    if let Some(outside) = items.iter().find(|i| i.key().group() != from.group()) {
        return Err(format!(
            "item {} is outside the group of {}",
            show(outside.key()),
            show(from)
        ));
    }
    if let Some(first) = items.first().filter(|i| i.key() != from) {
        return Err(format!(
            "the page starts at {}, not at the start key",
            show(first.key())
        ));
    }
    for pair in items.windows(2) {
        let next = after(pair[0].key())?;
        if pair[1].key() != &next {
            return Err(format!(
                "item {} follows {}, but the next position is {}",
                show(pair[1].key()),
                show(pair[0].key()),
                show(&next)
            ));
        }
    }
    let mine = items.len();
    if let Some(extra) = items.get(expected.len()) {
        return Err(format!("unexpected item {}", show(extra.key())));
    }
    for (got, want) in items.iter().take(mine).zip(expected) {
        if got.key() != &want.key {
            return Err(format!(
                "expected item {}, got {}",
                show(&want.key),
                show(got.key())
            ));
        }
        if got.value() != &want.value {
            return Err(format!(
                "item {}: expected value {:?}, got {:?}",
                show(got.key()),
                want.value,
                got.value()
            ));
        }
    }
    if mine == 0
        && let Some(next) = expected.first()
    {
        return Err(format!(
            "no item of the run although {} remain, starting at {}",
            expected.len(),
            show(&next.key)
        ));
    }
    if page.exhausted() && mine != expected.len() {
        return Err(format!(
            "exhausted after {mine} items of the run, but {} exist",
            expected.len()
        ));
    }
    Ok(mine)
}

/// One `list_from` call, checked against `expected`. Returns the page and how many of its items
/// belong to the group.
pub(crate) async fn list<S: CasStore>(
    cx: &Ctx<'_, S>,
    store: &S,
    from: &StoreKey,
    limit: u32,
    expected: &[Want],
) -> Result<(Page, usize), String> {
    let describe = || format!("list_from({}, limit {limit})", show(from));
    let nonzero = NonZeroU32::new(limit).ok_or("a listing needs a limit of at least 1")?;
    let page = store
        .list_from(from.clone(), ListLimit::new(nonzero))
        .await
        .map_err(|e| format!("{} returned {e:?}", describe()))?;
    if !page.exhausted() && page.items().len() < usize::try_from(limit).unwrap_or(usize::MAX) {
        cx.count_short_page();
    }
    let mine =
        validate(&page, from, limit, expected).map_err(|e| format!("{}: {e}", describe()))?;
    Ok((page, mine))
}

/// A single listing that must be valid.
pub(crate) async fn expect_page<S: CasStore>(
    cx: &Ctx<'_, S>,
    store: &S,
    from: &StoreKey,
    limit: u32,
    expected: &[Want],
) -> Result<(), String> {
    list(cx, store, from, limit, expected).await.map(|_| ())
}

/// The slot key of the position after the one `key` holds, in the same loglet.
fn after(key: &StoreKey) -> Result<StoreKey, String> {
    let not_slot = || format!("paging is defined only for slot keys, not {}", show(key));
    let text = std::str::from_utf8(key.as_bytes()).map_err(|_| not_slot())?;
    let (loglet, _) = text.split_once('/').ok_or_else(not_slot)?;
    let loglet = loglet.parse::<u64>().map_err(|_| not_slot())?;
    let layout = LogletLayout::new(LogletId::new(loglet), LogPos::new(0));
    let pos = layout.pos_of(key).ok_or_else(not_slot)?;
    let next = pos
        .get()
        .checked_add(1)
        .ok_or_else(|| format!("no position after {}", show(key)))?;
    Ok(layout.slot_key(LogPos::new(next)))
}

/// Reads from `from` with `limit` until a page is exhausted, continuing after the last item of
/// the group each time. The items read must be exactly `expected`, once each, in order.
pub(crate) async fn page_through<S: CasStore>(
    cx: &Ctx<'_, S>,
    store: &S,
    from: &StoreKey,
    limit: u32,
    expected: &[Want],
) -> Result<(), String> {
    let mut start = from.clone();
    let mut read = 0;
    for _ in 0..expected.len() + 2 {
        let remaining = expected.get(read..).unwrap_or_default();
        let (page, mine) = list(cx, store, &start, limit, remaining).await?;
        read += mine;
        if page.exhausted() {
            return Ok(());
        }
        if let Some(last) = page
            .items()
            .get(mine.saturating_sub(1))
            .filter(|_| mine > 0)
        {
            start = after(last.key())?;
        }
    }
    Err(format!(
        "paging through {} items from {} with limit {limit} had not ended after {} calls",
        expected.len(),
        show(from),
        expected.len() + 2
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kit::{slot, value};
    use pulicat_core::{StoreVersion, Stored};

    fn item(loglet: u64, pos: u64, text: &str) -> Stored {
        let version = StoreVersion::try_from(vec![1]).unwrap();
        Stored::new(slot(loglet, pos), value(text.as_bytes()).unwrap(), version)
    }

    fn want(loglet: u64, pos: u64, text: &str) -> Want {
        Want {
            key: slot(loglet, pos),
            value: value(text.as_bytes()).unwrap(),
        }
    }

    /// Positions `1..=n` of loglet 7, each holding "v<pos>".
    fn wanted(n: u64) -> Vec<Want> {
        (1..=n).map(|p| want(7, p, &format!("v{p}"))).collect()
    }

    fn got(positions: &[u64]) -> Vec<Stored> {
        positions
            .iter()
            .map(|p| item(7, *p, &format!("v{p}")))
            .collect()
    }

    fn check(
        items: Vec<Stored>,
        exhausted: bool,
        limit: u32,
        expected: &[Want],
    ) -> Result<usize, String> {
        validate(&Page::new(items, exhausted), &slot(7, 1), limit, expected)
    }

    #[test]
    fn a_full_page_is_valid() {
        assert_eq!(check(got(&[1, 2, 3]), true, 5, &wanted(3)), Ok(3));
    }

    #[test]
    fn a_short_page_that_is_not_exhausted_is_valid() {
        assert_eq!(check(got(&[1, 2]), false, 5, &wanted(4)), Ok(2));
    }

    #[test]
    fn an_empty_exhausted_page_is_valid_when_nothing_is_expected() {
        assert_eq!(check(Vec::new(), true, 5, &[]), Ok(0));
    }

    #[test]
    fn out_of_order_items_are_refused() {
        assert!(check(got(&[2, 1]), false, 5, &wanted(2)).is_err());
    }

    #[test]
    fn an_item_before_the_start_key_is_refused() {
        let page = Page::new(got(&[1, 2]), false);
        assert!(validate(&page, &slot(7, 2), 5, &wanted(2)[1..]).is_err());
    }

    #[test]
    fn more_items_than_the_limit_are_refused() {
        assert!(check(got(&[1, 2, 3]), false, 2, &wanted(3)).is_err());
    }

    #[test]
    fn a_skipped_item_is_refused() {
        assert!(check(got(&[1, 3]), false, 5, &wanted(3)).is_err());
    }

    #[test]
    fn a_page_starting_after_the_start_key_is_refused() {
        assert!(check(got(&[2, 3]), false, 5, &wanted(3)[1..]).is_err());
    }

    #[test]
    fn a_page_that_skips_a_position_is_refused() {
        assert!(check(got(&[1, 2, 4]), false, 5, &wanted(4)).is_err());
    }

    #[test]
    fn a_run_of_consecutive_positions_is_valid() {
        assert_eq!(check(got(&[1, 2, 3, 4]), true, 5, &wanted(4)), Ok(4));
    }

    #[test]
    fn an_empty_exhausted_page_for_a_missing_start_is_valid() {
        let page = Page::new(Vec::new(), true);
        assert_eq!(validate(&page, &slot(7, 3), 5, &[]), Ok(0));
    }

    #[test]
    fn a_wrong_value_is_refused() {
        let items = vec![item(7, 1, "v1"), item(7, 2, "changed")];
        assert!(check(items, false, 5, &wanted(2)).is_err());
    }

    #[test]
    fn exhausting_early_is_refused() {
        assert!(check(got(&[1, 2]), true, 5, &wanted(3)).is_err());
    }

    #[test]
    fn a_page_that_runs_on_into_the_next_loglet_is_refused() {
        let mut items = got(&[1, 2]);
        items.push(item(8, 1, "other"));
        assert!(check(items, false, 5, &wanted(2)).is_err());
    }

    #[test]
    fn a_page_past_the_end_of_the_group_returning_another_loglets_items_is_refused() {
        let page = Page::new(vec![item(8, 1, "other")], true);
        assert!(validate(&page, &slot(7, 9), 5, &[]).is_err());
    }

    #[test]
    fn a_page_for_a_missing_loglet_returning_chain_is_refused() {
        let chain = Stored::new(
            pulicat_core::chain_key(),
            value(b"chain").unwrap(),
            StoreVersion::try_from(vec![1]).unwrap(),
        );
        let page = Page::new(vec![chain], true);
        assert!(validate(&page, &slot(9, 0), 5, &[]).is_err());
    }

    #[test]
    fn paging_continues_from_the_next_slot_key() {
        assert_eq!(after(&slot(7, 4)), Ok(slot(7, 5)));
        let chain = StoreKey::try_from(b"chain".to_vec()).unwrap();
        assert!(after(&chain).is_err());
    }
}
