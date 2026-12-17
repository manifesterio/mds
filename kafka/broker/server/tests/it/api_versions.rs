use crate::common::{Serving, advertised_ranges};

#[tokio::test(start_paused = true)]
async fn the_answer_lists_the_advertised_apis_at_every_version() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let expected = advertised_ranges();
    assert!(!expected.is_empty(), "ApiVersions must be advertised");
    for version in 0..=4 {
        let (correlation_id, answer) = conn.api_versions(version, 40 + i32::from(version)).await;
        assert_eq!(correlation_id, 40 + i32::from(version));
        assert_eq!(answer.error_code, 0, "error code at v{version}");
        let ranges: Vec<(i16, i16, i16)> = answer
            .api_keys
            .unwrap_or_default()
            .iter()
            .map(|k| (k.api_key, k.min_version, k.max_version))
            .collect();
        assert_eq!(ranges, expected, "keys at v{version}");
    }
}
