mod support;

use support::chart::rendered_jobs_env;
use support::fixture::{JobsFixture, Knobs};

#[tokio::test]
async fn the_binary_boots_with_the_environment_the_chart_renders_by_default() {
    let chart_env = rendered_jobs_env();
    for (name, value) in &chart_env {
        match name.as_str() {
            "JOBS_QUOTA_ENABLED" => assert_eq!(value, "false", "quota is off by default"),
            "JOBS_QUOTA_ENFORCEMENT" => assert_eq!(value, "STOP_NEW_TOP_JOBS"),
            _ => assert!(
                value.chars().all(|character| character.is_ascii_digit()),
                "{name} renders as a plain integer, not `{value}`"
            ),
        }
    }
    assert!(
        chart_env
            .iter()
            .any(|(name, _)| name == "JOBS_QUOTA_ENABLED"),
        "the chart renders the quota settings"
    );

    let fixture = JobsFixture::start_with(Knobs {
        chart_env,
        ..Knobs::default()
    })
    .await;

    fixture.shutdown().await;
}
