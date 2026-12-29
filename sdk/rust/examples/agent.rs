//! Run against the synthetic page from tests/agent.py, or inspect two existing fleet sessions.
use browsercloud_agent::{Client, Open, Options, Step, Target};
use std::{env, error::Error};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    if let Ok(path) = env::var("LITE_FLEET_CONFIG") {
        let client = Client::from_fleet(path)?;
        let mut b = client.attach(&env::var("TEST_SESSION_B")?)?;
        let mut c = client.attach(&env::var("TEST_SESSION_C")?)?;
        let (one, two) = tokio::try_join!(b.observe(), c.observe())?;
        assert_eq!(one.node.as_deref(), Some("B"));
        assert_eq!(two.node.as_deref(), Some("C"));
        assert!(one.succeeded && two.succeeded);
        return Ok(());
    }
    let client = Client::new(
        &env::var("BROWSER_URL")?,
        &env::var("LITE_BOOTSTRAP_TOKEN")?,
    )?;
    let opts = Open {
        start_url: Some(env::var("TEST_PAGE")?),
        allowed_private_hosts: vec!["127.0.0.1".into()],
        ..Open::default()
    };
    let mut s = if env::var("TEST_CONTEXT").as_deref() == Ok("1") {
        client.open_context(opts).await?
    } else {
        client.open(opts).await?
    };
    let first = s.observe().await?;
    assert_eq!(first.view.mode, "full");
    assert!(first.view.more);
    let unchanged = s.observe().await?;
    assert_eq!(unchanged.view.mode, "diff");
    assert!(unchanged.view.items.is_empty() && s.elements().count() == 30);
    let editor = || Target::named("textbox", "Editor");
    let cleared = s
        .run(&[Step::type_text(editor(), "erase"), Step::clear(editor())])
        .await?;
    assert!(cleared.succeeded);
    assert!(s
        .elements()
        .any(|e| e.name.as_deref() == Some("Editor") && e.value.is_none()));
    let r = s
        .run(&[
            Step::type_text(editor(), "old"),
            Step::fill(editor(), "new"),
        ])
        .await?;
    assert!(r.succeeded, "{:?}", r.failed);
    assert!(r.for_model().get("cursor").is_none());
    let value = s
        .elements()
        .find(|e| e.name.as_deref() == Some("Editor"))
        .unwrap()
        .value
        .as_deref();
    assert_eq!(value, Some("new"));
    let submit = [
        Step::click(Target::named("button", "Submit")),
        Step::wait_title("done-new-1", 1500),
    ];
    let result = s.run_once("submit-1", &submit).await?;
    let duplicate = s.run_once("submit-1", &submit).await?;
    assert_eq!(result.view.cursor, duplicate.view.cursor);
    assert_eq!(duplicate.view.title, "done-new-1");
    assert!(result.succeeded && result.completed == 2);
    let filtered = s
        .turn(
            &[],
            Options {
                query: Some("Submit"),
                ..Options::default()
            },
        )
        .await?;
    assert!(filtered.view.reset && s.elements().count() == 1);
    let failed = s
        .run(&[
            Step::click(Target::named("button", "Missing")),
            Step::click(Target::named("button", "Other")),
        ])
        .await?;
    assert!(!failed.succeeded && failed.completed == 0);
    assert_eq!(failed.failed.unwrap().code, "LOCATOR_NOT_FOUND");
    assert_eq!(failed.view.title, "done-new-1");
    let n = env::var("SAMPLES")
        .unwrap_or_else(|_| "20".into())
        .parse::<usize>()?;
    let mut times = Vec::new();
    let mut model_bytes = Vec::new();
    for i in 0..=n {
        let text = format!("v{i}");
        let title = format!("done-{text}-{}", i + 2);
        let start = std::time::Instant::now();
        let reply = s
            .run(&[
                Step::type_text(editor(), &text),
                Step::click(Target::named("button", "Submit")),
                Step::wait_title(&title, 1500),
            ])
            .await?;
        assert!(reply.succeeded && reply.view.title == title);
        let bytes = reply.for_model().to_string().len();
        if i > 0 {
            times.push(start.elapsed().as_micros() as u64);
            model_bytes.push(bytes);
        }
    }
    times.sort_unstable();
    model_bytes.sort_unstable();
    println!(
        "{}",
        serde_json::json!({"samples":n, "p50_ms":(times[n/2]+times[(n-1)/2]) as f64/2000.,
        "p95_ms":times[(n*95).div_ceil(100)-1] as f64/1000.,"model_bytes_median":model_bytes[n/2]})
    );
    s.close().await?;
    Ok(())
}
