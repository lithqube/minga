//! Issue #235: every restart setting `minga validate` accepts must also pass
//! the Docker round-trip check that `minga deploy` runs before it writes.

use minga_compose::LoadOptions;
use minga_scheduler::translate_project;
use minga_state::types::RestartCondition;

fn deploy_restart(service: &str) -> minga_state::types::RestartPolicy {
    let yaml = format!("name: edge\nservices:\n  web:\n    image: nginx\n{service}");
    let project = minga_compose::load(&yaml, &LoadOptions::default())
        .expect("compose should load")
        .project;
    let translated = translate_project(&project, "edge", None).expect("translate");
    let svc = &translated.services[0];
    minga_api::translate::docker_round_trip_check(svc).expect("round trip");
    svc.restart_policy.clone()
}

#[test]
fn zero_attempts_mean_unlimited_and_deploy() {
    for service in [
        "    restart: on-failure:0\n",
        "    deploy:\n      restart_policy:\n        condition: on-failure\n        max_attempts: 0\n",
    ] {
        let rp = deploy_restart(service);
        assert_eq!(rp.condition, RestartCondition::OnFailure, "{service}");
        assert_eq!(rp.max_attempts, None, "{service}");
    }
}

#[test]
fn empty_restart_is_unset() {
    let rp = deploy_restart("    restart: \"\"\n");
    assert_eq!(rp.condition, RestartCondition::Any);
}

#[test]
fn empty_condition_is_unset() {
    let rp = deploy_restart("    deploy:\n      restart_policy:\n        condition: \"\"\n");
    assert_eq!(rp.condition, RestartCondition::Any);
}

#[test]
fn restart_policy_block_decides_over_restart() {
    let rp = deploy_restart(
        "    restart: \"no\"\n    deploy:\n      restart_policy:\n        delay: 5s\n",
    );
    assert_eq!(rp.condition, RestartCondition::Any);
}
