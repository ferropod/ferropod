#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

use ferropod::core::model::{TargetEnv, TokenScope};

#[derive(Arbitrary, Debug)]
struct ScopeInput {
    raw_scope: String,
    project_id: String,
    raw_json: Vec<u8>,
    raw_env: String,
}

fuzz_target!(|input: ScopeInput| {
    if let Ok(scope) = TokenScope::parse(&input.raw_scope) {
        let canonical = scope.as_str();
        let reparsed = TokenScope::parse(&canonical)
            .expect("canonical TokenScope::as_str() must always re-parse");
        assert_eq!(scope, reparsed);

        let _ = scope.allows_read();
        let _ = scope.allows_project_read(&input.project_id);
        let _ = scope.allows_project_write(&input.project_id);
        let _ = scope.allows_resource_read(Some(&input.project_id));
        let _ = scope.allows_resource_read(None);

        // Non-admin scopes must never grant write access to unowned global resources.
        if !scope.allows_admin() {
            assert!(!scope.allows_resource_write(None));
        }
    }

    if let Ok(scope_from_json) = serde_json::from_slice::<TokenScope>(&input.raw_json) {
        let _ = scope_from_json.as_str();
    }

    if let Ok(env) = TargetEnv::parse(&input.raw_env) {
        let reparsed = TargetEnv::parse(env.as_str()).expect("TargetEnv roundtrip must succeed");
        assert_eq!(env, reparsed);
    }
});
