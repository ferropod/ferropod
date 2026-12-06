#![no_main]

use libfuzzer_sys::fuzz_target;

use ferropod::core::model::{
    AiProviderOpts, Bindings, BucketOpts, EnqueueOpts, JobOutcome, LogEntry, PlatformSettingsPatch,
    ProjectOpts, RouteOpts, SearchIndexOpts, SearchQueryInput, SqlValue,
};

fuzz_target!(|data: &[u8]| {
    if let Ok(val) = serde_json::from_slice::<Bindings>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<SqlValue>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<SearchQueryInput>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<SearchIndexOpts>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<EnqueueOpts>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<JobOutcome>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<BucketOpts>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<ProjectOpts>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<RouteOpts>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<AiProviderOpts>(data) {
        let _ = serde_json::to_value(&val);
    }
    if let Ok(val) = serde_json::from_slice::<PlatformSettingsPatch>(data) {
        let _ = val.confirm_lockout_risk;
    }
    if let Ok(val) = serde_json::from_slice::<LogEntry>(data) {
        let _ = serde_json::to_value(&val);
    }
});
