#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

use ferropod::core::crypto::Crypto;
use ferropod::gateway::blob_api::BlobQuery;

#[derive(Arbitrary, Debug)]
struct PresignInput {
    master_key: String,
    op: String,
    bucket: String,
    key: String,
    expires_at: i64,
    now_secs: i64,
    arbitrary_sig: String,
    tampered_op: String,
    tampered_bucket: String,
    tampered_key: String,
    nonce: Vec<u8>,
    ciphertext: Vec<u8>,
    query_json: Vec<u8>,
}

fuzz_target!(|input: PresignInput| {
    let crypto = Crypto::from_master_key(&input.master_key);
    let sig = crypto.sign_blob_op(&input.op, &input.bucket, &input.key, input.expires_at);

    let verify_res = crypto.verify_blob_op(
        &input.op,
        &input.bucket,
        &input.key,
        input.expires_at,
        &sig,
        input.now_secs,
    );
    if input.now_secs <= input.expires_at {
        assert!(verify_res.is_ok(), "valid unexpired signature must verify");
    } else {
        assert!(verify_res.is_err(), "expired signature must be rejected");
    }

    // Mutating any tuple component must fail verification when not identical.
    if input.tampered_op != input.op {
        assert!(crypto
            .verify_blob_op(
                &input.tampered_op,
                &input.bucket,
                &input.key,
                input.expires_at,
                &sig,
                input.expires_at,
            )
            .is_err());
    }
    if input.tampered_bucket != input.bucket {
        assert!(crypto
            .verify_blob_op(
                &input.op,
                &input.tampered_bucket,
                &input.key,
                input.expires_at,
                &sig,
                input.expires_at,
            )
            .is_err());
    }
    if input.tampered_key != input.key {
        assert!(crypto
            .verify_blob_op(
                &input.op,
                &input.bucket,
                &input.tampered_key,
                input.expires_at,
                &sig,
                input.expires_at,
            )
            .is_err());
    }

    // Arbitrary signature strings and ciphertexts must never panic.
    let _ = crypto.verify_blob_op(
        &input.op,
        &input.bucket,
        &input.key,
        input.expires_at,
        &input.arbitrary_sig,
        input.now_secs,
    );
    let _ = crypto.decrypt_secret(&input.nonce, &input.ciphertext);
    let _ = serde_json::from_slice::<BlobQuery>(&input.query_json);
});
