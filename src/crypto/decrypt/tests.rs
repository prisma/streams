use super::*;
#[test]
fn e03_one_decryptor_preserves_mixed_legacy_new_frames_and_decoded_bounds() {
    let subkey = [7; 32];
    let segment = [8; 16];
    let decoder = FrameDecryptor::new(&subkey, &segment);
    let payload = vec![b'x'; 1024];
    let frames = [FrameCompression::Disabled, FrameCompression::ZstdLevel1].map(|c| {
        FrameCipher::new(&subkey, &segment, c).encrypt(&segment, 0, 1000, 0, "k", &payload)
    });
    for _ in 0..3 {
        for raw in &frames {
            let frame = decode_frame(raw).unwrap();
            assert_eq!(
                decoder.decrypt(&frame, raw, 1024).unwrap().unwrap(),
                payload
            );
            assert!(decoder.decrypt(&frame, raw, 1023).unwrap().is_none());
            let mut tampered = raw.clone();
            *tampered.last_mut().unwrap() ^= 1;
            assert!(
                decoder
                    .decrypt(&decode_frame(&tampered).unwrap(), &tampered, 1024)
                    .is_err()
            );
        }
    }
    assert!(decoder.current.get().is_some());
}
