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

#[test]
fn decode_frame_accepts_minimal_39_byte_frame_and_rejects_shorter() {
    let mut min_frame = [0u8; 39];
    min_frame[0] = FRAME_VER;
    let decoded = decode_frame(&min_frame).expect("39-byte zero-rk zero-ct frame must decode");
    assert_eq!(decoded.header_len, 35);
    assert_eq!(decoded.header.routing_key, "");
    assert!(decoded.ciphertext.is_empty());
    assert_eq!(decoded.ver, FRAME_VER);
    assert!(decode_frame(&min_frame[..38]).is_none());
    assert!(decode_frame(&[]).is_none());
}
