use super::*;
impl CommitTransaction<'_> {
    #[expect(
        clippy::too_many_lines,
        reason = "CommitTransaction::append; the append validates, seals, accepts and bills in the order the commit contract promises; splitting it would hide which check each rejection comes from"
    )]
    #[expect(
        clippy::let_underscore_must_use,
        reason = "CommitTransaction::append; an appender that gave up before its reply has no receiver; a handled send would only restate that the request was abandoned"
    )]
    #[expect(
        clippy::unwrap_used,
        reason = "CommitTransaction::append; a poisoned handle state may hold a partially applied tail (the seal-fence check it calls answers its own refusals, Internal for an unreadable fence); recovering it could accept an append against a boundary that was never committed"
    )]
    #[expect(
        clippy::excessive_nesting,
        reason = "CommitTransaction::append; the append nests the producer chain load inside the first-sight branch of the producer plane; flattening it would separate the load from the plane it seeds"
    )]
    pub(super) async fn append(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        req: AppendReq,
    ) {
        #[cfg(test)]
        self.client_append_hashes.insert(hash);
        if let Some(pr) = &req.producer {
            let plane = (req.key_hash, pr.id.clone());
            if !local.producer.rows.contains_key(&plane) {
                let shared = {
                    let st = local.handle.state.lock().unwrap();
                    st.producers.get(&plane).copied()
                };
                let loaded = match shared {
                    Some(v) => Some(v),
                    None => match self
                        .engine
                        .load_producer_chain(&hash, &req.producer_lineage, &req.key_hash, &pr.id)
                        .await
                    {
                        Ok(v) => v,
                        Err(e) => {
                            let _ = req.resp.send(Err(AppendErr::Internal(e.to_string())));
                            return;
                        }
                    },
                };
                if let Some(v) = loaded {
                    local.producer.rows.insert(plane, v);
                }
            }
        }
        // Duplicate decisions precede close, body, sequence and seal-fence checks.
        // Their replies depend on this group or a prior applied durability barrier.
        let prod_echo = if let Some(pr) = &req.producer {
            let current = local
                .producer
                .rows
                .get(&(req.key_hash, pr.id.clone()))
                .copied();
            match decide_producer(pr, current, &local.fields, req.sealed_reject_new) {
                ProducerDecision::Accept(echo) => Some(echo),
                ProducerDecision::Reply(reply) => {
                    self.effects.acks.push((req.resp, reply));
                    return;
                }
            }
        } else {
            None
        };
        if local.fields.closed {
            if (req.finish == AppendFinish::Close)
                && req.entries.is_empty()
                && req.producer.is_none()
            {
                self.effects.acks.push((
                    req.resp,
                    Ok(AppendAck {
                        last_offset: local.fields.next.wrapping_sub(1),
                        next_offset: local.fields.next,
                        closed: true,
                        producer: None,
                        duplicate: false,
                    }),
                ));
            } else {
                self.effects.acks.push((
                    req.resp,
                    Err(AppendErr::Closed {
                        next_offset: local.fields.next,
                    }),
                ));
            }
            return;
        }
        if let Some(d) = &req.deferred_error {
            let _ = req.resp.send(Err(match d {
                DeferredErr::CtMismatch => AppendErr::CtMismatch,
                DeferredErr::BadBody(m) => AppendErr::BadBody(m.clone()),
            }));
            return;
        }
        if let Some(seq) = &req.seq {
            if !local.producer.seqs.contains_key(&req.key_hash) {
                let shared = {
                    let st = local.handle.state.lock().unwrap();
                    st.seqs.get(&req.key_hash).cloned()
                };
                let loaded = match shared {
                    Some(v) => Some(v),
                    None => match self
                        .engine
                        .load_seq_chain(&hash, &req.producer_lineage, &req.key_hash)
                        .await
                    {
                        Ok(v) => v,
                        Err(e) => {
                            let _ = req.resp.send(Err(AppendErr::Internal(e.to_string())));
                            return;
                        }
                    },
                };
                if let Some(v) = loaded {
                    local.producer.seqs.insert(req.key_hash, v);
                }
            }
            if let Some(cur) = local.producer.seqs.get(&req.key_hash)
                && seq <= cur
            {
                self.effects.acks.push((
                    req.resp,
                    Err(AppendErr::SeqConflict {
                        current: Some(cur.clone()),
                    }),
                ));
                return;
            }
        }
        if let Some(req) = self.seal_authorizes(hash, req).await {
            self.accept_append(local, hash, req, prod_echo);
        }
    }
    fn accept_append(
        &mut self,
        local: &mut StreamOverlay,
        hash: [u8; 16],
        req: AppendReq,
        prod_echo: Option<(u64, u64)>,
    ) {
        let ts = req.ts_hint_ms.unwrap_or_else(now_ms).max(local.fields.ts);
        // Validated before anything is staged: a request whose pages cannot be
        // sealed stages no row and changes no state.
        if let Err(refusal) = validate_sealable(local.fields.next, &req) {
            self.effects.acks.push((req.resp, Err(refusal)));
            return;
        }
        if let Some(pr) = &req.producer {
            let commit_last = if req.entries.is_empty() {
                local.fields.next.wrapping_sub(1)
            } else {
                local.fields.next + req.entries.len() as u64 - 1
            };
            let row = (
                pr.epoch,
                pr.seq,
                commit_last,
                pr.request_hash.unwrap_or([0u8; 16]),
            );
            local
                .producer
                .rows
                .insert((req.key_hash, pr.id.clone()), row);
            self.batch.put(
                producer_key(&hash, &req.key_hash, &pr.id),
                encode_producer_row(row),
            );
        }
        if req.finish == AppendFinish::Close {
            local.fields.closed = true;
        }
        if req.entries.is_empty() {
            self.effects.acks.push((
                req.resp,
                Ok(AppendAck {
                    last_offset: local.fields.next.wrapping_sub(1),
                    next_offset: local.fields.next,
                    closed: local.fields.closed,
                    producer: prod_echo,
                    duplicate: false,
                }),
            ));
            return;
        }
        let start = local.fields.next;
        let rec_count = req.entries.len() as u64;
        // Ingest stays metered on payload bytes; the frame bytes the usage
        // counters and the retention gauge carry are the stored page bytes.
        let pt_sum: u64 = req.entries.iter().map(|payload| payload.len() as u64).sum();
        if local
            .frames
            .open_lane
            .as_ref()
            .is_some_and(|lane| !lane.matches(&req))
        {
            self.flush_open_lane(local, hash);
        }
        let open = local
            .frames
            .open_lane
            .get_or_insert_with(|| overlay::OpenLane {
                first: start,
                key_version: req.key_version,
                routing_key: req.routing_key,
                subkey: req.subkey,
                usage: req.usage,
                billing: req.billing,
                records: Vec::with_capacity(req.entries.len()),
                pt_sum: 0,
                req_count: 0,
            });
        for payload in req.entries {
            open.records.push((ts, payload));
        }
        open.pt_sum += pt_sum;
        open.req_count += 1;
        local.fields.logical += pt_sum;
        local.frames.payload_bytes += pt_sum;
        self.stats.records += rec_count;
        local.fields.next = start + rec_count;
        local.fields.ts = ts;
        if local.fields.route == [0u8; 16] && req.route != [0u8; 16] {
            local.fields.route = req.route;
        }
        if let Some(seq) = &req.seq {
            local.fields.seq = Some(seq.clone());
            local.producer.seqs.insert(req.key_hash, seq.clone());
            self.batch
                .put(seq_key(&hash, &req.key_hash), seq.clone().into_bytes());
        }
        if let Some(mut t) = req.touch {
            t.next_offset = local.fields.next;
            self.effects.touches.push(t);
        }
        self.effects.acks.push((
            req.resp,
            Ok(AppendAck {
                last_offset: local.fields.next - 1,
                next_offset: local.fields.next,
                closed: local.fields.closed,
                producer: prod_echo,
                duplicate: false,
            }),
        ));
    }
    /// Seal and stage `local`'s open same-lane append buffer, updating usage
    /// and billing with the coalesced pages' exact stored bytes.
    pub(super) fn flush_open_lane(&mut self, local: &mut StreamOverlay, hash: [u8; 16]) {
        let Some(open) = local.frames.open_lane.take() else {
            return;
        };
        let lane = crate::crypto_page::PageLane {
            key_version: open.key_version,
            routing_key: &open.routing_key,
        };
        let records: Vec<_> = open
            .records
            .iter()
            .map(|(ts_ms, payload)| crate::crypto_page::SealRecord {
                ts_ms: *ts_ms,
                payload,
            })
            .collect();
        let pages = match local
            .frames
            .cipher(&open.subkey, &hash)
            .seal_request(&lane, open.first, &records)
        {
            Ok(pages) => pages,
            Err(error) => {
                if self.accounting_diverged.is_none() {
                    self.accounting_diverged =
                        Some(format!("coalesced page seal failed: {error:?}"));
                }
                return;
            }
        };
        let frame_sum = self.stage_pages(local, hash, open.first, pages);
        self.effects
            .usage
            .push((open.usage, open.pt_sum, frame_sum));
        self.bill_append(
            local,
            &LaneBilling {
                bref: open.billing.as_deref(),
                records: open.records.len() as u64,
                pt_sum: open.pt_sum,
                frame_sum,
                req_count: open.req_count,
            },
        );
    }
    /// Flush every stream's open coalesced lane before a cross-stream op
    /// (`Seal`) or transaction finalization.
    pub(super) fn flush_all_open_lanes(&mut self) {
        let hashes: Vec<[u8; 16]> = self
            .streams
            .iter()
            .filter_map(|(h, local)| local.frames.open_lane.is_some().then_some(*h))
            .collect();
        for hash in hashes {
            if let Some(mut local) = self.streams.remove(&hash) {
                self.flush_open_lane(&mut local, hash);
                self.streams.insert(hash, local);
            }
        }
    }
    /// Stage a request's sealed pages, the first starting at offset `first`,
    /// as the stream's unsealed pages of the group (one merge operand on its
    /// pending row at finish, so every page of the group commits or none
    /// does, layout 6 b1) and in its ring batch. Returns their stored bytes.
    pub(super) fn stage_pages(
        &mut self,
        local: &mut StreamOverlay,
        _stream: [u8; 16],
        first: u64,
        pages: Vec<crate::crypto_page::SealedPage>,
    ) -> u64 {
        let (mut first, mut stored) = (first, 0u64);
        for page in pages {
            let bytes = Bytes::from(page.bytes);
            let len = bytes.len() as u64;
            stored += len;
            local.fields.unabsorbed_bytes += len;
            local.frames.added_bytes += len;
            if self.engine.ring_enabled {
                local.frames.ring.push_page(first, page.last, bytes.clone());
            }
            local.frames.pending.push((first, page.last, bytes));
            first = page.last.saturating_add(1);
        }
        stored
    }
    fn bill_append(&mut self, local: &mut StreamOverlay, lane: &LaneBilling<'_>) {
        if let Some(bref) = lane.bref {
            let bm = local
                .billing
                .meta
                .get_or_insert_with(crate::billing::SegmentBillingMetaV1::default);
            if bm.stream_id.is_empty() {
                bm.v = 1;
                bm.project_id = bref.identity.container_id.clone();
                bm.stream_id = bref.identity.stream_id.clone();
                bm.stream_name = bref.identity.stream_name.clone();
                bm.segment_id = bref.segment_id;
            }
            let finals = &mut local.billing.month_finals;
            let bts = crate::billing::billing_now_ms();
            bm.advance_storage_clock(bts, |closed| {
                finals.push(closed.to_snapshot(true));
            });
            bm.ingest_payload_bytes_total += lane.pt_sum;
            bm.ingest_records_total += lane.records;
            bm.month_ingest_payload_bytes += lane.pt_sum;
            bm.month_ingest_records += lane.records;
            bm.owned_frame_bytes_current += lane.frame_sum;
            bm.usage_version += lane.req_count;
            local.billing.dirty = true;
        }
    }
}

struct LaneBilling<'a> {
    bref: Option<&'a crate::billing::BillingRef>,
    records: u64,
    pt_sum: u64,
    frame_sum: u64,
    req_count: u64,
}

/// Pre-validate every request-level seal invariant before staging any state
/// into the stream overlay or open coalescing lane.
fn validate_sealable(first: u64, req: &AppendReq) -> Result<(), AppendErr> {
    if req.entries.is_empty() {
        return Ok(());
    }
    if u16::try_from(req.routing_key.len()).is_err() {
        return Err(seal_refusal(
            crate::crypto_page::SealError::RoutingKeyTooLong,
        ));
    }
    if req
        .entries
        .iter()
        .any(|payload| payload.len() > crate::crypto::MAX_RECORD_PLAINTEXT)
    {
        return Err(seal_refusal(crate::crypto_page::SealError::RecordTooLarge));
    }
    if first
        .checked_add((req.entries.len() as u64).saturating_sub(1))
        .is_none()
    {
        return Err(seal_refusal(crate::crypto_page::SealError::OffsetOverflow));
    }
    Ok(())
}

/// The answer to a request its pages refused. The record and routing-key
/// caps are the client's; the rest cannot follow from a validated request.
fn seal_refusal(error: crate::crypto_page::SealError) -> AppendErr {
    match error {
        crate::crypto_page::SealError::RecordTooLarge => {
            AppendErr::BadBody("a record exceeds the 32 MiB record cap".into())
        }
        crate::crypto_page::SealError::RoutingKeyTooLong => {
            AppendErr::BadBody("the routing key exceeds 65535 bytes".into())
        }
        other => AppendErr::Internal(format!("page seal refused: {other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use bytes::Bytes;
    use slatedb::Db;
    use tokio::sync::oneshot;

    use super::{
        AppendAck, AppendErr, AppendFinish, AppendReq, CommitOp, ShardConfig, ShardEngine,
        ShardMaintenance, overlay, validate_sealable,
    };
    use crate::crypto_page::{CheckedPage, PageCipher};
    use crate::spill::pending::{parse_pages, pending_key};

    async fn test_engine(prefix: &str) -> (Arc<ShardEngine>, Arc<Db>) {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let db = Arc::new(
            crate::keyspace::db_builder(prefix, store.clone())
                .build()
                .await
                .unwrap(),
        );
        let engine = ShardEngine::start(
            prefix.into(),
            db.clone(),
            store,
            ShardConfig::default(),
            None,
            ShardMaintenance::default(),
        );
        (engine, db)
    }

    #[derive(Clone, Copy)]
    struct TestLane<'a> {
        hash: [u8; 16],
        routing_key: &'a str,
        key_version: u32,
        subkey: [u8; 32],
    }

    fn make_req(
        lane: TestLane<'_>,
        ts_ms: i64,
        payload: Bytes,
        usage: Arc<crate::usage::Counters>,
        billing: Option<Arc<crate::billing::BillingRef>>,
    ) -> (CommitOp, oneshot::Receiver<Result<AppendAck, AppendErr>>) {
        let (tx, rx) = oneshot::channel();
        let bytes = payload.len();
        let req = AppendReq {
            enqueued_at: std::time::Instant::now(),
            hash: lane.hash,
            route: [0u8; 16],
            entries: vec![payload],
            usage,
            routing_key: lane.routing_key.to_string(),
            key_hash: [0u8; 16],
            producer_lineage: Vec::new(),
            key_version: lane.key_version,
            subkey: lane.subkey,
            ts_hint_ms: Some(ts_ms),
            seq: None,
            bytes,
            finish: AppendFinish::Open,
            producer: None,
            deferred_error: None,
            sealed_reject_new: None,
            touch: None,
            seal_gen: None,
            billing,
            resp: tx,
        };
        (CommitOp::Append(req), rx)
    }

    fn billing_ref(stream: &str) -> Arc<crate::billing::BillingRef> {
        Arc::new(crate::billing::BillingRef {
            identity: crate::billing::BillingIdentity {
                container_id: "proj_a".into(),
                stream_id: format!("id_{stream}"),
                stream_name: stream.into(),
            },
            segment_id: 0,
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn same_lane_appends_in_one_group_coalesce_into_one_page_with_exact_ledgers() {
        let (engine, db) = test_engine("coalesce1").await;
        let hash = [0x21; 16];
        let subkey = [0x33; 32];
        let usage = Arc::new(crate::usage::Counters::default());
        let billing = Some(billing_ref("s1"));
        let payloads: Vec<Bytes> = (0..4)
            .map(|i| Bytes::from(format!("{{\"seq\":{i},\"pad\":\"{}\"}}", "x".repeat(380))))
            .collect();
        let mut ops = Vec::new();
        let mut rxs = Vec::new();
        for (i, payload) in payloads.iter().enumerate() {
            let (op, rx) = make_req(
                TestLane {
                    hash,
                    routing_key: "lane-a",
                    key_version: 0,
                    subkey,
                },
                1000 + i as i64,
                payload.clone(),
                usage.clone(),
                billing.clone(),
            );
            ops.push(op);
            rxs.push(rx);
        }
        let before_ingest = crate::history::INGEST_BYTES_TOTAL.load(Ordering::Relaxed);
        engine.commit_group(ops).await;
        for (i, rx) in rxs.into_iter().enumerate() {
            let ack = rx.await.unwrap().unwrap();
            assert_eq!((ack.last_offset, ack.next_offset), (i as u64, i as u64 + 1));
        }

        let raw_pending = db.get(pending_key(&hash)).await.unwrap().unwrap();
        let pages = parse_pages(&raw_pending).unwrap();
        assert_eq!(
            pages.len(),
            1,
            "4 same-lane appends in one group must coalesce into 1 page"
        );
        let (last_offset, page_data) = &pages[0];
        assert_eq!(*last_offset, 3);

        let checked = CheckedPage::admit(page_data.clone(), 3).unwrap();
        let opened = PageCipher::new(&subkey, &hash).open(&checked).unwrap();
        assert_eq!((opened.first(), opened.last()), (0, 3));
        let got: Vec<(i64, &[u8])> = opened.records().map(|r| (r.ts_ms, r.payload)).collect();
        let want: Vec<(i64, &[u8])> = payloads
            .iter()
            .enumerate()
            .map(|(i, p)| (1000 + i as i64, p.as_ref()))
            .collect();
        assert_eq!(got, want);

        let page_bytes = page_data.len() as u64;
        let handle = engine.stream_handle(hash).await.unwrap();
        let applied = handle.state.lock().unwrap().applied.clone();
        assert_eq!(applied.unabsorbed_bytes, page_bytes);
        let pt_total: u64 = payloads.iter().map(|p| p.len() as u64).sum();
        assert_eq!(usage.frame_bytes.load(Ordering::Relaxed), page_bytes);
        assert_eq!(usage.plaintext_bytes.load(Ordering::Relaxed), pt_total);
        assert_eq!(engine.stats_appended.load(Ordering::Relaxed), 4);
        assert!(
            crate::history::INGEST_BYTES_TOTAL
                .load(Ordering::Relaxed)
                .wrapping_sub(before_ingest)
                >= pt_total
        );

        let meta = engine
            .load_billing_meta(hash)
            .await
            .unwrap()
            .expect("billing meta stored");
        assert_eq!(meta.owned_frame_bytes_current, page_bytes);
        assert_eq!(meta.ingest_payload_bytes_total, pt_total);
        assert_eq!(meta.ingest_records_total, 4);
        assert_eq!(meta.month_ingest_payload_bytes, pt_total);
        assert_eq!(meta.month_ingest_records, 4);
        assert_eq!(meta.usage_version, 4);

        // Uncoalesced 4 separate pages would be strictly larger than 1 coalesced page.
        let cipher = PageCipher::new(&subkey, &hash);
        let single_lane = crate::crypto_page::PageLane {
            key_version: 0,
            routing_key: "lane-a",
        };
        let uncoalesced: u64 = payloads
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let rec = [crate::crypto_page::SealRecord {
                    ts_ms: 1000 + i as i64,
                    payload: p,
                }];
                cipher.seal_request(&single_lane, i as u64, &rec).unwrap()[0]
                    .bytes
                    .len() as u64
            })
            .sum();
        assert!(
            page_bytes < uncoalesced,
            "coalesced {page_bytes} must be smaller than uncoalesced {uncoalesced}"
        );

        engine.begin_close();
        drop(db.close().await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn lane_boundaries_intervening_ops_and_invalid_requests_preserve_isolation() {
        let (engine, db) = test_engine("coalesce2").await;
        let hash = [0x22; 16];
        let subkey_a = [0x41; 32];
        let subkey_b = [0x42; 32];
        let usage = Arc::new(crate::usage::Counters::default());
        let billing = Some(billing_ref("s2"));

        let lane = |routing_key, key_version, subkey| TestLane {
            hash,
            routing_key,
            key_version,
            subkey,
        };
        let (op1, rx1) = make_req(
            lane("k1", 0, subkey_a),
            100,
            Bytes::from_static(b"r0"),
            usage.clone(),
            billing.clone(),
        );
        let bad_rk = "z".repeat(70_000);
        let (op_bad, rx_bad) = make_req(
            lane(&bad_rk, 0, subkey_a),
            101,
            Bytes::from_static(b"bad"),
            usage.clone(),
            billing.clone(),
        );
        let (op2, rx2) = make_req(
            lane("k1", 0, subkey_a),
            102,
            Bytes::from_static(b"r1"),
            usage.clone(),
            billing.clone(),
        );
        let (op3, rx3) = make_req(
            lane("k2", 0, subkey_a),
            103,
            Bytes::from_static(b"r2"),
            usage.clone(),
            billing.clone(),
        );
        let (op4, rx4) = make_req(
            lane("k2", 1, subkey_a),
            104,
            Bytes::from_static(b"r3"),
            usage.clone(),
            billing.clone(),
        );
        let (op5, rx5) = make_req(
            lane("k2", 1, subkey_b),
            105,
            Bytes::from_static(b"r4"),
            usage.clone(),
            billing.clone(),
        );
        let op_close = CommitOp::BillingClose {
            hash,
            close_ms: 200,
            resp: crate::shard::BillingReply::detached(hash),
        };
        let (op6, rx6) = make_req(
            lane("k2", 1, subkey_b),
            205,
            Bytes::from_static(b"r5"),
            usage.clone(),
            billing.clone(),
        );

        engine
            .commit_group(vec![op1, op_bad, op2, op3, op4, op5, op_close, op6])
            .await;

        assert!(matches!(rx_bad.await.unwrap(), Err(AppendErr::BadBody(_))));
        for (i, rx) in [rx1, rx2, rx3, rx4, rx5, rx6].into_iter().enumerate() {
            assert_eq!(rx.await.unwrap().unwrap().last_offset, i as u64);
        }

        // Expect 5 pages: last offsets 1 (op1+op2 coalesced), 2 (k2), 3 (kv=1),
        // 4 (subkey_b before BillingClose), 5 (subkey_b after BillingClose).
        let raw_pending = db.get(pending_key(&hash)).await.unwrap().unwrap();
        let pages = parse_pages(&raw_pending).unwrap();
        let lasts: Vec<u64> = pages.iter().map(|p| p.0).collect();
        assert_eq!(lasts, vec![1, 2, 3, 4, 5]);

        // BillingClose zeroed pre-close frame bytes, so current owned bytes == page 5 only.
        let handle = engine.stream_handle(hash).await.unwrap();
        let bm = handle
            .state
            .lock()
            .unwrap()
            .applied
            .usage
            .expect("billed tail carries usage counters");
        assert_eq!(bm.owned_frame_bytes_current, pages[4].1.len() as u64);
        engine.begin_close();
        drop(db.close().await);
    }

    fn unwrap_append(op: CommitOp) -> AppendReq {
        match op {
            CommitOp::Append(r) => r,
            _ => unreachable!(),
        }
    }

    #[test]
    fn validate_sealable_pins_record_size_and_offset_boundaries() {
        let lane = TestLane {
            hash: [0x23; 16],
            routing_key: "k1",
            key_version: 0,
            subkey: [0x41; 32],
        };
        let usage = Arc::new(crate::usage::Counters::default());
        let req_exact = unwrap_append(
            make_req(
                lane,
                299,
                Bytes::from(vec![0u8; crate::crypto::MAX_RECORD_PLAINTEXT]),
                usage.clone(),
                None,
            )
            .0,
        );
        assert!(validate_sealable(0, &req_exact).is_ok());
        let req_big = unwrap_append(
            make_req(
                lane,
                300,
                Bytes::from(vec![0u8; crate::crypto::MAX_RECORD_PLAINTEXT + 1]),
                usage.clone(),
                None,
            )
            .0,
        );
        assert!(matches!(
            validate_sealable(0, &req_big),
            Err(AppendErr::BadBody(_))
        ));
        let mut req_ov =
            unwrap_append(make_req(lane, 301, Bytes::from_static(b"a"), usage, None).0);
        assert!(validate_sealable(u64::MAX, &req_ov).is_ok());
        req_ov.entries.push(Bytes::from_static(b"b"));
        assert!(matches!(
            validate_sealable(u64::MAX, &req_ov),
            Err(AppendErr::Internal(_))
        ));
    }

    #[test]
    fn open_lane_match_pins_all_lane_and_billing_fields() {
        let base = TestLane {
            hash: [0x23; 16],
            routing_key: "k1",
            key_version: 0,
            subkey: [0x41; 32],
        };
        let usage = Arc::new(crate::usage::Counters::default());
        let billing = Some(billing_ref("s3"));
        let open_sample = overlay::OpenLane {
            first: 0,
            key_version: 0,
            routing_key: "k1".into(),
            subkey: base.subkey,
            usage: usage.clone(),
            billing: billing.clone(),
            records: Vec::new(),
            pt_sum: 0,
            req_count: 0,
        };
        let req = |l, u, b| unwrap_append(make_req(l, 302, Bytes::from_static(b"x"), u, b).0);
        assert!(open_sample.matches(&req(base, usage.clone(), billing.clone())));
        assert!(!open_sample.matches(&req(base, usage.clone(), None)));
        assert!(!open_sample.matches(&req(
            base,
            Arc::new(crate::usage::Counters::default()),
            billing.clone()
        )));
        let mut other_bref = (*billing_ref("s3")).clone();
        other_bref.segment_id = 1;
        assert!(!open_sample.matches(&req(base, usage.clone(), Some(Arc::new(other_bref)))));
        assert!(!open_sample.matches(&req(base, usage.clone(), Some(billing_ref("s_other")))));
        let open_none = overlay::OpenLane {
            billing: None,
            ..open_sample
        };
        assert!(open_none.matches(&req(base, usage.clone(), None)));
        assert!(!open_none.matches(&req(base, usage, billing)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2, crate = "crate::test_rt")]
    async fn usage_ack_and_billing_retained_flush_open_lane_first() {
        let (engine, db) = test_engine("coalesce3").await;
        let hash = [0x24; 16];
        let subkey = [0x55; 32];
        let usage = Arc::new(crate::usage::Counters::default());
        let billing = Some(billing_ref("s4"));
        let lane = TestLane {
            hash,
            routing_key: "k1",
            key_version: 0,
            subkey,
        };
        let (op1, rx1) = make_req(
            lane,
            10,
            Bytes::from_static(b"a"),
            usage.clone(),
            billing.clone(),
        );
        let op_ret = CommitOp::BillingRetained {
            hash,
            retained: true,
            resp: crate::shard::BillingReply::detached(hash),
        };
        let (op2, rx2) = make_req(
            lane,
            11,
            Bytes::from_static(b"b"),
            usage.clone(),
            billing.clone(),
        );
        let op_ack = CommitOp::UsageAck {
            hash,
            scope: crate::shard::UsageAckScope::ThroughVersion(1),
            month_final_keys: Vec::new(),
        };
        let (op3, rx3) = make_req(lane, 12, Bytes::from_static(b"c"), usage, billing);

        engine
            .commit_group(vec![op1, op_ret, op2, op_ack, op3])
            .await;

        for (i, rx) in [rx1, rx2, rx3].into_iter().enumerate() {
            assert_eq!(rx.await.unwrap().unwrap().last_offset, i as u64);
        }
        let raw_pending = db.get(pending_key(&hash)).await.unwrap().unwrap();
        let lasts: Vec<u64> = parse_pages(&raw_pending)
            .unwrap()
            .into_iter()
            .map(|p| p.0)
            .collect();
        // Each intervening billing/usage op flushed the open lane, producing 3 separate pages.
        assert_eq!(lasts, vec![0, 1, 2]);
        let meta = engine
            .load_billing_meta(hash)
            .await
            .unwrap()
            .expect("billing meta stored");
        assert!(meta.retained_by_forks);
        assert_eq!(meta.usage_version, 4);
        // UsageAck ThroughVersion(1) saw version 2 (> 1) because op2 flushed before it,
        // so the stream's usage-dirty marker stayed set.
        assert!(
            db.get(crate::shard::open_index::dirty_key(&hash))
                .await
                .unwrap()
                .is_some()
        );

        engine.begin_close();
        drop(db.close().await);
    }
}
