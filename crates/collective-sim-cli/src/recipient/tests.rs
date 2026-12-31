use collective_object::{AccessSlot, BoundKind, ObjectError};

use super::*;

#[test]
fn recipient_slots_require_the_bound_target_even_after_rehashing() {
    fn exercise<K: Kem>() -> Result<()> {
        let folder = Folder::build()?;
        let mut rng = ChaCha20Rng::seed_from_u64(7);
        let (secret, card) = K::gen_keypair_with_rng(&mut rng);
        let target = &folder.first.album;
        let slots = envelope::wrap::<K>(target, std::slice::from_ref(&card), &mut rng)?;
        let original = envelope::encode(target.cid(), slots.clone())?;
        let scan = |o: &EncodedObject| envelope::scan::<K>(o.cid(), o.raw_bytes(), &secret);
        let (grant, _) = scan(&original)?;
        assert!(grant.as_ref() == Some(target));

        let rebound = envelope::encode(folder.next.album.cid(), slots.clone())?;
        assert!(scan(&rebound)?.0.is_none());
        assert!(envelope::scan::<K>(original.cid(), rebound.raw_bytes(), &secret).is_err());

        let mut damaged = slots.into_iter().next().unwrap().into_bytes();
        *damaged.last_mut().unwrap() ^= 1;
        let encode = |bytes| envelope::encode(target.cid(), vec![AccessSlot::new(bytes)?]);
        assert!(scan(&encode(damaged.clone())?)?.0.is_none());
        damaged.pop();
        assert!(scan(&encode(damaged)?).is_err());

        let ambiguous = envelope::wrap::<K>(target, &[card.clone(), card], &mut rng)?;
        assert!(scan(&envelope::encode(target.cid(), ambiguous)?).is_err());
        Ok(())
    }
    exercise::<MlKem768>().unwrap();
    exercise::<XWing>().unwrap();
}

#[test]
fn recipient_scope_and_restore_need_the_right_capability_and_complete_bytes() -> Result<()> {
    let folder = Folder::build()?;
    let mut rng = ChaCha20Rng::seed_from_u64(8);
    let (key, card) = XWing::gen_keypair_with_rng(&mut rng);
    let target = &folder.next.root;
    let slots = envelope::wrap::<XWing>(target, &[card], &mut rng)?;
    let grant = envelope::encode(target.cid(), slots)?;
    let mut archive: Archive = folder
        .objects
        .iter()
        .chain([&grant])
        .map(|o| (o.cid().clone(), Arc::from(o.raw_bytes())))
        .collect();
    let guest = folder::read(&archive, folder.first.album.clone(), Scope::Album)?;
    folder::require_denial(
        &archive,
        &guest,
        &[&folder.first.root, &folder.sibling, &folder.next.photo],
    )?;
    assert!(folder::require_denial(&archive, &guest, &[&folder.first.photo]).is_err());

    let backup = credential::<XWing>(&key);
    let restore = |bytes: &Archive, key: &[u8]| audit::recover::<XWing>(bytes, grant.cid(), key);
    assert!(restore(&archive, &backup).is_ok());
    assert!(restore(&archive, &[]).is_err());
    let (other, _) = XWing::gen_keypair_with_rng(&mut rng);
    assert!(restore(&archive, &credential::<XWing>(&other)).is_err());
    archive.remove(folder.next.photo.cid());
    assert!(restore(&archive, &backup).is_err());
    Ok(())
}

#[test]
fn recipient_observer_rejects_a_clear_reader_card_or_content_key() -> Result<()> {
    let folder = Folder::build()?;
    let mut rng = ChaCha20Rng::seed_from_u64(9);
    let (key, card) = MlKem768::gen_keypair_with_rng(&mut rng);
    let audit = |objects: &[EncodedObject]| {
        audit::disclosure::<MlKem768>(
            &folder,
            objects,
            std::slice::from_ref(&card),
            std::slice::from_ref(&key),
        )
    };
    audit(&folder.objects)?;
    let root = &folder.first.root;
    for marker in [card.to_bytes().as_slice(), root.key().unwrap().as_bytes()] {
        let leaked = envelope::encode(root.cid(), vec![AccessSlot::from_slice(marker)?])?;
        assert!(audit(&[leaked]).is_err());
    }
    Ok(())
}

#[test]
fn recipient_capacity_matches_the_actual_draft_object_boundary() -> Result<()> {
    let folder = Folder::build()?;
    let target = folder.first.root.cid();
    for layout in [
        envelope::Layout::new::<MlKem768>(target)?,
        envelope::Layout::new::<XWing>(target)?,
    ] {
        // Unique inert slot-sized records exercise the real framing, not HPKE work.
        let slots = |n| {
            (0..n)
                .map(|i: usize| {
                    let mut bytes = vec![0; layout.slot];
                    bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
                    AccessSlot::new(bytes).unwrap()
                })
                .collect()
        };
        let n = layout.capacity;
        layout.check(n)?;
        assert_eq!(
            envelope::encode(target, slots(n))?.raw_bytes().len(),
            layout.bytes(n)
        );
        assert!(layout.check(n + 1).is_err());
        let err = envelope::encode(target, slots(n + 1)).unwrap_err();
        let Some(ObjectError::BoundsExceeded {
            kind: BoundKind::RawObjectBytes,
            actual,
            ..
        }) = err.downcast_ref::<ObjectError>()
        else {
            return Err("expected raw object limit".into());
        };
        assert_eq!(*actual, layout.bytes(n + 1));
    }
    Ok(())
}
