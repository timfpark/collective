//! Public collection read v1. One policy or signed body per page. The
//! continuation is a verified predecessor, never an opaque server cursor.

use collective_object::public_collection::{MAX_CHAIN, MAX_RECORD};
use collective_object::{
    Cid, CollectionId, FormatPolicy::DurableOnly, HashAlgorithm, HeadHash, encode_uvarint,
};
use collective_transport::{Bytes, OperationId};

use super::super::codec::{finish, put_bytes, take_bytes, take_number};
use crate::wire::{PEER_WIRE_VERSION_PUBLIC_V1, PeerWireError, split_read_version};

/// Dedicated control operation, not a new mode of the draft collection RPCs.
pub const OP_GET_PUBLIC_RELEASE: OperationId =
    OperationId::from_static("v1.collection.release.get");
/// Version, selector, public collection ID, maximum epoch and previous CID.
pub const MAX_PUBLIC_RELEASE_REQUEST_BYTES: usize = 2 + 35 + 2 + 35;
const FIELD: usize = 3 + MAX_RECORD;

/// The exact evidence requested within one separately approved release.
/// Only a signed predecessor hash can address a historical head.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PublicReleasePage {
    Genesis,
    Successor { epoch: u64, previous: Cid },
    Current { policy: Cid },
    Predecessor { hash: HeadHash },
}

fn malformed(detail: &'static str) -> PeerWireError {
    PeerWireError::MalformedEncoding { detail }
}

impl PublicReleasePage {
    fn tag(&self) -> u8 {
        match self {
            Self::Genesis => 0,
            Self::Successor { .. } => 1,
            Self::Current { .. } => 2,
            Self::Predecessor { .. } => 3,
        }
    }

    #[must_use]
    pub const fn response_limit(&self) -> usize {
        match self {
            Self::Genesis => 3 + FIELD,
            Self::Successor { .. } => 3 + 2 * FIELD,
            Self::Current { .. } | Self::Predecessor { .. } => 2 + FIELD,
        }
    }

    fn check(&self, id: &CollectionId) -> Result<(), PeerWireError> {
        id.check_verifiable(DurableOnly)
            .map_err(|_| malformed("unsupported public collection ID"))?;
        match self {
            Self::Genesis => Ok(()),
            Self::Successor { epoch, .. } if !(1..MAX_CHAIN as u64).contains(epoch) => {
                Err(malformed("invalid successor epoch"))
            }
            Self::Successor { previous: cid, .. } | Self::Current { policy: cid } => cid
                .check_verifiable(DurableOnly)
                .map_err(|_| malformed("unsupported public policy CID")),
            Self::Predecessor { hash } if hash.hash_algorithm() == HashAlgorithm::SHA256 => Ok(()),
            Self::Predecessor { .. } => Err(malformed("unsupported public head hash")),
        }
    }

    /// Encode a request for the public operation only, never a draft.
    pub fn encode(&self, id: &CollectionId) -> Result<Bytes, PeerWireError> {
        self.check(id)?;
        let mut out = vec![PEER_WIRE_VERSION_PUBLIC_V1, self.tag()];
        out.extend_from_slice(id.as_canonical_bytes());
        match self {
            Self::Genesis => {}
            Self::Successor { epoch, previous } => {
                encode_uvarint(*epoch, &mut out);
                out.extend_from_slice(previous.as_canonical_bytes());
            }
            Self::Current { policy } => out.extend_from_slice(policy.as_canonical_bytes()),
            Self::Predecessor { hash } => out.extend_from_slice(hash.as_canonical_bytes()),
        }
        Ok(out.into())
    }

    /// Decode the complete selection before asking for permission.
    pub fn decode(frame: &[u8]) -> Result<(CollectionId, Self), PeerWireError> {
        let rest = split_read_version(frame, MAX_PUBLIC_RELEASE_REQUEST_BYTES, DurableOnly)?;
        let (&tag, rest) = rest.split_first().ok_or(malformed("missing selector"))?;
        let (id, mut rest) = CollectionId::decode_prefix(rest)
            .map_err(|_| malformed("invalid public collection ID"))?;
        let cid = |raw: &[u8]| {
            Cid::from_canonical_bytes_with_policy(raw, DurableOnly)
                .map_err(|_| malformed("invalid public policy CID"))
        };
        let page = match tag {
            0 => {
                finish(rest)?;
                Self::Genesis
            }
            1 => Self::Successor {
                epoch: take_number(&mut rest)?,
                previous: cid(rest)?,
            },
            2 => Self::Current { policy: cid(rest)? },
            3 => Self::Predecessor {
                hash: HeadHash::from_canonical_bytes(rest)
                    .map_err(|_| malformed("invalid public head hash"))?,
            },
            _ => return Err(malformed("unknown public release selector")),
        };
        page.check(&id)?;
        Ok((id, page))
    }

    pub(super) fn reply(&self, raw: &[u8], certificate: Option<&[u8]>, more: bool) -> Bytes {
        let mut out = vec![PEER_WIRE_VERSION_PUBLIC_V1, self.tag()];
        if matches!(self, Self::Genesis | Self::Successor { .. }) {
            out.push(u8::from(more));
        }
        if let Some(certificate) = certificate {
            put_bytes(&mut out, certificate);
        }
        put_bytes(&mut out, raw);
        out.into()
    }

    pub(super) fn read_reply(&self, frame: Bytes) -> Result<Reply, PeerWireError> {
        let rest = split_read_version(&frame, self.response_limit(), DurableOnly)?;
        let (&tag, mut rest) = rest.split_first().ok_or(malformed("missing selector"))?;
        if tag != self.tag() {
            return Err(malformed("wrong public release selector"));
        }
        let more = if matches!(self, Self::Genesis | Self::Successor { .. }) {
            let (&flag, tail) = rest.split_first().ok_or(malformed("missing page flag"))?;
            rest = tail;
            match flag {
                0 => false,
                1 => true,
                _ => return Err(malformed("invalid page flag")),
            }
        } else {
            false
        };
        let mut field = || {
            let bytes = take_bytes(&mut rest, MAX_RECORD)?;
            if bytes.is_empty() {
                return Err(malformed("empty public release record"));
            }
            Ok(frame.slice_ref(bytes))
        };
        let certificate = matches!(self, Self::Successor { .. })
            .then(&mut field)
            .transpose()?;
        let raw = field()?;
        finish(rest)?;
        Ok(Reply {
            raw,
            certificate,
            more,
        })
    }
}

pub(super) struct Reply {
    pub raw: Bytes,
    pub certificate: Option<Bytes>,
    pub more: bool,
}
