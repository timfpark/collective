//! Canonical draft (`0x80..=0xFE`) bare-`ShardId` peer wire operations,
//! typed outbound [`crate::PeerClient`] shard methods, streaming
//! [`PeerShardFetchSource`], and read-only inbound [`crate::HostPeerHandler`]
//! shard dispatch (ADRs 0003, 0006, 0008, 0009, 0010, and 0014).
//!
//! All operations operate strictly on bare [`collective_object::ShardId`] and
//! bare [`collective_object::Cid`] values — zero decryption keys, zero
//! `ObjectRef` capabilities, zero application entity schemas, and zero remote
//! `LocalStore` mutations.
//!
//! **Control vs. payload classification (ADR 0008 `control_traffic_fraction`):**
//! - Control-plane discovery/inventory operations
//!   ([`is_shard_control_operation`] == `true`): [`OP_HAS_SHARD`],
//!   [`OP_LIST_SHARDS`], [`OP_ANNOUNCE_SHARD`], [`OP_GET_SHARD_DESCRIPTOR`],
//!   and [`OP_GET_MANIFEST_PAGE`].
//! - Data-plane bulk shard object transfer
//!   ([`is_shard_payload_operation`] == `true`,
//!   [`is_shard_control_operation`] == `false`): [`OP_GET_SHARD_OBJECTS`].

pub mod client;
pub mod codec;
pub mod handler;
pub mod stream_codec;

pub use client::{
    PeerShardFetchSource, ShardObjectStream, ShardPeerClientError, VerifiedShardDescriptor,
};
pub use codec::{
    ANNOUNCE_SHARD_RESPONSE_BYTES, AnnounceShardRequest, AnnounceShardResponse,
    GetManifestPageRequest, GetShardDescriptorRequest, HAS_SHARD_RESPONSE_BYTES, HasShardRequest,
    HasShardResponse, LIST_SHARDS_REQUEST_BYTES, ListShardsRequest, ListShardsResponse,
    MAX_ANNOUNCE_SHARD_REQUEST_BYTES, MAX_GET_MANIFEST_PAGE_REQUEST_BYTES,
    MAX_GET_SHARD_DESCRIPTOR_REQUEST_BYTES, MAX_HAS_SHARD_REQUEST_BYTES, MAX_LIST_SHARDS_ENTRIES,
    MAX_LIST_SHARDS_RESPONSE_BYTES, MIN_ANNOUNCE_SHARD_REQUEST_BYTES,
    MIN_GET_MANIFEST_PAGE_REQUEST_BYTES, MIN_GET_SHARD_DESCRIPTOR_REQUEST_BYTES,
    MIN_HAS_SHARD_REQUEST_BYTES, MIN_LIST_SHARDS_RESPONSE_BYTES, OP_ANNOUNCE_SHARD,
    OP_GET_MANIFEST_PAGE, OP_GET_SHARD_DESCRIPTOR, OP_GET_SHARD_OBJECTS, OP_HAS_SHARD,
    OP_LIST_SHARDS, decode_announce_shard_request, decode_announce_shard_request_with_policy,
    decode_announce_shard_response, decode_announce_shard_response_with_policy,
    decode_get_manifest_page_request, decode_get_manifest_page_request_with_policy,
    decode_get_shard_descriptor_request, decode_get_shard_descriptor_request_with_policy,
    decode_has_shard_request, decode_has_shard_request_with_policy, decode_has_shard_response,
    decode_has_shard_response_with_policy, decode_list_shards_request,
    decode_list_shards_request_with_policy, decode_list_shards_response,
    decode_list_shards_response_with_policy, encode_announce_shard_request,
    encode_announce_shard_request_with_policy, encode_announce_shard_response,
    encode_announce_shard_response_with_policy, encode_get_manifest_page_request,
    encode_get_manifest_page_request_with_policy, encode_get_manifest_page_response,
    encode_get_manifest_page_response_from_arc, encode_get_shard_descriptor_request,
    encode_get_shard_descriptor_request_with_policy, encode_get_shard_descriptor_response,
    encode_get_shard_descriptor_response_from_arc, encode_has_shard_request,
    encode_has_shard_request_with_policy, encode_has_shard_response,
    encode_has_shard_response_with_policy, encode_list_shards_request,
    encode_list_shards_request_with_policy, encode_list_shards_response,
    encode_list_shards_response_with_policy, is_shard_control_operation,
    is_shard_payload_operation,
};
pub use stream_codec::{
    GetShardObjectsRequest, MAX_GET_SHARD_OBJECTS_REQUEST_BYTES,
    MAX_GET_SHARD_OBJECTS_REQUEST_ENTRIES, MIN_GET_SHARD_OBJECTS_REQUEST_BYTES,
    MIN_SHARD_OBJECT_STREAM_FRAME_BYTES, SHARD_OBJECT_STREAM_FRAME_MAX_OVERHEAD,
    ShardObjectStreamFrame, decode_get_shard_objects_request,
    decode_get_shard_objects_request_with_policy, decode_shard_object_stream_frame,
    decode_shard_object_stream_frame_bytes_with_policy,
    decode_shard_object_stream_frame_with_policy, encode_get_shard_objects_request,
    encode_get_shard_objects_request_with_policy, encode_shard_object_stream_frame,
    encode_shard_object_stream_frame_with_policy, shard_object_stream_frame_max_bytes,
};
