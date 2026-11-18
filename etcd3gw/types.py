#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

"""Types for etcd3 requests and responses.

Request ``bytes`` fields contain base64-encoded strings. The gRPC-gateway
accepts both numbers and strings for ``int64``/``uint64`` request fields, but
serializes them as strings in responses. Response bytes are decoded at the
call site.

See https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
for the canonical request and response definitions.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, Literal, NotRequired, Required, TypeAlias, TypedDict

# Shared types

JSONValue: TypeAlias = (
    str
    | int
    | float
    | bool
    | None
    | Mapping[str, "JSONValue"]
    | Sequence["JSONValue"]
)


class KeyValue(TypedDict):
    """An etcd key-value pair as returned by the range and watch APIs.

    See ``KeyValue`` in
    https://github.com/etcd-io/etcd/blob/main/api/mvccpb/kv.proto for the
    canonical proto definition.

    ``key`` and ``mod_revision`` are always present. ``create_revision`` and
    ``version`` are absent when their proto3 default values apply (zero), which
    occurs on DELETE watch events. ``value`` is absent on DELETE watch events
    and absent from the range API response (extracted separately by the
    caller). ``lease`` is absent when no lease is attached to the key (the
    underlying ``int64`` field is 0, which proto3 JSON omits as the default
    value).
    """

    key: Required[bytes]
    mod_revision: Required[str]
    create_revision: NotRequired[str]
    version: NotRequired[str]
    value: NotRequired[bytes]
    lease: NotRequired[str]


# Key-value API


class RangeRequest(TypedDict):
    """A range request with an encoded key and optional range/filter fields.

    See ``RangeRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    key: Required[str]
    range_end: NotRequired[str]
    limit: NotRequired[int | str]
    revision: NotRequired[int | str]
    sort_order: NotRequired[int | Literal['NONE', 'ASCEND', 'DESCEND']]
    sort_target: NotRequired[
        int | Literal['KEY', 'VERSION', 'CREATE', 'MOD', 'VALUE']
    ]
    serializable: NotRequired[bool]
    keys_only: NotRequired[bool]
    count_only: NotRequired[bool]
    min_mod_revision: NotRequired[int | str]
    max_mod_revision: NotRequired[int | str]
    min_create_revision: NotRequired[int | str]
    max_create_revision: NotRequired[int | str]


class PutRequest(TypedDict):
    """A put request. Key and value are base64-encoded strings.

    See ``PutRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    key: Required[str]
    value: NotRequired[str]
    lease: NotRequired[int | str]
    prev_kv: NotRequired[bool]
    ignore_value: NotRequired[bool]
    ignore_lease: NotRequired[bool]


class DeleteRangeRequest(TypedDict):
    """A delete request with an encoded key and optional range end.

    See ``DeleteRangeRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    key: Required[str]
    range_end: NotRequired[str]
    prev_kv: NotRequired[bool]


class RangeResponse(TypedDict):
    """Response from a range (get) operation.

    See ``RangeResponse`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    ``header`` is always present. ``kvs`` is absent when no keys match (the
    list is empty). ``more`` is absent when ``False`` (no further pages).
    ``count`` is absent when zero.
    """

    header: Required[dict[str, Any]]
    kvs: NotRequired[list[KeyValue]]
    more: NotRequired[bool]
    count: NotRequired[str]


# Transaction API


class Compare(TypedDict):
    """A transaction comparison. Set the field corresponding to ``target``.

    See ``Compare`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    The protobuf oneof constraint is not enforced by this TypedDict.
    """

    key: Required[str]
    range_end: NotRequired[str]
    result: NotRequired[int | Literal['EQUAL', 'GREATER', 'LESS', 'NOT_EQUAL']]
    target: NotRequired[
        int | Literal['VERSION', 'CREATE', 'MOD', 'VALUE', 'LEASE']
    ]
    version: NotRequired[int | str]
    create_revision: NotRequired[int | str]
    mod_revision: NotRequired[int | str]
    value: NotRequired[str]
    lease: NotRequired[int | str]


class RequestOp(TypedDict, total=False):
    """A transaction operation. Set exactly one request field.

    See ``RequestOp`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    The protobuf oneof constraint is not enforced by this TypedDict.
    """

    request_range: RangeRequest
    request_put: PutRequest
    request_delete_range: DeleteRangeRequest
    request_txn: TxnRequest


class TxnRequest(TypedDict, total=False):
    """A transaction, including comparisons and possibly nested operations.

    See ``TxnRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    compare: list[Compare]
    success: list[RequestOp]
    failure: list[RequestOp]


class TxnResponse(TypedDict):
    """Response from a transaction operation.

    See https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical ``TxnResponse`` proto definition.

    ``header`` is always present. ``succeeded`` is absent when ``False``
    (proto3 JSON omits the default boolean value). ``responses`` is absent when
    the list is empty.
    """

    header: Required[dict[str, Any]]
    succeeded: NotRequired[bool]
    # it would be nice to type this but it's pretty complicated
    # https://etcd.io/docs/v3.6/learning/api/#transaction
    responses: NotRequired[list[Any]]


# Lease API


class LeaseGrantRequest(TypedDict, total=False):
    """A lease grant request; an omitted or zero ID is assigned by etcd.

    See ``LeaseGrantRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    TTL: int | str
    ID: int | str


class LeaseRevokeRequest(TypedDict):
    """A request to revoke a lease.

    See ``LeaseRevokeRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    ID: int | str


class LeaseTimeToLiveRequest(TypedDict):
    """A lease query, optionally including the attached keys.

    See ``LeaseTimeToLiveRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    ID: Required[int | str]
    keys: NotRequired[bool]


class LeaseKeepAliveRequest(TypedDict):
    """A request to refresh a lease.

    See ``LeaseKeepAliveRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    ID: int | str


class LeaseGrantResponse(TypedDict):
    """Response from granting a lease.

    See ``LeaseGrantResponse`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    ``TTL`` and ``error`` are omitted when zero and empty, respectively.
    """

    header: Required[dict[str, object]]
    ID: Required[str]
    TTL: NotRequired[str]
    error: NotRequired[str]


class LeaseTimeToLiveResponse(TypedDict):
    """Response from querying a lease.

    See ``LeaseTimeToLiveResponse`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    Integer fields are JSON strings. ``TTL`` and ``grantedTTL`` are omitted
    when zero. ``keys`` contains base64-encoded strings and is omitted when
    empty or when keys were not requested.
    """

    header: Required[dict[str, object]]
    ID: Required[str]
    TTL: NotRequired[str]
    grantedTTL: NotRequired[str]
    keys: NotRequired[list[str]]


class LeaseKeepAliveResponse(TypedDict):
    """A keepalive response, wrapped in ``result`` by the streaming API.

    See ``LeaseKeepAliveResponse`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    ``TTL`` is omitted when zero, including when the lease has expired.
    """

    header: Required[dict[str, object]]
    ID: Required[str]
    TTL: NotRequired[str]


# Watch API


class WatchCreateRequest(TypedDict):
    """A watch creation request with base64-encoded key/range fields.

    See ``WatchCreateRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    key: Required[str]
    range_end: NotRequired[str]
    start_revision: NotRequired[int | str]
    progress_notify: NotRequired[bool]
    filters: NotRequired[list[Literal['NOPUT', 'NODELETE']]]
    prev_kv: NotRequired[bool]
    watch_id: NotRequired[int | str]
    fragment: NotRequired[bool]


class WatchRequest(TypedDict):
    """The watch creation envelope used by :class:`etcd3gw.watch.Watcher`.

    See ``WatchRequest`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.
    """

    create_request: WatchCreateRequest


class Event(TypedDict):
    """An etcd event as returned by the gRPC-gateway streaming API.

    See ``Event`` in
    https://github.com/etcd-io/etcd/blob/main/api/mvccpb/kv.proto for the
    canonical proto definition.

    ``kv`` is always present. ``type`` is absent for PUT events (proto3 JSON
    omits the default enum value of 0) and set to ``"DELETE"`` for delete
    events. ``prev_kv`` is only present when the watcher was created with the
    ``prev_kv`` option and requires etcd >= 3.1.
    """

    kv: Required[KeyValue]
    type: NotRequired[str]
    prev_kv: NotRequired[KeyValue]


class WatchResponse(TypedDict):
    """A streaming response chunk from the watch API.

    See ``WatchResponse`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    ``header`` is always present. All other fields are absent when their
    proto3 default values apply: ``created``, ``canceled``, and ``fragment``
    when ``False``; ``watch_id`` and ``compact_revision`` when zero;
    ``cancel_reason`` when the empty string; ``events`` when the list is
    empty.
    """

    header: Required[dict[str, Any]]
    watch_id: NotRequired[str]
    created: NotRequired[bool]
    canceled: NotRequired[bool]
    compact_revision: NotRequired[str]
    cancel_reason: NotRequired[str]
    fragment: NotRequired[bool]
    events: NotRequired[list[Event]]


# Maintenance API


class StatusResponse(TypedDict):
    """Response from :meth:`~etcd3gw.client.Etcd3Client.status`.

    See ``StatusResponse`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto
    for the canonical proto definition.

    ``header``, ``version``, ``dbSize``, ``leader``, ``raftIndex``, and
    ``raftTerm`` are always present. The remaining fields are absent when
    their proto3 default values apply: ``raftAppliedIndex`` and
    ``dbSizeInUse`` when zero, ``errors`` when the list is empty, and
    ``isLearner`` when ``False``. ``raftAppliedIndex`` and ``dbSizeInUse``
    require etcd >= 3.4.
    """

    header: Required[dict[str, Any]]
    version: Required[str]
    dbSize: Required[str]
    leader: Required[str]
    raftIndex: Required[str]
    raftTerm: Required[str]
    raftAppliedIndex: NotRequired[str]
    errors: NotRequired[list[str]]
    dbSizeInUse: NotRequired[str]
    isLearner: NotRequired[bool]


# Cluster API


class Member(TypedDict):
    """An etcd cluster member.

    See ``Member`` in
    https://github.com/etcd-io/etcd/blob/main/api/etcdserverpb/rpc.proto for
    the canonical proto definition.

    ``ID`` is always present. The remaining fields are absent when their proto3
    default values apply: ``name`` when the empty string, ``peerURLs`` and
    ``clientURLs`` when the list is empty (e.g. for an unstarted member), and
    ``isLearner`` when ``False``.
    """

    ID: Required[str]
    name: NotRequired[str]
    peerURLs: NotRequired[list[str]]
    clientURLs: NotRequired[list[str]]
    isLearner: NotRequired[bool]
