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

from typing import TYPE_CHECKING, TypedDict, cast

from etcd3gw.types import LeaseKeepAliveRequest
from etcd3gw.types import LeaseKeepAliveResponse
from etcd3gw.types import LeaseRevokeRequest
from etcd3gw.types import LeaseTimeToLiveRequest
from etcd3gw.types import LeaseTimeToLiveResponse
from etcd3gw.utils import _decode

if TYPE_CHECKING:
    from etcd3gw import client as _client_module


class _LeaseKeepAliveStreamChunk(TypedDict):
    """Outer envelope for a response from the keepalive streaming API."""

    result: LeaseKeepAliveResponse


class Lease:
    def __init__(self, id: int, client: '_client_module.Etcd3Client') -> None:
        """Lease object for expiring keys

        :param id:
        :param client:
        """
        self.id = id
        self.client: _client_module.Etcd3Client = client

    def revoke(self) -> bool:
        """LeaseRevoke revokes a lease.

        All keys attached to the lease will expire and be deleted.
        This method makes a synchronous HTTP request by default. To make an
        asynchronous HTTP request, please define a `callback` function
        to be invoked when receiving the response.

        :return: ``True`` if the lease was successfully revoked.
        """
        payload: LeaseRevokeRequest = {"ID": self.id}
        self.client.post(self.client.get_url("/kv/lease/revoke"), json=payload)
        return True

    def ttl(self) -> int:
        """LeaseTimeToLive retrieves lease information.

        This method makes a synchronous HTTP request by default. To make an
        asynchronous HTTP request, please define a `callback` function
        to be invoked when receiving the response.

        :return: Remaining time to live in seconds, or ``-1`` if the lease
            no longer exists.
        """
        payload: LeaseTimeToLiveRequest = {"ID": self.id}
        result = cast(
            LeaseTimeToLiveResponse,
            self.client.post(
                self.client.get_url("/kv/lease/timetolive"), json=payload
            ),
        )
        return int(result['TTL'])

    def refresh(self) -> int:
        """LeaseKeepAlive keeps the lease alive

        By streaming keep alive requests from the client to the server and
        streaming keep alive responses from the server to the client.
        This method makes a synchronous HTTP request by default.

        :return: New time to live in seconds, or ``-1`` if the lease has
            expired and the TTL field is absent from the response, according
            to the etcd documentation.
            https://etcd.io/docs/v3.5/dev-guide/apispec/swagger/rpc.swagger.json
        """
        payload: LeaseKeepAliveRequest = {"ID": self.id}
        result = cast(
            _LeaseKeepAliveStreamChunk,
            self.client.post(
                self.client.get_url("/lease/keepalive"), json=payload
            ),
        )
        return int(result['result'].get('TTL', -1))

    def keys(self) -> list[bytes]:
        """Get the keys associated with this lease.

        :return: List of decoded keys as bytes, or an empty list if no keys
            are attached to the lease.
        """
        payload: LeaseTimeToLiveRequest = {"ID": self.id, "keys": True}
        result = cast(
            LeaseTimeToLiveResponse,
            self.client.post(
                self.client.get_url("/kv/lease/timetolive"),
                json=payload,
            ),
        )
        keys = result['keys'] if 'keys' in result else []
        return [_decode(key) for key in keys]
