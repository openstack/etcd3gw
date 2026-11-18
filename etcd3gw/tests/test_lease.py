# Licensed under the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License. You may obtain
# a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations
# under the License.

from unittest import mock

from etcd3gw.client import Etcd3Client
from etcd3gw import lease
from etcd3gw.tests import base


class TestLease(base.TestCase):
    def setUp(self):
        super().setUp()
        self.client = Etcd3Client(api_path='/v3/')
        self.lease = lease.Lease(123, self.client)

    def test_ttl(self):
        with mock.patch.object(self.client, 'post') as post:
            post.return_value = {'ID': '123', 'TTL': '60'}
            self.assertEqual(60, self.lease.ttl())
        post.assert_called_once_with(
            self.client.get_url('/kv/lease/timetolive'), json={'ID': 123}
        )

    def test_keys(self):
        with mock.patch.object(self.client, 'post') as post:
            post.return_value = {'ID': '123', 'keys': ['Zm9v', 'YmFy']}
            self.assertEqual([b'foo', b'bar'], self.lease.keys())
        post.assert_called_once_with(
            self.client.get_url('/kv/lease/timetolive'),
            json={'ID': 123, 'keys': True},
        )

    def test_keys_absent(self):
        with mock.patch.object(self.client, 'post') as post:
            post.return_value = {'ID': '123'}
            self.assertEqual([], self.lease.keys())

    def test_refresh(self):
        with mock.patch.object(self.client, 'post') as post:
            post.return_value = {'result': {'ID': '123', 'TTL': '60'}}
            self.assertEqual(60, self.lease.refresh())
        post.assert_called_once_with(
            self.client.get_url('/lease/keepalive'), json={'ID': 123}
        )

    def test_refresh_expired(self):
        with mock.patch.object(self.client, 'post') as post:
            post.return_value = {'result': {'ID': '123'}}
            self.assertEqual(-1, self.lease.refresh())

    def test_grant(self):
        with mock.patch.object(self.client, 'post') as post:
            post.return_value = {'ID': '123', 'TTL': '60'}
            result = self.client.lease(ttl=60)
        self.assertEqual(123, result.id)
        self.assertIs(self.client, result.client)
        post.assert_called_once_with(
            self.client.get_url('/lease/grant'), json={'TTL': 60, 'ID': 0}
        )
