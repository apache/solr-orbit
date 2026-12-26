# SPDX-License-Identifier: Apache-2.0
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Reading every document of a collection for create-workload."""

import unittest.mock as mock
from unittest import TestCase

from solrorbit.client import SolrClient
from solrorbit.workload_generator import extractors


def _page(docs, next_cursor_mark):
    return mock.Mock(docs=docs, nextCursorMark=next_cursor_mark)


class CursorScanTests(TestCase):
    def test_pages_through_a_collection_with_the_data_client(self):
        client = SolrClient(host="localhost", port=8983)
        pages = [
            _page([{"id": "1", "_version_": 11}, {"id": "2", "_version_": 12}], "AoE2"),
            _page([{"id": "3", "_version_": 13}], "AoE3"),
            _page([], "AoE3"),
        ]
        with mock.patch.object(client, "search", side_effect=pages) as search:
            docs = list(extractors._cursor_scan(client, "geonames", batch_size=2))  # pylint: disable=protected-access

        self.assertEqual([{"id": "1"}, {"id": "2"}, {"id": "3"}], docs)
        self.assertEqual(["*", "AoE2", "AoE3"], [call.kwargs["cursorMark"] for call in search.call_args_list])
        for call in search.call_args_list:
            self.assertEqual(("geonames", "*:*"), call.args)
            self.assertEqual({"rows": 2, "sort": "id asc"}, {k: call.kwargs[k] for k in ("rows", "sort")})

    def test_stops_when_the_cursor_does_not_move(self):
        client = SolrClient(host="localhost", port=8983)
        with mock.patch.object(client, "search", return_value=_page([{"id": "1"}], "*")) as search:
            docs = list(extractors._cursor_scan(client, "geonames"))  # pylint: disable=protected-access

        self.assertEqual([{"id": "1"}], docs)
        search.assert_called_once()


def _zip(files):
    import io
    import zipfile
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, text in files.items():
            archive.writestr(name, text)
    return buffer.getvalue()


class ConfigSetTests(TestCase):
    """create-workload writes the config set a collection uses into the workload, so the workload can create it elsewhere."""

    def _extractor(self, archive):
        client = mock.Mock()
        client.download_configset.return_value = archive
        return extractors.CollectionExtractor(mock.Mock(), client)

    def test_the_config_set_is_written_under_the_collection_name(self):
        import os
        import tempfile
        with tempfile.TemporaryDirectory() as out:
            path = self._extractor(_zip({"schema.xml": "<schema/>", "solrconfig.xml": "<config/>"}))._write_configset(out, "geonames")  # pylint: disable=protected-access
            self.assertEqual("configsets/geonames", path)
            self.assertEqual(["schema.xml", "solrconfig.xml"], sorted(os.listdir(os.path.join(out, path))))

    def test_a_file_outside_the_config_set_is_refused(self):
        import tempfile
        from solrorbit import exceptions
        with tempfile.TemporaryDirectory() as out:
            with self.assertRaises(exceptions.SystemSetupError):
                self._extractor(_zip({"../escaped.xml": "x"}))._write_configset(out, "geonames")  # pylint: disable=protected-access

    def test_a_config_set_that_cannot_be_downloaded_stops_the_extraction(self):
        import tempfile
        from solrorbit import exceptions
        client = mock.Mock()
        client.download_configset.side_effect = RuntimeError("404")
        with tempfile.TemporaryDirectory() as out:
            with self.assertRaises(exceptions.SystemSetupError):
                extractors.CollectionExtractor(mock.Mock(), client)._write_configset(out, "geonames")  # pylint: disable=protected-access


class ExtractIndicesTests(TestCase):
    """A collection that was asked for either ends up in the workload or stops the command, with its name."""

    def _extractor(self, names):
        workload = mock.Mock(collections=[mock.Mock(**{"name": n}) for n in names])
        for index, name in zip(workload.collections, names):
            index.name = name
        return extractors.CollectionExtractor(workload, mock.Mock())

    def test_collections_that_were_extracted_are_returned(self):
        extractor = self._extractor(["a", "b"])
        with mock.patch.object(extractor, "extract", side_effect=lambda out, name: [{"name": name}]):
            extracted, failed = extractor.extract_collections("/tmp/w")
        self.assertEqual(["a", "b"], [e["name"] for e in extracted])
        self.assertEqual([], failed)

    def test_a_collection_that_was_skipped_stops_the_command(self):
        from solrorbit import exceptions
        extractor = self._extractor(["a", ".hidden"])
        with mock.patch.object(extractor, "extract", side_effect=lambda out, name: [] if name.startswith(".") else [{"name": name}]):
            with self.assertRaises(exceptions.SystemSetupError) as raised:
                extractor.extract_collections("/tmp/w")
        self.assertIn("[.hidden]", raised.exception.args[0])

    def test_a_failure_on_one_collection_does_not_end_the_extraction_of_the_next(self):
        from solrorbit import exceptions
        extractor = self._extractor(["a", "b"])

        def extract(out, name):
            if name == "a":
                raise RuntimeError("boom")
            return [{"name": name}]
        seen = []
        with mock.patch.object(extractor, "extract", side_effect=lambda out, name: seen.append(name) or extract(out, name)):
            with self.assertRaises(exceptions.SystemSetupError) as raised:
                extractor.extract_collections("/tmp/w")
        self.assertEqual(["a", "b"], seen)
        self.assertIn("[a]", raised.exception.args[0])
